//! Port of `underload/harness/src/plugins/async-ping.plugin.ts` — "Background
//! Ping", the recurring wake for background tool work.
//!
//! Before this plugin existed, the wake was a hardcoded board-wide `setInterval`
//! in the scheduler (`core/scheduler.ts`). It lives HERE now: ONE self-re-arming
//! one-shot timer per scheduler identity, so a burst of ten calls stays one
//! timer, and a board that drains between ticks is never rescheduled.
//!
//! Two things this port pins:
//!
//! 1. The pure decision rules, which are deterministic and unit-tested here:
//!    [`interval_of`], [`arm_decision`], [`tick_decision`], [`thread_timer_key`].
//! 2. The reserved-`enabled` interaction. The framework gate already stops this
//!    plugin's HOOKS while the switch is off (`plugin/host.ts`, `plugin/hooks.ts`
//!    rule 9), but a heartbeat armed BEFORE the switch was flipped is a timer
//!    handle the bus has no claim on: it would keep firing, keep waking the
//!    conversation, and keep re-arming forever. So the two places that decide to
//!    WAKE or to CONTINUE read the same reserved key (async-ping.plugin.ts:272,
//!    :368, :395). A disable therefore costs at most one interval, after which
//!    the plugin holds no timer and emits no wake — genuinely stopped, not merely
//!    unheard. `harness.dispose` is delivered even while disabled, so a teardown
//!    still clears whatever survived the switch.
//!
//! THE ASYNC-ONLY FILTER (W5b-ii, async-ping.plugin.ts:310-324 `isAsyncPending`)
//! -----------------------------------------------------------------------------
//! A heartbeat pings ONLY while at least one pending call resolves to ASYNC work: a
//! sync-parked run is woken by its own sync group, and a ping would cost a model turn
//! for nothing. The predicate is NAME-BASED — the current TypeScript parity:
//!   1. a name the registry cannot answer for (no catalogue row) is treated as async
//!      and WAKES ANYWAY — an unanswerable policy must over-ping, never silently
//!      remove the hang-visibility the heartbeat exists for;
//!   2. a catalogue name answers through the declared-mode side-table
//!      (`crate::tools::DECLARED_ASYNC_TOOLS`), which is EMPTY today (every
//!      executable tool is sync), so every known name reads sync — no arm;
//!   3. the `arm` / `tick` / `sweep` doors all filter through [`has_async_work`].
//!
//! DELIBERATE DIVERGENCES (documented for the next agent):
//!   * TS's four-step predicate reads the definition's OWN `mode` first (step 1) and
//!     the generated row second (step 2, `DISCOVERED_MODES`). This crate's catalogue
//!     rows carry no mode field, so steps 1-2 collapse into the one side-table; a
//!     name the table does not list is sync (step 3's default). The UPSTREAM per-call
//!     `mode`-payload fix is still open: TS today does NOT carry a call's resolved
//!     mode on `HarnessPendingTool`, so an `{"async":true}` call on a sync-named tool
//!     does NOT arm a heartbeat here either — parity, not a gap this port introduced.
//!   * Step 4's "registry" is TS's live registry (built-ins + host definitions +
//!     CREATED tools). This port reads the static catalogue only — the plugin layer
//!     cannot reach the session's created ledger — so a CREATED tool's pending call
//!     reads as unanswerable and wakes anyway (over-ping, the safe direction).
//!   * `async_pending`/`async_pending_for`/`async_wake` are the store's real board
//!     (`store/plugin_runtime.rs`, W5b-ii): the board existed only as an honest-empty
//!     answer before the scheduler landed.
//!
//! WHERE THE PORT CANNOT BE LITERAL
//! --------------------------------
//! Node's `setTimeout(...).unref()` exists so a heartbeat never holds the process
//! open (async-ping.plugin.ts:379-381). A `tokio::spawn`ed task has that property by
//! default, so the handle here is a join handle and `clear` is an `abort`. The one
//! real difference: a synchronous `fire()` dispatch can reach this handler with no
//! tokio runtime current, where `spawn` would PANIC — and this crate builds with
//! `panic = "abort"`, so a panic inside a hook is fatal rather than fail-open.
//! [`spawn_heartbeat`] therefore checks [`tokio::runtime::Handle::try_current`]
//! and declines to arm when there is no clock to fire on. A host with no async
//! runtime has no heartbeat in either language; Rust just says so.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::plugin::context::PluginRuntime;
use crate::plugin::event::{AsyncLifecycle, Contribution, LifecycleEvent, Payload, PendingTool};
use crate::plugin::hooks::{HandlerCall, HandlerResult, HookOptions};
use crate::plugin::host::{HostError, Plugin, PluginApi};
use crate::plugins::{self, PluginMetadata};

/// The documented heartbeat, used when neither the setting nor the host config
/// gives a usable number (async-ping.plugin.ts:216): a corrupt host document must
/// not turn the ping into a 0 ms spin.
pub const DEFAULT_PING_INTERVAL_MS: f64 = 600_000.0;

pub const PLUGIN_NAME: &str = "async-ping";

/// The declared hooks (async-ping.plugin.ts:229-236), in declaration order. The
/// plugin registers exactly one handler per entry, in this order, so a setup
/// async-ping's bus `live()` surface equals this list — which is what the Plugins
/// pane's "subscribed" column reads (it is the SUBSCRIBED surface, not the
/// declared one; see `server/plugins.ts`).
pub const HOOKS: [&str; 6] = [
    "async.pending",
    "async.drained",
    "run.failed",
    "thread.stopped",
    "thread.deleted",
    "harness.dispose",
];

/// Resolve the interval, mirroring `intervalOf` (async-ping.plugin.ts:141-153).
///
/// `api.settings` re-reads the provider on every call, so the value is resolved
/// at ARM time and a settings change applies to the next ping instead of
/// requiring a restart; the chain stored setting → declared default →
/// `api.config.wakeIntervalMs` → DEFAULT happens inside settings resolution, so
/// all that reaches this function is a candidate number. `settings.number`
/// coerces by TYPE only, so an operator-stored `0`, `-5` or `0.4` gets here, and
/// anything that cannot drive a sane repeat falls back rather than spinning the
/// board with a zero-length interval. `min`/`step` stay UI hints and are never
/// enforced.
#[must_use]
pub fn interval_of(configured: f64) -> f64 {
    if configured.is_finite() && configured >= 1.0 {
        configured
    } else {
        DEFAULT_PING_INTERVAL_MS
    }
}

/// Whether `arm` starts a heartbeat for an identity (async-ping.plugin.ts:361-387).
///
/// - [`ArmDecision::Ignore`] — an empty/unknown identity cannot address a board
///   (ignore rather than invent a shared `''` timer that would wake unrelated
///   agents), OR the transition announced no ASYNC work (W5b-ii filter: a ping
///   would report an empty list and cost a model turn for nothing).
/// - [`ArmDecision::Release`] — switched off: release the key instead of arming,
///   so a re-enable starts a clean heartbeat rather than resuming one whose board
///   may have drained meanwhile.
/// - [`ArmDecision::Keep`] — one timer per identity: an identity that already has
///   a live handle is left alone.
/// - [`ArmDecision::Arm`] — install a fresh one-shot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArmDecision {
    Ignore,
    Release,
    Keep,
    Arm,
}

#[must_use]
pub fn arm_decision(
    agent: Option<&str>,
    has_work: bool,
    enabled: bool,
    already_armed: bool,
) -> ArmDecision {
    // Checked FIRST, so an unknown identity never reaches the table at all, and a
    // disabled plugin is never asked to release a key it never held.
    if !has_work || agent.is_none_or(|name| name.is_empty()) {
        return ArmDecision::Ignore;
    }
    if !enabled {
        return ArmDecision::Release;
    }
    if already_armed {
        return ArmDecision::Keep;
    }
    ArmDecision::Arm
}

/// What one heartbeat tick does (async-ping.plugin.ts:385-427).
///
/// The entry is dropped BEFORE anything else happens, so the re-arm at the end
/// installs a fresh handle instead of being skipped by `arm`'s already-armed
/// guard, and so a wake whose delivery drains the board (which emits
/// `async.drained` → clear) can never leave a dead handle registered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickDecision {
    /// Switched off between ticks: the entry is already dropped, so nothing is
    /// re-armed and no wake is emitted — the conversation is not woken for a
    /// plugin the operator turned off, and no handle is left behind.
    StopDisabled,
    /// The board drained between ticks, or holds only SYNC work (W5b-ii filter:
    /// async-ping.plugin.ts:389-427). This is also the last-resort cleanup for a
    /// board released WITHOUT an `async.drained` event (`toolCancel` of an agent's
    /// last call, or a scope released by a run teardown): such a handle fires once,
    /// reports nothing, and is not rescheduled, so the observable contract — "no
    /// wake for an empty board" — holds even in that window.
    StopDrained,
    /// The board still has work: emit the wake and keep pinging until it drains.
    WakeAndRearm,
}

#[must_use]
pub fn tick_decision(enabled: bool, pending_after_drop: usize) -> TickDecision {
    if !enabled {
        return TickDecision::StopDisabled;
    }
    if pending_after_drop == 0 {
        return TickDecision::StopDrained;
    }
    TickDecision::WakeAndRearm
}

/// The scheduling identity of a host thread board: a thread is scheduled as
/// `thread:<id>`, while an agent's DEFAULT conversation is keyed by its display
/// name — which other boards may legitimately share, so a thread teardown clears
/// only the `thread:` key and sweeps the rest once they are provably empty
/// (async-ping.plugin.ts:459-467).
#[must_use]
pub fn thread_timer_key(thread_id: &str) -> String {
    format!("thread:{thread_id}")
}

/// THE ASYNC-ONLY predicate (W5b-ii): does this pending entry resolve to ASYNC work —
/// the only kind that justifies a wake? Name-based, the current TypeScript parity
/// (async-ping.plugin.ts:310-321): a name the registry cannot answer for is treated
/// as async and WAKES ANYWAY (an unanswerable policy must over-ping, never silently
/// remove hang-visibility); a known name answers through the declared-mode
/// side-table (`crate::tools::DECLARED_ASYNC_TOOLS` — empty today, every executable
/// tool sync), so every known name reads sync. See the module header for the two
/// documented divergences (the collapsed definition-mode step and the created-ledger
/// approximation).
#[must_use]
pub fn is_async_pending(name: &str) -> bool {
    crate::tools::catalogue::find(name).is_none() || crate::tools::declared_tool_mode(name)
}

/// ONE async entry is enough — a mixed board still pings, because that async
/// completion is what releases the parked sync gate (async-ping.plugin.ts:323-324
/// `hasAsyncWork`).
#[must_use]
pub fn has_async_work(pending: &[PendingTool]) -> bool {
    pending.iter().any(|entry| is_async_pending(&entry.name))
}

/// Scheduler identity → its pending one-shot handle. Absent = not pinging
/// (async-ping.plugin.ts:252-261).
///
/// `Mutex`, not a lock-free cell: handlers can run on different threads and the
/// table must never tear. A poisoned lock reads as "no timers", never as a panic,
/// because a panic inside a hook is the one thing this fail-open plugin must not
/// do (and `panic = "abort"` would end the process over it).
type Timers = Arc<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>;

/// The Background Ping plugin.
///
/// Cloning shares the timer table (`Arc`), which is what the host relies on: the
/// plugin is registered once and its handles outlive any single dispatch.
#[derive(Debug, Clone, Default)]
pub struct AsyncPingPlugin {
    timers: Timers,
}

impl AsyncPingPlugin {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every identity with a live heartbeat, sorted. Diagnostic surface: the host
    /// exposes it so a test (and an operator) can see the timers the bus has no
    /// claim on.
    #[must_use]
    pub fn armed(&self) -> Vec<String> {
        let mut names: Vec<String> = match self.timers.lock() {
            Ok(table) => table.keys().cloned().collect(),
            Err(_) => return Vec::new(),
        };
        names.sort();
        names
    }
}

impl Plugin for AsyncPingPlugin {
    fn metadata(&self) -> &'static PluginMetadata {
        // The static catalogue row is the single source of truth for a built-in's
        // declared metadata; this must not be a second copy of it.
        plugins::metadata_of(PLUGIN_NAME).expect("async-ping ships in the catalogue")
    }

    fn setup(&self, api: &PluginApi) -> Result<(), HostError> {
        let timers = self.timers.clone();

        // `async.pending` → start (or keep) that identity's heartbeat
        // (async-ping.plugin.ts:428-431). The payload list is the transition's OWN
        // claim: this hook fires before `scheduler.schedule()` puts the task on the
        // board, so the live board must not be what decides — a single-call turn
        // would never arm.
        let handle = timers.clone();
        let scope = api.clone();
        api.on(
            HOOKS[0],
            move |call: &HandlerCall| -> HandlerResult {
                let AsyncLifecycle { agent, pending } = match &call.payload {
                    Payload::AsyncPending(lifecycle) => lifecycle.clone(),
                    // A registration only ever sees its own event; anything else
                    // announces nothing and is ignored rather than guessed at.
                    _ => return Ok(Contribution::nothing()),
                };
                // THE ASYNC FILTER (W5b-ii): the announcement arms ONLY on async work —
                // a sync-only board is woken by its own sync group, and a ping would
                // report an empty list or cost a model turn for nothing
                // (async-ping.plugin.ts:428-431). The payload list is the transition's
                // OWN claim: this hook fires before `scheduler.schedule()` puts the task
                // on the board, so the live board must not be what decides — a
                // single-call turn would never arm.
                //
                // `agent` deliberately stays a plain String: `arm_decision` takes
                // Option<&str> only because its PUBLIC surface must also reject an
                // unknown identity — `Payload::AsyncPending` always carries one.
                let has_work = has_async_work(&pending);

                // The reserved switch, read LIVE (`isEnabled`, async-ping.plugin.ts:133).
                let enabled = scope.is_enabled();
                let already_armed = handle
                    .lock()
                    .is_ok_and(|table| table.contains_key(agent.as_str()));

                match arm_decision(Some(agent.as_str()), has_work, enabled, already_armed) {
                    ArmDecision::Ignore | ArmDecision::Keep => Ok(Contribution::nothing()),
                    ArmDecision::Release => {
                        // `arm_decision` only answers Release for a non-empty identity, so the key to
                        // drop is exactly `agent` - no Option peel needed.
                        if let Ok(mut table) = handle.lock()
                            && let Some(task) = table.remove(&agent)
                        {
                            task.abort();
                        }
                        Ok(Contribution::nothing())
                    }
                    ArmDecision::Arm => {
                        let name = agent;
                        // Resolved at ARM time, never at setup, so a settings change
                        // applies to the next ping (async-ping.plugin.ts:135-145).
                        let fallback = scope
                            .runtime()
                            .wake_interval_ms()
                            .unwrap_or(DEFAULT_PING_INTERVAL_MS);
                        let configured = scope
                            .settings()
                            .and_then(|settings| settings.number("intervalMs", fallback));
                        let interval_ms = interval_of(configured.unwrap_or(fallback));
                        let next = spawn_heartbeat(
                            handle.clone(),
                            name.clone(),
                            interval_ms,
                            scope.clone(),
                        );
                        if let Some(next) = next
                            && let Ok(mut table) = handle.lock()
                        {
                            table.insert(name, next);
                        }
                        Ok(Contribution::nothing())
                    }
                }
            },
            HookOptions::default(),
        )?;

        // `async.drained` → stop pinging that board (async-ping.plugin.ts:433-437).
        let handle = timers.clone();
        api.on(
            HOOKS[1],
            move |call: &HandlerCall| -> HandlerResult {
                let agent = match &call.payload {
                    Payload::AsyncDrained(lifecycle) => lifecycle.agent.clone(),
                    _ => return Ok(Contribution::nothing()),
                };
                if let Ok(mut table) = handle.lock()
                    && let Some(task) = table.remove(&agent)
                {
                    task.abort();
                }
                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        // `run.failed` → drop every timer whose board no longer holds anything
        // (async-ping.plugin.ts:453-457). A run abort releases its whole scope
        // WITHOUT a delivery (`abandonScope` notifies nobody), so no
        // `async.drained` fires for it; the sweep removes only the timers that are
        // provably pointless, and live boards are deliberately untouched.
        let handle = timers.clone();
        let sweep = api.clone();
        api.on(
            HOOKS[2],
            move |_call: &HandlerCall| -> HandlerResult {
                sweep_drained(&handle, sweep.runtime());
                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        // `thread.stopped` / `thread.deleted` → release that thread's own
        // `thread:<id>` timer, then sweep (async-ping.plugin.ts:459-465). Both
        // events go through the bus's SYNCHRONOUS `fire()` — a handle method cannot
        // await — so reacting here costs no extra microtask boundary.
        let handle = timers.clone();
        let sweep = api.clone();
        api.on(
            HOOKS[3],
            move |call: &HandlerCall| -> HandlerResult {
                release_thread(&handle, call, sweep.runtime());
                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        let handle = timers.clone();
        let sweep = api.clone();
        api.on(
            HOOKS[4],
            move |call: &HandlerCall| -> HandlerResult {
                release_thread(&handle, call, sweep.runtime());
                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        // `harness.dispose` → clear everything (async-ping.plugin.ts:471-473): the
        // real end of the process, delivered even while disabled, so a teardown
        // still clears whatever survived a disable.
        let handle = timers.clone();
        api.on(
            HOOKS[5],
            move |_call: &HandlerCall| -> HandlerResult {
                if let Ok(mut table) = handle.lock() {
                    for (_, task) in table.drain() {
                        task.abort();
                    }
                }
                Ok(Contribution::nothing())
            },
            HookOptions::default(),
        )?;

        Ok(())
    }
}

/// The thread id one of the two teardown payloads carries. `thread.deleted` has
/// no record left, which is why the payload union spells the id out as a field;
/// both names land on the same scheduler key.
fn thread_id_of(call: &HandlerCall) -> Option<String> {
    match &call.payload {
        Payload::Thread(record) => Some(record.id.clone()),
        Payload::ThreadDeleted { thread_id, .. } => Some(thread_id.clone()),
        _ => None,
    }
}

/// Clear one thread's board key and sweep the rest (async-ping.plugin.ts:459-467).
fn release_thread(timers: &Timers, call: &HandlerCall, runtime: &dyn PluginRuntime) {
    let event = call.event;
    if matches!(
        event,
        LifecycleEvent::ThreadStopped | LifecycleEvent::ThreadDeleted
    ) && let Some(thread_id) = thread_id_of(call)
        && let Ok(mut table) = timers.lock()
        && let Some(task) = table.remove(&thread_timer_key(&thread_id))
    {
        task.abort();
    }
    sweep_drained(timers, runtime);
}

/// Drop every timer whose board no longer holds ASYNC work (async-ping.plugin.ts:345-350
/// `sweepDrained`, W5b-ii filter): empty, or holding only sync work — a sync-only
/// heartbeat is provably pointless, and an eager sweep beats waiting a whole interval.
fn sweep_drained(timers: &Timers, runtime: &dyn PluginRuntime) {
    let names: Vec<String> = match timers.lock() {
        Ok(table) => table.keys().cloned().collect(),
        Err(_) => return,
    };
    for name in names {
        if has_async_work(&runtime.async_pending_for(Some(&name))) {
            continue;
        }
        if let Ok(mut table) = timers.lock()
            && let Some(task) = table.remove(&name)
        {
            task.abort();
        }
    }
}

/// One heartbeat: a one-shot sleep that re-arms itself, deliberately NOT a
/// repeating interval, so the tick decides whether the cadence continues and a
/// `clear` cannot race a still-firing repeating handle into a double-ping
/// (async-ping.plugin.ts:257-260).
///
/// Returns `None` when no tokio runtime is current — see the module header for
/// why that must not be a panic.
fn spawn_heartbeat(
    timers: Timers,
    agent: String,
    interval_ms: f64,
    scope: PluginApi,
) -> Option<tokio::task::JoinHandle<()>> {
    if tokio::runtime::Handle::try_current().is_err() {
        return None;
    }
    Some(tokio::spawn(async move {
        let every = std::time::Duration::from_millis(interval_ms.max(1.0) as u64);
        tokio::time::sleep(every).await;

        // The entry is dropped BEFORE anything else happens. A missing entry means
        // `clear()` already released this identity — a drained board, a teardown, or
        // a disable — and a dead heartbeat must not be resurrected.
        let dropped = match timers.lock() {
            Ok(mut table) => table.remove(&agent).is_some(),
            Err(_) => false,
        };
        if !dropped {
            return;
        }

        // Both reads are LIVE: work may have finished between ticks, and a wake
        // would then claim pending calls that no longer exist. The count is the
        // ASYNC-FILTERED one (W5b-ii): a board holding only sync work is dropped — no
        // wake, no re-arm — because the run is woken by its sync group anyway
        // (async-ping.plugin.ts:389-427).
        let enabled = scope.is_enabled();
        let pending = scope
            .runtime()
            .async_pending_for(Some(&agent))
            .iter()
            .filter(|entry| is_async_pending(&entry.name))
            .count();
        if tick_decision(enabled, pending) != TickDecision::WakeAndRearm {
            return;
        }

        scope.runtime().async_wake(Some(&agent));
        if let Some(next) = spawn_heartbeat(timers.clone(), agent.clone(), interval_ms, scope)
            && let Ok(mut table) = timers.lock()
        {
            table.insert(agent, next);
        }
    }))
}
