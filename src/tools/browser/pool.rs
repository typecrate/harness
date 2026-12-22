//! The one-shot capture pool (TS `createBrowserPool`, `playwright.ts:1068-1307`), ported
//! onto tokio. One browser per LAUNCH IDENTITY (endpoint + executable + headless — TS
//! `launchKeyFor`, `:993-998`), shared across harnesses in one process, with:
//!
//!   * a per-entry concurrency cap fixed by the FIRST acquirer of that entry (default 2 —
//!     TS `DEFAULT_BROWSER_MAX_CONCURRENCY`);
//!   * an idle close after 60 s with no captures (TS `DEFAULT_BROWSER_IDLE_TIMEOUT_MS`;
//!     `0` disables — TS arms only when the timeout is `> 0`);
//!   * single-flight launch per entry, launch failures NOT memoised (a host that starts
//!     Chromium between two calls succeeds on the second — TS `:1140-1142`);
//!   * both close races: the LAUNCH side re-checks `closed` when its launch resolves and
//!     closes the browser it just made; the SHUTDOWN side deletes only the snapshot
//!     entries it still owns (TS `:1151-1169`, `:1271-1292`).
//!
//! The pool is generic over the browser type `B: PooledBrowser`, so the concurrency math
//! is unit-testable against a fake without Chromium. The slot step is synchronous under a
//! std mutex — the same "reserve BEFORE the waiter is woken" discipline `drainEntry`
//! documents (`:1050-1052`) — so two acquirers can never both pass the cap.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::BoxFuture;

use super::EngineError;

/// The pool's tunables (TS `BrowserPoolAcquireOptions` defaults).
#[derive(Debug, Clone)]
pub struct PoolConfig {
    /// Concurrent captures per pooled browser; default 2.
    pub max_concurrency: usize,
    /// Idle close delay; `Duration::ZERO` disables.
    pub idle_timeout: Duration,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_concurrency: 2,
            idle_timeout: super::DEFAULT_IDLE_TIMEOUT,
        }
    }
}

/// What the pool stores as a browser: the close door only. `self: Arc<Self>` so the idle
/// timer task can own it.
pub trait PooledBrowser: Send + Sync + 'static {
    /// Best-effort close: a browser that refuses to close while the pool is shutting down
    /// is already gone (TS `closeEntry`'s swallow).
    fn close_quiet(self: Arc<Self>) -> BoxFuture<'static, ()>;
}

type Entries<B> = Arc<Mutex<HashMap<String, Arc<PoolEntry<B>>>>>;

/// The launch identity key (TS `launchKeyFor`): endpoint, executable and headless posture
/// are three different browsers, and sharing across them would hand one harness the other's
/// binary.
#[must_use]
pub fn launch_key(endpoint: Option<&str>, executable: Option<&str>, headless: bool) -> String {
    format!(
        "{}|{}|{}",
        endpoint.unwrap_or(""),
        executable.unwrap_or(""),
        headless
    )
}

#[derive(Debug)]
struct Slot {
    active: usize,
    waiters: Vec<tokio::sync::oneshot::Sender<()>>,
}

#[derive(Debug)]
struct PoolEntry<B: PooledBrowser> {
    key: String,
    limit: usize,
    idle_timeout: Duration,
    slot: Mutex<Slot>,
    browser: Mutex<Option<Arc<B>>>,
    /// Held ACROSS the launch await: concurrent acquirers serialise here and re-check the
    /// browser state after taking it (the single-flight discipline, minus a memoised
    /// failure — TS clears `opening` on rejection for exactly that reason).
    opening: tokio::sync::Mutex<()>,
    closed: AtomicBool,
    idle_timer: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Bumped on every arm/cancel so a stale timer task can tell it was disarmed.
    generation: AtomicU64,
}

impl<B: PooledBrowser> PoolEntry<B> {
    fn new(key: &str, limit: usize, idle_timeout: Duration) -> Self {
        Self {
            key: key.to_string(),
            limit,
            idle_timeout,
            slot: Mutex::new(Slot {
                active: 0,
                waiters: Vec::new(),
            }),
            browser: Mutex::new(None),
            opening: tokio::sync::Mutex::new(()),
            closed: AtomicBool::new(false),
            idle_timer: Mutex::new(None),
            generation: AtomicU64::new(0),
        }
    }
}

/// Cancel any armed idle timer (TS `clearTimeout` on acquire, `:1243-1246`).
fn disarm<B: PooledBrowser>(entry: &PoolEntry<B>) {
    if let Ok(mut timer) = entry.idle_timer.lock()
        && let Some(handle) = timer.take()
    {
        handle.abort();
    }

    entry.generation.fetch_add(1, Ordering::AcqRel);
}

/// Is the entry idle: no active slots and nobody queued?
fn is_idle<B: PooledBrowser>(entry: &PoolEntry<B>) -> bool {
    let slot = entry.slot.lock().expect("pool slot");

    slot.active == 0 && slot.waiters.is_empty()
}

/// Arm the idle close (TS `armIdleClose`, `:1129-1138`): sleep, then close the entry ONLY
/// if it is still the map's owner, still open, and still idle.
fn arm_idle_close<B: PooledBrowser>(entries: &Entries<B>, entry: &Arc<PoolEntry<B>>) {
    if entry.closed.load(Ordering::Acquire) || entry.idle_timeout.is_zero() {
        return;
    }

    disarm(entry);

    let generation = entry.generation.load(Ordering::Acquire);
    let timer_entry = Arc::clone(entry);
    let timer_entries = Arc::clone(entries);
    let idle_timeout = entry.idle_timeout;

    let handle = tokio::spawn(async move {
        tokio::time::sleep(idle_timeout).await;

        if timer_entry.closed.load(Ordering::Acquire) {
            return;
        }

        if is_idle(&timer_entry) && timer_entry.generation.load(Ordering::Acquire) == generation {
            close_entry(&timer_entries, &timer_entry).await;
        }
    });

    *entry.idle_timer.lock().expect("pool timer") = Some(handle);
}

/// Drop an entry (TS `dropEntry`, `:1085-1106`): mark closed, forget the browser, cancel
/// the idle timer, remove from the map when still owned, and wake EVERY queued waiter —
/// each re-enters `acquire` and re-opens the key through a FRESH entry.
fn drop_entry<B: PooledBrowser>(entries: &Entries<B>, entry: &Arc<PoolEntry<B>>) {
    entry.closed.store(true, Ordering::Release);
    *entry.browser.lock().expect("pool browser") = None;
    disarm(entry);

    if let Ok(mut map) = entries.lock()
        && map
            .get(&entry.key)
            .is_some_and(|owned| Arc::ptr_eq(owned, entry))
    {
        map.remove(&entry.key);
    }

    // Whatever was queued for a browser that no longer exists gets its slot back.
    if let Ok(mut slot) = entry.slot.lock() {
        for _ in 0..slot.waiters.len() {
            slot.active = slot.active.saturating_sub(1);

            if let Some(waiter) = slot.waiters.pop() {
                let _ = waiter.send(());
            }
        }
    }
}

/// Close an entry's browser best-effort (TS `closeEntry`, `:1108-1127`).
async fn close_entry<B: PooledBrowser>(entries: &Entries<B>, entry: &Arc<PoolEntry<B>>) {
    drop_entry(entries, entry);

    let browser = entry.browser.lock().expect("pool browser").clone();

    if let Some(browser) = browser {
        browser.close_quiet().await;
    }
}

/// Release one slot (TS `release`, `:1248-1258`): decrement, drain one waiter (which
/// reserves ITS slot before waking it), and arm the idle close at zero.
fn release_slot<B: PooledBrowser>(entries: &Entries<B>, entry: &Arc<PoolEntry<B>>) {
    {
        let mut slot = entry.slot.lock().expect("pool slot");
        slot.active = slot.active.saturating_sub(1);

        while !slot.waiters.is_empty() && slot.active < entry.limit {
            slot.active += 1;

            // `drainEntry`: reserve the slot BEFORE the wake; the sender leaves the queue
            // with the wake (it is owned by it).
            if !slot.waiters.is_empty() {
                let waiter = slot.waiters.remove(0);
                let _ = waiter.send(());
            }
        }
    }

    if is_idle(entry) {
        arm_idle_close(entries, entry);
    }
}

/// A pooled browser plus its slot. Dropping the lease releases the slot (the RAII form of
/// TS `release()` — "MUST be called: an unreleased lease holds a concurrency slot forever
/// and the idle close never arms", `:1002-1004`).
#[derive(Debug)]
pub struct Lease<B: PooledBrowser> {
    /// The browser the lease holds.
    pub browser: Arc<B>,
    entries: Entries<B>,
    entry: Arc<PoolEntry<B>>,
    released: AtomicBool,
}

impl<B: PooledBrowser> Lease<B> {
    /// Release the slot explicitly (idempotent; Drop does it automatically).
    pub fn release(&self) {
        if self.released.swap(true, Ordering::AcqRel) {
            return;
        }

        release_slot(&self.entries, &self.entry);
    }
}

impl<B: PooledBrowser> Drop for Lease<B> {
    fn drop(&mut self) {
        if !self.released.swap(true, Ordering::AcqRel) {
            release_slot(&self.entries, &self.entry);
        }
    }
}

/// The one-shot capture pool.
pub struct CapturePool<B: PooledBrowser> {
    entries: Entries<B>,
    config: PoolConfig,
}

impl<B: PooledBrowser> Default for CapturePool<B> {
    fn default() -> Self {
        Self::new(PoolConfig::default())
    }
}

impl<B: PooledBrowser> CapturePool<B> {
    /// A pool over the given posture.
    #[must_use]
    pub fn new(config: PoolConfig) -> Self {
        Self {
            entries: Arc::new(Mutex::new(HashMap::new())),
            config,
        }
    }

    /// The registered ENTRIES (TS `size()`): never below the number of live browsers, and
    /// can be one above for a key that just failed to start, for the length of the idle
    /// timeout.
    #[must_use]
    pub fn size(&self) -> usize {
        self.entries.lock().map(|map| map.len()).unwrap_or(0)
    }

    /// Acquire a slot on the entry behind `key`, launching once. The launch closure runs
    /// at most once per attempt and its failures are not memoised.
    ///
    /// # Errors
    ///
    /// Whatever the launch closure answers; the slot is released on the failure path.
    pub async fn acquire(
        &self,
        key: &str,
        launch: impl Fn() -> BoxFuture<'static, Result<Arc<B>, EngineError>>,
    ) -> Result<Lease<B>, EngineError> {
        // THE DROP RACE (TS `:1193-1268`): the slot step is a LOOP — a woken waiter whose
        // entry was dropped takes no slot on it and re-queues against whatever owns the
        // key now.
        loop {
            let entry = {
                let mut map = self.entries.lock().expect("pool entries");

                match map.get(key) {
                    Some(entry) => Arc::clone(entry),
                    None => {
                        // The per-entry cap THIS acquirer fixes: first to open an entry
                        // decides its cap (TS `:1214-1218`).
                        let entry = Arc::new(PoolEntry::new(
                            key,
                            self.config.max_concurrency.max(1),
                            self.config.idle_timeout,
                        ));

                        map.insert(key.to_string(), Arc::clone(&entry));

                        entry
                    }
                }
            };

            // A cancelled idle timer: this acquire owns the entry now.
            disarm(&entry);

            // The slot guard is dropped BEFORE any await: the queued receiver decides.
            let queued = {
                let mut slot = entry.slot.lock().expect("pool slot");

                if slot.active < entry.limit {
                    slot.active += 1;
                    None
                } else {
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    slot.waiters.push(tx);

                    Some(rx)
                }
            };

            let reserved = match queued {
                None => true,
                Some(rx) => match rx.await {
                    // Woken by `drainEntry`: the slot was reserved before the wake.
                    Ok(()) => true,
                    // Woken by `dropEntry`: no slot on the dead entry; re-enter.
                    Err(_) => continue,
                },
            };

            debug_assert!(reserved);

            let browser = {
                let existing = entry.browser.lock().expect("pool browser").clone();

                match existing {
                    Some(browser) => browser,
                    None => {
                        // THE OPENING MUTEX serialises launches; the re-check after taking
                        // it is what makes concurrent acquirers join one launch instead of
                        // stacking Chromiums.
                        let _opening = entry.opening.lock().await;

                        // Bound BEFORE the match: a match scrutinee's temporaries live to
                        // the end of the statement, and the launch await sits inside an arm.
                        let existing = entry.browser.lock().expect("pool browser").clone();

                        match existing {
                            Some(browser) => browser,
                            None => match launch().await {
                                // THE CLOSE RACE, LAUNCH SIDE (TS `:1151-1169`): a close
                                // that landed mid-launch closed nothing (the browser was
                                // not parked yet); close the just-made browser and fail.
                                Ok(browser) if entry.closed.load(Ordering::Acquire) => {
                                    browser.close_quiet().await;

                                    release_slot(&self.entries, &entry);

                                    return Err(EngineError::new(
                                        "screenshot is closing; retry the capture.",
                                    ));
                                }
                                Ok(browser) => {
                                    *entry.browser.lock().expect("pool browser") =
                                        Some(Arc::clone(&browser));

                                    browser
                                }
                                Err(error) => {
                                    // The slot is released on the failure path (TS
                                    // `:1264-1267`), and the failure is NOT memoised.
                                    release_slot(&self.entries, &entry);

                                    return Err(error);
                                }
                            },
                        }
                    }
                }
            };

            return Ok(Lease {
                browser,
                entries: Arc::clone(&self.entries),
                entry,
                released: AtomicBool::new(false),
            });
        }
    }

    /// Close every pooled browser (TS `closeAll`, `:1271-1292`): close the snapshot, then
    /// delete only the snapshot entries this call still owns — a browser a concurrent
    /// capture creates during this call is allowed to outlive it.
    pub async fn close_all(&self) {
        let snapshot: Vec<Arc<PoolEntry<B>>> = self
            .entries
            .lock()
            .expect("pool entries")
            .values()
            .cloned()
            .collect();

        for entry in &snapshot {
            close_entry(&self.entries, entry).await;
        }
    }
}
