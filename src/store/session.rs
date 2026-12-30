//! Session lifecycle: create / list / read / patch / delete, the submit surface, reset, and cancel.
//!
//! TypeScript origins, named per function below:
//!   * `create` - `sessions.ts:1826-1945` + the 201 recipe of `api.ts:1963-2018`;
//!   * `list` / `get` / `patch` / `delete` - `api.ts:1934-2111`;
//!   * `dispatch` / `enqueue` - `sessions.ts:6047-6101` and `:5828-6017`;
//!   * `executeCommandTurn` - `sessions.ts:6111-6337`;
//!   * `reset` / `remove` / `cancel` - `sessions.ts:8370-8460`, `:8468-8498`, `:7488-7588`.
//!
//! THE SUBMIT ORDER IS THE CONTRACT (`sessions.ts:6054-6062`, restated at `:6084-6093`)
//! ------------------------------------------------------------------------------------
//! A leading `/` decides command-vs-prompt BEFORE anything else is validated, and attachment
//! validation runs BEFORE the empty/length check, because "an over-long submit that also carries an
//! attachment must answer the attachment problem it answers on the queue path, not a length 413".
//! Every rule below is in that order for that reason; a reordering is a behaviour change.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::contract::{
    self, CreateSessionRequest, SubmitTaskRequest, TaskReceipt, TaskReceiptLinks,
};
use crate::error::ApiError;
use crate::events::now_millis;
use crate::ids;
use crate::paging;
use crate::ports::Query;
use crate::store::{
    self, CommitOutcome, SessionState, SessionStore, read, read::QUEUE_PREVIEW_CHARS,
    read::prompt_preview, read::queue_rows_of, tool_cwd,
};

/// The session title bound (`sessions.ts:1775`: `trimmed.slice(0, 200)`).
pub const MAX_SESSION_TITLE_CHARS: usize = 200;

/// `A task cannot be empty.` (`sessions.ts:1282`).
pub const EMPTY_TASK_MESSAGE: &str = "A task cannot be empty.";

/// `A slash command cannot carry attachments.` / `... references.` (`sessions.ts:1305-1306`).
pub const COMMAND_ATTACHMENT_MESSAGE: &str = "A slash command cannot carry attachments.";
pub const COMMAND_REFERENCE_MESSAGE: &str = "A slash command cannot carry result references.";

/// Clears the in-flight ownership marker on every return path, including an error or a cancelled
/// async deletion. The guard is created only after the session and its canonical owner are known.
struct SessionRemovalGuard<'a> {
    store: &'a SessionStore,
    session_id: &'a str,
}

impl Drop for SessionRemovalGuard<'_> {
    fn drop(&mut self) {
        self.store.lock().session_removals.remove(self.session_id);
    }
}

impl SessionStore {
    // -----------------------------------------------------------------------
    // Create
    // -----------------------------------------------------------------------

    /// Creates one session (`sessions.ts:1826-1945`).
    ///
    /// The harness is resolved ALIAS-AWARE (`registry.find`, the TS comment at `:1827-1831`: an
    /// older client keeps working), the definition is FROZEN at the current revision, and the
    /// endpoint trio follows the one credential rule (`config::merge_settings`): a blank client key
    /// means "server key" only for the configured provider's origin, so a foreign base URL creates
    /// an unauthenticated session instead of leaking the server credential.
    ///
    /// Returns the `201` body `{ "session": SessionResource }`.
    ///
    /// # Errors
    ///
    /// [`ApiError::bad_request`] for an empty harness name, or a harness that needs an endpoint the
    /// request and the deployment do not provide; [`ApiError::not_found`] `Unknown harness "<x>".`.
    pub async fn create_session(&self, request: &CreateSessionRequest) -> Result<Value, ApiError> {
        let harness = request.harness.trim();

        if harness.is_empty() {
            return Err(ApiError::bad_request("A session requires a harness name."));
        }

        let now = now_millis();
        let session_id = ids::new_session_id();

        // ONE lock for the whole decision: the harness resolves from the CURRENT registry, the
        // defaults are the CURRENT global settings, and the record lands in the same guarded region
        // (`sessions.ts:1827` + `api.ts:1974-1989` both read live store state, never a boot copy). A
        // `POST /harnesses` that committed before this call is therefore visible here without a
        // restart, and a `PATCH /config` is visible to the very next create.
        let mut inner = self.lock();

        let definition = inner
            .registry()
            .find(harness)
            .cloned()
            .ok_or_else(|| ApiError::not_found(format!("Unknown harness \"{harness}\".")))?;

        let defaults = inner.settings();
        let input = request.settings.clone().unwrap_or_default();
        let settings = crate::config::merge_settings(&defaults, &input)?;

        if definition.requires_endpoint && settings.base_url.trim().is_empty() {
            return Err(ApiError::bad_request(format!(
                "Harness \"{harness}\" needs a provider base URL."
            )));
        }

        // The canonical name the snapshot reports, which an alias resolves away
        // (`sessions.ts:1832` + `:1882`).
        let name = definition.name.clone();

        // R1 — THE COPY-DOWN, before the record exists (`sessions.ts:2826-2832`, which builds the
        // session's own store with `copyPluginSettingsStore(this.plugins)` BEFORE `buildHarness` can
        // capture a provider reference). A new session starts at the process/template overrides as they
        // read RIGHT NOW, and after that the two scopes never touch each other: a
        // `PATCH {root}/plugins/{plugin_id}` changes what a session created after the write starts with,
        // and changes nothing about a session that already exists.
        //
        // This port has no live provider for the harness to capture, so the seed rides on the RECORD and
        // `Store::restore_session` builds the live store from it - the same decoder a restart uses
        // (`sessions.ts:870-871`), which is why a create and a boot-from-document cannot disagree. The
        // empty snapshot stays ABSENT rather than becoming `{}`: that is the shape the writer emits for
        // "this session has changed nothing", and it keeps a fresh record byte-identical to one from
        // before the feature (`sessions.ts:4140-4146`).
        let plugin_seed = inner.plugin_settings().snapshot();

        let record = crate::persistence::HarnessSessionRecord {
            id: session_id.clone(),
            harness: name.clone(),
            preset: definition.to_record(),
            definition: store::descriptor_record_of(&definition),
            // A brand-new session has recorded no plugin failure, and the field stays ABSENT — the
            // container is additive, and a session that never had one keeps the byte layout it had
            // before the feature (`persistence.ts:1335` writes the key only when there is a journal).
            plugin_diagnostics: None,
            // R1: the seeded overrides, absent when the template has none (`plugin_seed` above).
            plugin_settings: (!plugin_seed.is_empty())
                .then(|| serde_json::Value::Object(plugin_seed)),
            settings: crate::persistence::HarnessSessionSettingsRecord {
                base_url: settings.base_url.clone(),
                model: settings.model.clone(),
                extra: serde_json::Map::new(),
            },
            title: normalize_title(request.title.as_deref()),
            status: "idle".to_string(),
            created_at: now,
            updated_at: now,
            last_error: None,
            turns: Vec::new(),
            queue: Vec::new(),
            thread_sequence: None,
            label_seeds: None,
            label_high_water: None,
            thread_labels: None,
            thread_label_high_water: None,
            turn_invocations: None,
            turn_instruction_sources: None,
            invocation_threads: None,
            invalid_threads: None,
            core: initial_core_value(),
            agent_models: None,
            session_agents: None,
            extra: serde_json::Map::new(),
        };

        // The new session's live maps come from the SAME decoder a restart uses: a session that boots
        // empty and one that boots from a document cannot hold different state, so the 201 and the first
        // read after a restart cannot disagree.
        //
        // The credential the merged pair resolved to is then attached to the LIVE state only — the record
        // never sees it (`mod.rs` "THE LOCK", rule 5: the provider credential never enters the document,
        // the rule `sessions.ts:1618-1634` enforces with a side map).
        let mut state = self.restore_session(record)?;

        // W9b — the creation shares the boot decoder, and the fresh `core.records` snapshot it
        // restores through steps the engine's set watermark; TS's create never restores (a fresh
        // engine starts at 0), so the creation path returns the watermark to 0.
        state.records.note_creation();

        state.provider_key = (!settings.api_key.is_empty()).then(|| settings.api_key.clone());
        // THE SERVER'S FULL-TOOLBOX SEED (`harness.ts:19052-19054`): the reference's server build
        // passes `enableAllTools: true`, so a brand-new conversation starts with every switchable
        // tool enabled. Applying it here - after the record decoded through the SAME reader a restart
        // uses - keeps the 201 and the first read after a boot in agreement.
        state.discovered_tools = self.seed_discovered_tools(&state);
        state.sync_created_enabled();

        // Order is the recipe: insert, COMMIT, then move the counters and publish, so the 201 can
        // never report a session the next restart has forgotten (`sessions.ts:1934-1942`).
        inner.insert(state);

        if let Err(error) = self.save(&inner) {
            inner.remove(&session_id);

            return Err(error);
        }

        let payload = self.built_session_payload(&inner, &session_id);

        Ok(json!({ "session": payload }))
    }

    // -----------------------------------------------------------------------
    // List / read / patch / delete
    // -----------------------------------------------------------------------

    /// Every session, filtered and paged (`api.ts:1934-1960`).
    ///
    /// The order is the store's own insertion order - file order after a restart, creation order
    /// otherwise - because `store.liveSessions()` is a `Map` walk (`sessions.ts:1651-1653`) and TS
    /// never sorts this page. Sorting by date would reorder a restored rail.
    pub async fn list_sessions(&self, query: &Query) -> Result<Value, ApiError> {
        let epoch = self.hub.epoch().to_string();
        let page = paging_query(query, &epoch)?;
        let status = enum_param(query, "status", &["idle", "running", "error"])?;
        let harness = param(query, "harness").map(str::to_string);

        let inner = self.lock();

        let ordered: Vec<&SessionState> = inner
            .session_order
            .iter()
            .filter_map(|id| inner.sessions.get(id))
            .filter(|state| {
                status.is_none_or(|wanted| state.record.status == wanted)
                    && harness
                        .as_deref()
                        .is_none_or(|wanted| state.record.preset.name == wanted)
            })
            .collect();

        let total = ordered.len();

        let rows: Vec<contract::SessionSummary> = ordered
            .into_iter()
            .map(|state| store::read::session_summary_of(state, &self.hub))
            .collect();

        let slice = paging::slice_page(rows, page.cursor, page.limit, Some(total));

        Ok(paging::page_slice_body(
            &epoch,
            slice,
            self.hub.revision("session", None),
            now_millis(),
        ))
    }

    /// One session in full (`api.ts:2020-2024`), the `200` body `{ "session": ... }`.
    pub async fn get_session(&self, id: &str) -> Result<Value, ApiError> {
        let inner = self.lock();
        let state = require_session(&inner, id)?;
        let payload = self.session_resource(&inner, state);

        Ok(json!({ "session": payload }))
    }

    /// The identified read of the frozen definition (`api.ts:2113-2127`).
    ///
    /// The live registry and the live catalogue are read from the SAME guard that holds the session,
    /// because they are part of the store's host view (`StoreInner::registry` /
    /// [`StoreInner::agents`]); `session_definition_of` only ever reads a name out of the frozen copy
    /// to compare it with the live one.
    pub async fn session_definition(&self, id: &str) -> Result<Value, ApiError> {
        let inner = self.lock();
        let state = require_session(&inner, id)?;
        // The registry and the catalogue come from the guard, not from a `Store` accessor: those
        // accessors take the lock again, and the lock is not reentrant.
        let definition =
            store::read::session_definition_of(state, &self.hub, inner.registry(), inner.agents());

        Ok(json!({ "definition": definition }))
    }

    /// The usage fold (`api.ts:2129-2135`).
    pub async fn session_usage(&self, id: &str) -> Result<Value, ApiError> {
        let inner = self.lock();
        let state = require_session(&inner, id)?;

        Ok(json!(store::read::usage_fold_of(state, &self.hub)))
    }

    /// The command inventory of this session's live registry (`api.ts:2140-2154`).
    pub async fn session_commands(&self, id: &str, query: &Query) -> Result<Value, ApiError> {
        let epoch = self.hub.epoch().to_string();
        let page = paging_query(query, &epoch)?;
        let inner = self.lock();
        let state = require_session(&inner, id)?;

        let rows = store::read::command_rows_of();
        let total = rows.len();
        let slice = paging::slice_page(rows, page.cursor, page.limit, Some(total));

        Ok(paging::page_slice_body(
            &epoch,
            slice,
            self.hub.revision("commands", Some(&state.record.id)),
            now_millis(),
        ))
    }

    /// Every pending task, in pump order (`api.ts:2156-2170`).
    ///
    /// `position` is the 0-based slot of this ordering; the submit receipt reports the same row's
    /// 1-based ordinal (`api.ts:2195-2230`, and the comment there is the whole reason the two
    /// figures exist).
    pub async fn session_queue(&self, id: &str, query: &Query) -> Result<Value, ApiError> {
        let epoch = self.hub.epoch().to_string();
        let page = paging_query(query, &epoch)?;
        let inner = self.lock();
        let state = require_session(&inner, id)?;

        let rows = queue_rows_of(state);
        let total = rows.len();
        let slice = paging::slice_page(rows, page.cursor, page.limit, Some(total));

        Ok(paging::page_slice_body(
            &epoch,
            slice,
            self.hub.revision("queue", Some(&state.record.id)),
            now_millis(),
        ))
    }

    /// `PATCH /sessions/{id}` (`api.ts:2026-2080`).
    ///
    /// `agent_models` MERGES (an agent absent from the body keeps its model), `title` REPLACES and
    /// an explicit `null` clears it, and `{}` is a 400 no-op. Both halves move the session counter
    /// and the roster counter, because a model map is roster-visible state (`api.ts:2067-2077`).
    pub async fn update_session(&self, id: &str, body: &Value) -> Result<Value, ApiError> {
        let object = require_object(body)?;
        crate::contract::require_known_fields(body, &["agent_models", "title"])?;

        let models = object.get("agent_models");
        let title = object.get("title");

        if models.is_none() && title.is_none() {
            return Err(ApiError::bad_request(
                "A patch must change at least one field.",
            ));
        }

        // Both mutations are validated BEFORE anything moves, so a refused patch changes nothing.
        let requested_models = match models {
            None => Vec::new(),
            Some(Value::Null) => Vec::new(),
            Some(models) => parse_agent_models(models, &self.roster_of(id)?)?,
        };

        let requested_title = match title {
            None => None,
            Some(Value::Null) => Some(None),
            Some(Value::String(text)) => Some(normalize_title(Some(text))),
            Some(_) => {
                return Err(ApiError::bad_request("\"title\" must be a string or null."));
            }
        };

        let payload = {
            let mut inner = self.lock();
            let state = require_session_mut(&mut inner, id)?;

            let before = self.snapshot_state(state);

            if !requested_models.is_empty() {
                let mut models = state.record.agent_models.clone().unwrap_or_default();

                for (agent, model) in requested_models {
                    models.insert(agent, model);
                }

                state.record.agent_models = Some(models);
            }

            if let Some(title) = requested_title {
                state.record.title = title;
            }

            state.touch_idle(now_millis(), self.config.idle_ms);

            // `api.ts:2067-2077`: `session` and `session_agents` move together, because a model map is
            // roster-visible state.
            let patch = json!({
                "session": store::read::session_state_patch_of(state, &self.hub),
            });

            let mut outcome = store::CommitOutcome::default();
            let targets: Vec<(&str, Option<&str>)> =
                vec![("session", Some(id)), ("session_agents", Some(id))];

            for (resource, key) in targets.clone() {
                outcome
                    .bumps
                    .push((resource.to_owned(), key.map(str::to_owned)));
            }

            outcome =
                outcome.event_with_ops("session.updated", &targets, None, None, patch, Vec::new());

            // The borrow of `state` ends HERE: `commit` serializes the whole store, and the resource it
            // answers with is read back afterwards through the same guard.

            if let Err(error) = self.commit(&inner, id, &mut outcome) {
                self.rollback_state(&mut inner, id, &before);

                return Err(error);
            }

            self.session_resource(
                &inner,
                inner
                    .sessions
                    .get(id)
                    .expect("the session still exists after a successful patch"),
            )
        };

        Ok(json!({ "session": payload }))
    }

    /// Removes one session (`api.ts:2082-2111` + `sessions.ts:8468-8498`).
    ///
    /// The counts are read off the live record BEFORE the removal, because afterwards the record is
    /// gone and the receipt could only guess. The document is written while the session is already
    /// dropped from the map (so the persisted state matches the answer), and a failed write puts the
    /// session back.
    pub async fn delete_session(&self, id: &str) -> Result<Value, ApiError> {
        // Mark ownership BEFORE the first cancellation pass. A harness delete takes the same store
        // mutex, so it either sees this row or this marker; no interleaving can slip between them.
        let _removal = {
            let mut inner = self.lock();
            // A second DELETE for the same id joins the existing removal rather than replacing its
            // marker. Once that removal settles, the ordinary unknown-session 404 applies.
            if inner.session_removals.contains_key(id) {
                return Err(ApiError::not_found(format!("Unknown session \"{id}\".")));
            }
            let state = require_session(&inner, id)?;
            let harness = state.harness().to_owned();
            inner.session_removals.insert(id.to_owned(), harness);
            SessionRemovalGuard {
                store: self,
                session_id: id,
            }
        };

        let (mut aborted_turns, mut dropped_queued, journal_dir) = {
            let inner = self.lock();
            let state = require_session(&inner, id)?;

            let aborted = u64::try_from(state.active.len()).unwrap_or(u64::MAX);
            let dropped = u64::try_from(state.pending_count()).unwrap_or(u64::MAX);
            // The journal lives in `StoreInner::journals`, not on the session: it owns a file handle and
            // a session state must stay restorable (`mod.rs`, "SHAPE OF THE STATE").
            let journal = inner
                .journals
                .get(id)
                .map(|journal| journal.directory().to_path_buf());

            (aborted, dropped, journal)
        };

        // Abort the live runs BEFORE the document moves, so an aborted continuation cannot publish
        // over the deletion (`sessions.ts:8462-8467`).
        {
            let mut inner = self.lock();

            if let Some(state) = inner.sessions.get_mut(id) {
                for run in &state.active {
                    run.cancel.cancel();
                }

                let closed = state.expire_actions(ACTION_SESSION_GONE_MESSAGE, None);

                // T16: the delete settled every question the session still had, so every question card
                // a client is holding gets its `action.closed` (`sessions.ts:2325-2335` publishes from
                // the settlement itself, not from a later read). The session id still names the frame:
                // the resource it addressed is gone, which is exactly what the frame says.
                self.publish_actions_closed(
                    id,
                    &closed,
                    store::actions::action_closed_reason(ACTION_SESSION_GONE_MESSAGE),
                );
            }
        }

        let removed = {
            let mut inner = self.lock();

            // CLOSE THE ABORT/REMOVE GAP: a pump may have claimed another turn, or an old action
            // host may have registered a question, after the first cancellation pass. Cancel and
            // expire once more in the SAME guard that removes the row, so no live work or question
            // can slip between the two critical sections.
            if let Some(state) = inner.sessions.get_mut(id) {
                // Recount after the gap-closing pass so the receipt includes any turn claimed or
                // question registered after the first read.
                aborted_turns = u64::try_from(state.active.len()).unwrap_or(u64::MAX);
                dropped_queued = u64::try_from(state.pending_count()).unwrap_or(u64::MAX);
                for run in &state.active {
                    run.cancel.cancel();
                }
                let late_closed = state.expire_actions(ACTION_SESSION_GONE_MESSAGE, None);
                self.publish_actions_closed(
                    id,
                    &late_closed,
                    store::actions::action_closed_reason(ACTION_SESSION_GONE_MESSAGE),
                );
            }

            let Some(state) = inner.remove(id) else {
                return Err(ApiError::not_found(format!("Unknown session \"{id}\".")));
            };

            let position = inner
                .session_order
                .iter()
                .position(|existing| existing == id)
                .unwrap_or(inner.session_order.len());

            let outcome = self.save(&inner);

            if let Err(error) = outcome {
                // The document still holds the session, so the live map must hold it too — put it back in
                // the LIST position it was taken out of, not at the end (`api.ts:2098-2101`).
                inner.sessions.insert(id.to_string(), state);
                inner.session_order.insert(position, id.to_string());

                return Err(error);
            }

            // The handle goes with the row: a session re-created under the same id must open its OWN new
            // log, never append to the deleted one.
            inner.journals.remove(id);

            // Successful removal owns every runtime release attached to the removed turns. Retire
            // the epoch only AFTER the durable write succeeds (a failed write reinserts `state`),
            // then notify waiters and drop action doors before any same-id recreate can install new
            // registrations. The cleanup is idempotent for the old pump's later settle/end_pump.
            let removed_turns: Vec<String> = state.turns.keys().cloned().collect();
            let epoch = store::turns::retire_session_epoch(id);
            store::turns::cleanup_removed_session(id, epoch, &removed_turns);

            state
        };

        // The per-step log is part of this session's durable footprint: a deleted session must not
        // leave events behind that a restart could replay as ghost turns (`sessions.ts:8484-8495`).
        // Memory stores never own a journal directory, so deletion must not remove one belonging to
        // a generic or chat durable root that happens to share this config's naming hint.
        if !self.is_memory() {
            if let Some(directory) = journal_dir {
                let _ = std::fs::remove_dir_all(&directory);
            } else {
                let _ = std::fs::remove_dir_all(
                    crate::persistence::sessions_dir(&self.config.root).join(id),
                );
            }
        }

        drop(removed);

        // W4b: the session's browser instances die with it (TS harness `dispose()` on
        // teardown): the registry leaves the map and kills its live instances. A session
        // re-created under this id mints a fresh empty registry (`browser-<uuid>` again).
        self.dispose_browser_instances(id).await;

        // W11/T22: the session's canvas scenes die with it too — the DELETE hook is the
        // one that disposes (the TS asymmetry: a RESET keeps its canvases, so `reset_session`
        // deliberately does NOT call this).
        self.dispose_canvas_session(id);

        // The rail's collection counter moves with an added/removed row (`api.ts:2098-2101`), and
        // the host rail hears it as a `session.updated` on the collection.
        let _ = self.hub.bump("session", None);

        let _ = self.hub.publish(
            "session.updated",
            &[crate::events::ResourceRef::host("session")],
            Some(id),
            None,
            None,
            json!({ "session_id": id, "deleted": true }),
        );

        let result = contract::DeleteSessionResult {
            deleted: true,
            session_id: id.to_string(),
            aborted_turns,
            dropped_queued_tasks: dropped_queued,
        };

        Ok(serde_json::to_value(result).unwrap_or(Value::Null))
    }

    // -----------------------------------------------------------------------
    // Reset / cancel
    // -----------------------------------------------------------------------

    /// Discards the whole conversation (`sessions.ts:8370-8459` + the receipt in
    /// `api.ts:2247-2288`).
    ///
    /// A live run OR accepted-but-unstarted work is a 409: those tasks were accepted against this
    /// harness, so the caller must stop them first (`cancel { all: true }`) rather than have them
    /// discarded silently.
    pub async fn reset_session(&self, id: &str) -> Result<Value, ApiError> {
        let (discarded_turns, discarded_threads, dropped_queued) = {
            let inner = self.lock();
            let state = require_session(&inner, id)?;

            if state.busy_or_pending() {
                return Err(ApiError::conflict(
                    "Cancel the running task before resetting the session.",
                ));
            }

            (
                u64::try_from(state.turns.len()).unwrap_or(u64::MAX),
                u64::try_from(state.host_thread_records().len()).unwrap_or(u64::MAX),
                u64::try_from(state.pending_count()).unwrap_or(u64::MAX),
            )
        };

        let revision = {
            let mut guard = self.lock();
            // One deref of the guard, so `sessions` and `journals` can be borrowed as the DISJOINT fields
            // they are (a second `inner.field` access through a `MutexGuard` re-borrows the whole guard).
            let inner = &mut *guard;

            let state = require_session_mut(inner, id)?;

            // The undo point is the FIRST thing taken: `durable_record` reconciles the live maps into the
            // record, so capturing it after the clears would roll a failed write back to the ALREADY
            // reset state (`mod.rs` rule 3).
            let before = self.snapshot_state(state);

            // A reset starts a NEW conversation: turns, threads, lanes, counters, labels, joins,
            // unreadable transcripts and the action history all go with the old one
            // (`sessions.ts:8402-8432`). Deleted turns keep their label tombstones; a reset does
            // not, because there is no survivor whose name could collide.
            state.turns.clear();
            state.turn_order.clear();
            state.threads.clear();
            state.thread_order.clear();
            state.lanes.clear();
            state.queue.clear();
            state.active.clear();
            state.steer_tx.clear();
            state.steer_mailbox.clear();
            state.steer_active = 0;
            state.turn_seq = 0;
            state.thread_seq = 0;
            state.labels.reset();
            state.invalid_threads.clear();
            // A reset is the user asking for a NEW conversation (`harness.ts:20201-20204`): the
            // conversation switch is forgotten and the server's full-toolbox seed re-runs, so the
            // fresh conversation starts like a fresh session. Created revisions are NOT dropped: they
            // are session state, and the reference's seed enumerates the live registry (which still
            // holds them) in registration order.
            state.disabled_tools.clear();
            let seeded = self.seed_discovered_tools(state);
            state.discovered_tools = seeded;
            state.sync_created_enabled();
            // `pending_actions` holds BOTH halves of the history: a live question is pending and an
            // answered or expired one is the completed list `completed_actions(limit)` projects.
            state.pending_actions.clear();
            state.answered_actions = 0;
            // The history this counter describes is gone too: after a reset there is no omitted
            // completed list to report (`ActionList::truncated` starts false again).
            state.pruned_actions = 0;
            state.record.turns.clear();
            state.record.queue.clear();
            state.record.thread_labels = None;
            state.record.thread_label_high_water = None;
            state.record.turn_invocations = None;
            state.record.invocation_threads = None;
            state.record.invalid_threads = None;
            // The reset also discards every retained turn, so the old soft-delete ledger must not
            // survive to label the next conversation's recycled ids as inactive after a restart.
            state.record.extra.remove("inactiveThreads");
            state.record.label_seeds = None;
            state.record.turn_instruction_sources = None;
            state.record.thread_sequence = None;

            state.record.status = "idle".to_string();
            state.record.last_error = None;
            state.record.updated_at = now_millis();

            // THE LEDGER RING goes with the conversation (W6): a reset starts a NEW one, so
            // every invocation record — running or terminal — and both high-waters are cleared
            // with it. The durable `agentResults` key is re-derived empty by `write_core_into`
            // at the commit below, so a restarted session cannot re-seed the old conversation's
            // ledger.
            state.agent_results.clear();
            state.agent_sequence = 0;
            state.agent_completed_order = 0;
            // THE RECORD ENGINE goes with the conversation (W9a, `harness.ts:21439`): the
            // session record stores belong to the conversation and return to empty — every
            // collection, the id counter and every change window. The durable `core.records`
            // key is re-derived by `write_core_into` at the commit below.
            state.records.reset();

            // W9b — the reset rewinds the store-wide feed too (records.ts:5279-5280), and TS's
            // `onStoreChange` wiring announces it (`api.ts:1595-1620`): the `records` counter
            // moves and the frame quotes the rewound watermarks (store_rev 0). Read under the
            // guard, while `state` is still live.
            let (records_store_rev, records_collections_rev) = state.records.watermarks();

            // The session borrow ends HERE: everything below reaches the guard through other fields
            // (`journals`, then the whole store for `commit`), and `require_session_mut` ties the
            // session borrow to the entire `StoreInner`.

            // The durable per-step log restarts with the conversation: without the truncation a
            // restart would replay the OLD turns' events onto the new record as ghost steps
            // (`sessions.ts:8433-8444`). The truncate is part of the SAME mutation, so the undo point
            // taken above covers it: a rolled-back reset never leaves an empty journal behind a full
            // record.
            if let Some(journal) = inner.journals.get_mut(id)
                && let Err(error) = journal.truncate()
            {
                // The document is what makes the reset real; a log that refuses to restart is
                // reported, exactly as a journal refusal is anywhere else in this store.
                inner.journal_problems.push(error.message);
            }

            let mut outcome = CommitOutcome::default();
            for resource in ["session", "turns", "threads", "queue", "records"] {
                outcome
                    .bumps
                    .push((resource.to_owned(), Some(id.to_owned())));
            }

            outcome = outcome.event_with_ops(
                "turn.removed",
                &[
                    ("session", Some(id)),
                    ("turns", Some(id)),
                    ("threads", Some(id)),
                    ("queue", Some(id)),
                ],
                None,
                None,
                json!({
                    "session_id": id,
                    "discarded_turns": discarded_turns,
                }),
                Vec::new(),
            );

            // W9b — the reset's `records.updated` frame (TS's `records.updated` case on the
            // engine's 'reset' notification): the two watermarks and never a record. The bump
            // rides the loop above (the reset's own bump list, not the event's targets — the
            // `records` counter moves with the session's other counters, and the event here
            // carries no target bump of its own because `event_with_ops` takes an explicit list).
            outcome = outcome.with_event(crate::store::HubEmit {
                kind: "records.updated".to_owned(),
                targets: Vec::new(),
                thread_id: None,
                turn_id: None,
                payload: json!({
                    "records": {
                        "store_rev": records_store_rev,
                        "collections_rev": records_collections_rev,
                    }
                }),
                ops: Vec::new(),
            });

            if let Err(error) = self.commit(inner, id, &mut outcome) {
                self.rollback_state(inner, id, &before);

                return Err(error);
            }

            // The terminal-idle continuation belongs to the discarded conversation. Clear it only
            // after the durable reset commits, so a refused commit leaves the exact carrier intact.
            inner
                .continuation_turns
                .retain(|(session_id, _), _| session_id != id);

            outcome.revision
        };

        // W4b: a reset starts a NEW conversation, so the old one's browser instances die with
        // it (TS harness `dispose()`): the registry leaves the map, and the session's next
        // browser-family use mints a fresh empty one.
        //
        // W11/T22 — THE TS ASYMMETRY, STATED: the canvas family does NOT follow here. TS
        // `harness.ts:7771` pins "`harness.dispose()` clears the scenes, and `reset()` does
        // not": a canvas is data, so a session reset KEEPS its canvases and they die with
        // the session's DELETE (the hook above). The pin is in `tests/canvas.rs`.
        self.dispose_browser_instances(id).await;

        let result = contract::ResetSessionResult {
            reset: true,
            session_id: id.to_string(),
            discarded_turns,
            discarded_threads,
            dropped_queued_tasks: dropped_queued,
            revision,
        };

        Ok(serde_json::to_value(result).unwrap_or(Value::Null))
    }

    /// Cancels work in a session (`sessions.ts:7488-7588` + `api.ts:2290-2349`).
    ///
    /// The default cancels the ACTIVE run only and leaves the queued backlog untouched. `all` also
    /// drops every queued turn - the records REMAIN as `cancelled` rows, because the server record is
    /// append-only until reset, so a reload still shows what was stopped - and marks every host
    /// conversation stopped. `cancelled: false` is a successful no-op.
    pub async fn cancel_session(&self, id: &str, all: bool) -> Result<Value, ApiError> {
        let (active_turn_id, dropped) = {
            let inner = self.lock();
            let state = require_session(&inner, id)?;

            // `api.ts:2334-2335`: the running turn first, and the LAST recorded turn when the session is
            // busy with a run whose row is not `running` any more. A cancel-all that only stops threads
            // therefore still names the turn it interrupted rather than answering `null`.
            let active = state
                .turns_in_index_order(false)
                .into_iter()
                .find(|turn| turn.record.status == "running")
                .map(|turn| turn.record.id.clone())
                .or_else(|| {
                    // `record.busy` is TS's "a run is executing" flag (`sessions.ts:3337`, `:7201`),
                    // and the fallback names the newest recorded turn.
                    (state.active_run_count() > 0)
                        .then(|| state.turn_order.last().cloned())
                        .flatten()
                });

            let dropped = if all {
                u64::try_from(state.pending_count()).unwrap_or(u64::MAX)
            } else {
                0
            };

            (active, dropped)
        };

        let mut cancelled = false;

        let revision = {
            let mut inner = self.lock();
            let state = require_session_mut(&mut inner, id)?;
            // Cancel-all stamps its dropped rows and session only after this guard is held, so the
            // terminal cancellation cannot be ordered before a recorder that landed first.
            let now = now_millis();
            let before = self.snapshot_state(state);

            // The live runs first: mark OUR classification before the abort, because the executor
            // rejects the run with its own cancel error and this flag is what records the turn as
            // `cancelled` rather than `error` (`sessions.ts:7506-7518`).
            let run_threads: Vec<String> = state
                .active
                .iter()
                .map(|run| run.thread_id.clone())
                .collect();

            for run in &mut state.active {
                run.cancel_requested = true;
                run.cancel.cancel();
                cancelled = true;
            }

            // A cancelled run claims nothing else in its lane, but the lane's BACKLOG survives unless
            // `all` says otherwise (`sessions.ts:7530 stopRequested`). A legacy run has `""` as its
            // conversation, which is the legacy queue and has no lane row.
            for thread_id in run_threads {
                if let Some(lane) = state.lanes.get_mut(&thread_id) {
                    lane.stop_requested = true;
                }
            }

            let closed_actions = state.expire_actions(ACTION_CANCELLED_MESSAGE, None);
            let mut stopped_hosts: Vec<String> = Vec::new();
            let mut dropped_terminal_ops: Vec<(String, Vec<Value>)> = Vec::new();

            if all {
                // Stop-ALL marks every HOST conversation stopped and drops every backlog. The
                // default `agent:<name>` conversations are internal plumbing, so they stay usable
                // (`sessions.ts:7540-7556`).
                //
                // A conversation that ACTUALLY transitioned counts as a cancellation on its own
                // (`sessions.ts:7765-7788`: `if (stopped > 0) cancelled = true`), which is the case TS
                // answers `cancelled: true` for on a session with host threads, no live run and no
                // backlog. One already stopped is a no-op, exactly as TS's `stopThread` returning
                // `false` is.
                for thread_id in state.thread_ids() {
                    if let Some(thread) = state.thread_mut(&thread_id)
                        && thread.origin == store::origin_str(contract::ThreadOrigin::Host)
                        && thread.inactive != Some(true)
                    {
                        let stopped_now = thread.status
                            != store::lifecycle_str(contract::ThreadLifecycle::Stopped);

                        thread.status =
                            store::lifecycle_str(contract::ThreadLifecycle::Stopped).to_owned();
                        stopped_hosts.push(thread_id.clone());

                        cancelled |= stopped_now;
                    }
                }

                let mut dropped_ids: Vec<String> = state.queue.clone();

                state.queue.clear();

                for lane in state.lanes.values_mut() {
                    dropped_ids.extend(lane.queue.iter().cloned());
                    lane.queue.clear();
                }

                for turn_id in &dropped_ids {
                    if let Some(ops) = store::turns::settle_dropped_turn(state, turn_id, now) {
                        cancelled = true;
                        dropped_terminal_ops.push((turn_id.clone(), ops));
                    }
                }
            }

            if !cancelled {
                // A cancel that found nothing changes no state, so it persists and publishes
                // nothing (`api.ts:2341`: `cancelled: false` is still a 200). A question that DID
                // settle above still gets its announcement, because its promise is already resolved.
                if !closed_actions.is_empty() {
                    self.publish_actions_closed(
                        id,
                        &closed_actions,
                        store::actions::action_closed_reason(ACTION_CANCELLED_MESSAGE),
                    );
                }

                return Ok(serde_json::to_value(contract::CancelSessionResult {
                    cancelled: false,
                    session_id: id.to_string(),
                    dropped_queued_tasks: 0,
                    active_turn_id,
                    revision: self.hub.revision("session", Some(id)),
                })
                .unwrap_or(Value::Null));
            }

            state.record.updated_at = now;

            // The announce payload is built while the session is still borrowed, and the borrow ends
            // before the write: `commit` serializes the whole store through the same guard.
            let payload = json!({
                "session": store::read::session_state_patch_of(state, &self.hub),
            });

            // The `turn` target has to be a live String for the whole announce, so the key is owned
            // outside the vector rather than borrowed out of a temporary.
            let turn_resource = active_turn_id
                .as_ref()
                .map(|turn_id| store::turn_key(id, turn_id));

            let mut targets: Vec<(&str, Option<&str>)> =
                vec![("session", Some(id)), ("queue", Some(id))];

            if let Some(key) = turn_resource.as_deref() {
                targets.push(("turn", Some(key)));
            }

            let mut outcome = CommitOutcome::default();

            for (resource, key) in targets.clone() {
                outcome
                    .bumps
                    .push((resource.to_owned(), key.map(str::to_owned)));
            }

            // Stop-all also owns the roster half of this commit. Publish every live host row after
            // its status changed, including rows that were already stopped when another cancellation
            // made this commit necessary; the no-op path above still publishes nothing.
            if !stopped_hosts.is_empty() {
                outcome
                    .bumps
                    .push(("threads".to_owned(), Some(id.to_owned())));
            }

            for target in &stopped_hosts {
                outcome
                    .bumps
                    .push(("thread".to_owned(), Some(store::thread_key(id, target))));
                let row = read::thread_row_of(state, target).map_or(Value::Null, |row| json!(row));
                outcome.events.push(store::threads::read_thread_emit(
                    "thread.upsert",
                    id,
                    target,
                    &json!({ "thread": row }),
                ));
            }

            // Dropped queued turns need the same terminal row/display/usage frames as a run that
            // finished, otherwise a subscriber keeps its old `queued` row and Stop affordance.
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

            // T16: the cancel settled every question it found, so each one announces itself on the
            // `actions` resource (`api.ts:1126-1138` moves that counter once per settlement). The
            // frames ride the same write, so a failed document never publishes a settlement that was
            // rolled back.
            for request_id in &closed_actions {
                outcome = outcome.event(
                    "action.closed",
                    &[("actions", Some(id))],
                    None,
                    active_turn_id.as_deref(),
                    json!({
                        "action_closed": {
                            "request_id": request_id,
                            "reason": store::actions::action_closed_reason(
                                ACTION_CANCELLED_MESSAGE,
                            ),
                        }
                    }),
                );
            }

            // The final header patch is deliberately last: terminal turn, display, usage and roster
            // frames have already described the rows it summarizes. `event_with_ops` retains the
            // existing target-bump recipe; the publisher stamps its post-bump revision into payload.
            outcome = outcome.event_with_ops(
                "session.updated",
                &targets,
                None,
                active_turn_id.as_deref(),
                payload,
                Vec::new(),
            );

            if let Err(error) = self.commit(&inner, id, &mut outcome) {
                self.rollback_state(&mut inner, id, &before);

                return Err(error);
            }

            outcome.revision
        };

        let result = contract::CancelSessionResult {
            cancelled,
            session_id: id.to_string(),
            dropped_queued_tasks: dropped,
            active_turn_id,
            revision,
        };

        Ok(serde_json::to_value(result).unwrap_or(Value::Null))
    }

    // -----------------------------------------------------------------------
    // Submit
    // -----------------------------------------------------------------------

    /// The one submit surface (`sessions.ts:6047-6101` `dispatch`).
    ///
    /// A slash line becomes a fully-recorded COMMAND turn that is terminal before this call returns
    /// (no model, no queue, no lane); everything else goes to the queue path untouched.
    ///
    /// Returns the `202` [`contract::TaskReceipt`].
    pub async fn submit_task(
        &self,
        id: &str,
        request: SubmitTaskRequest,
    ) -> Result<Value, ApiError> {
        // `parseCommandLine` answers "not a command" for text that does not start with `/` after
        // trimming, and a `/name` that is not a registered command still takes the COMMAND path
        // because the refusal is the answer (`core/command.ts:170-188`, `sessions.ts:6054-6062`).
        if store::commands::is_command_prompt(&request.input) {
            return self
                .submit_command(id, &request)
                .await
                .map(|receipt| json!(receipt));
        }

        self.submit_queued(id, request)
            .await
            .map(|receipt| json!(receipt))
    }

    // -----------------------------------------------------------------------
    // Shared helpers
    // -----------------------------------------------------------------------

    /// The current session resource, for a caller that already holds the guard.
    ///
    /// Both live figures come out of the SAME guard: `endpoint` from the session's own settings and
    /// credential (`api-reads.ts:225 providerDefaultsOf(record.settings)`), `runtime_execution` from
    /// the store's host view of the deployment (`api-reads.ts:226 context.runtime.threadExecution`).
    /// [`StoreConfig`] owns only the SESSION deployment (root, caps, TTLs); the process runtime lives
    /// in [`crate::config::ServerConfig`], which the host loads once and pushes in through
    /// [`Store::set_host_view`] — so no environment read happens inside a request, and two reads of
    /// one session cannot disagree.
    pub(crate) fn session_resource(
        &self,
        inner: &store::StoreInner,
        state: &SessionState,
    ) -> Value {
        serde_json::to_value(store::read::session_resource_of(
            state,
            &self.hub,
            inner.runtime_config(),
        ))
        .unwrap_or(Value::Null)
    }

    /// The roster keys a session accepts a model or an agent PATCH for
    /// (`normalizeAgentModels`' member set: `Object.keys(harness.agents)`, `sessions.ts:4494`).
    pub(crate) fn roster_of(&self, id: &str) -> Result<Vec<String>, ApiError> {
        let inner = self.lock();
        let state = require_session(&inner, id)?;

        Ok(state.roster())
    }

    /// The durable snapshot a mutation rolls back to, captured before the mutation runs.
    ///
    /// WHY A RECORD RATHER THAN A FULL STATE CLONE: `TurnState` owns a `Box<dyn Projector>`, which
    /// is not `Clone`, and the projector is a pure fold of the turn's recorded events (`live ==
    /// replay`). Rebuilding the state from the prior record therefore restores every projector
    /// exactly, using the same code path a restart uses - one mechanism, not two.
    pub(crate) fn snapshot_state(
        &self,
        state: &SessionState,
    ) -> crate::persistence::HarnessSessionRecord {
        state.projected_record(self)
    }

    /// Rebuilds one session's state from a prior record after a failed write, keeping the handles a
    /// record cannot carry (the live runs, the steering channels, the lanes, the parked questions, the
    /// credential).
    ///
    /// The journal needs no restoring: it lives in [`StoreInner::journals`] and this store only ever
    /// appends to it, so a rolled-back mutation leaves the log one write ahead — which is what the
    /// "durable state committed, replay log degraded" rule already tolerates
    /// (`sessions.ts:1121-1131`).
    pub(crate) fn rollback_state(
        &self,
        inner: &mut store::StoreInner,
        id: &str,
        previous: &crate::persistence::HarnessSessionRecord,
    ) {
        // The current state is TAKEN out of the map rather than borrowed, because the rebuilt state
        // replaces it in place. The LIST order is left alone, so a rollback never reorders the rail.
        let current = inner.sessions.remove(id);

        let Ok(mut rebuilt) = self.restore_session(previous.clone()) else {
            // A record this store just wrote must rebuild; if it somehow does not, put the caller's
            // state back and let the 500 report the failed write.
            if let Some(current) = current {
                inner.sessions.insert(id.to_owned(), current);
            }

            return;
        };

        if let Some(current) = current {
            rebuilt.active = current.active;
            rebuilt.steer_tx = current.steer_tx;
            rebuilt.lanes = current.lanes;
            rebuilt.pending_actions = current.pending_actions;
            rebuilt.answered_actions = current.answered_actions;
            // The dropped-history count belongs to the live session, not the record it was rebuilt
            // from, so a rollback keeps reporting the same truncated history.
            rebuilt.pruned_actions = current.pruned_actions;
            // The credential is not in the record by design, so a rollback that rebuilt the state from
            // one would otherwise silently drop the session's own endpoint key.
            rebuilt.provider_key = current.provider_key;
            rebuilt.disposed = current.disposed;
            rebuilt.checkpoint_at = current.checkpoint_at;
            rebuilt.expires = current.expires;
        }

        inner.sessions.insert(id.to_owned(), rebuilt);
    }

    /// The create-path publish, which needs five counters to move and one event to go out
    /// (`api.ts:2005-2017`).
    ///
    /// The bumps come FIRST and the resource is built AFTER them, because every revision the resource
    /// prints is a hub counter: a resource built before the bump would report the state of the world the
    /// create just replaced.
    fn built_session_payload(&self, inner: &store::StoreInner, id: &str) -> Value {
        let state = require_session(inner, id).expect("the session was just inserted");

        let resources: Vec<(&str, Option<&str>)> = vec![
            ("session", Some(id)),
            ("definition", Some(id)),
            ("turns", Some(id)),
            ("threads", Some(id)),
            ("session", None),
        ];

        for (resource, key) in resources {
            let _ = self.hub.bump(resource, key);
        }

        let resource = self.session_resource(inner, state);
        let patch = json!({ "session": store::read::session_state_patch_of(state, &self.hub) });

        let _ = self.hub.publish(
            "session.updated",
            &[
                crate::events::ResourceRef::new("session", Some(id.to_owned())),
                crate::events::ResourceRef::host("session"),
            ],
            Some(id),
            None,
            None,
            patch,
        );

        resource
    }

    /// The tool working directory a run's tools use (see `ports::TurnInput::cwd`).
    #[must_use]
    pub fn workspace(&self) -> std::path::PathBuf {
        tool_cwd(&self.config.root)
    }
}

// ---------------------------------------------------------------------------
// Message constants the lifecycle shares with the turn layer
// ---------------------------------------------------------------------------

/// `ACTION_CANCELLED_MESSAGE` (`sessions.ts:330-331`).
pub const ACTION_CANCELLED_MESSAGE: &str = "The action request was cancelled before the owner answered. Ask again only if the question is still required.";

/// `ACTION_RUN_ENDED_MESSAGE` (`sessions.ts:332-333`).
pub const ACTION_RUN_ENDED_MESSAGE: &str = "The run ended before the action request was answered. Ask again if the question is still required.";

/// `ACTION_SESSION_GONE_MESSAGE` (`sessions.ts:334-335`).
pub const ACTION_SESSION_GONE_MESSAGE: &str =
    "The session was removed before the action request was answered.";

/// `ACTION_DUPLICATE_MESSAGE` (`sessions.ts:336`).
pub const ACTION_DUPLICATE_MESSAGE: &str =
    "An action request with this requestId is already pending.";

/// The turn-level sentence a cancelled run reports (`sessions.ts:7344`).
pub const CANCELLED_RUN_MESSAGE: &str = "The run was cancelled.";

// ---------------------------------------------------------------------------
// Query helpers (`api.ts:481-501`)
// ---------------------------------------------------------------------------

/// The resolved paging window of one route (`api-paging.ts:95-121` through `paging::resolve_limit`
/// and `paging::decode_cursor`).
#[derive(Debug, Clone, Copy)]
pub struct PageWindow {
    pub cursor: u64,
    pub limit: u64,
}

/// Reads `limit`/`cursor` the way every paged route does. The `epoch` is the hub's, because a cursor
/// this server issued always names the CURRENT process epoch (`api-paging.ts:53-58`).
pub(crate) fn paging_query(query: &Query, epoch: &str) -> Result<PageWindow, ApiError> {
    let limit = paging::resolve_limit(param(query, "limit"))?;
    let cursor = paging::decode_cursor(epoch, param(query, "cursor"))?;

    Ok(PageWindow { cursor, limit })
}

/// `paramOf` (`api.ts:482-488`): trimmed, and an absent-or-empty value is "not supplied".
#[must_use]
pub(crate) fn param<'a>(query: &'a Query, name: &str) -> Option<&'a str> {
    query
        .get(name)
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// `enumParamOf` (`api.ts:491-501`): an unrecognized value is a 400 naming the parameter.
pub(crate) fn enum_param<'a>(
    query: &'a Query,
    name: &str,
    allowed: &[&'static str],
) -> Result<Option<&'a str>, ApiError> {
    let Some(value) = param(query, name) else {
        return Ok(None);
    };

    if allowed.contains(&value) {
        return Ok(Some(value));
    }

    Err(ApiError::bad_request(format!(
        "Query parameter \"{name}\" must be one of: {}.",
        allowed.join(", ")
    )))
}

/// `requireObjectBody` (`api.ts:512-518`).
pub(crate) fn require_object(body: &Value) -> Result<serde_json::Map<String, Value>, ApiError> {
    match body {
        Value::Object(map) => Ok(map.clone()),
        _ => Err(ApiError::bad_request(
            "The request body must be a JSON object.",
        )),
    }
}

/// `Unknown session "<id>".` (`sessions.ts:2355-2362`).
pub(crate) fn require_session<'a>(
    inner: &'a store::StoreInner,
    id: &str,
) -> Result<&'a SessionState, ApiError> {
    inner
        .session(id)
        .ok_or_else(|| ApiError::not_found(format!("Unknown session \"{id}\".")))
}

/// The mutable form of [`require_session`].
pub(crate) fn require_session_mut<'a>(
    inner: &'a mut store::StoreInner,
    id: &str,
) -> Result<&'a mut SessionState, ApiError> {
    if inner.session(id).is_none() {
        return Err(ApiError::not_found(format!("Unknown session \"{id}\".")));
    }

    Ok(inner
        .session_mut(id)
        .expect("the session was just confirmed present"))
}

/// `renameSession`'s title rule (`sessions.ts:1765-1783`): trimmed, blank clears, bounded at 200.
#[must_use]
pub fn normalize_title(value: Option<&str>) -> Option<String> {
    let text = value?.trim();

    if text.is_empty() {
        return None;
    }

    Some(text.chars().take(MAX_SESSION_TITLE_CHARS).collect())
}

/// `normalizeAgentModels` (`harnesses/registry.ts:439-464`), against THIS session's roster.
pub(crate) fn parse_agent_models(
    value: &Value,
    members: &[String],
) -> Result<Vec<(String, String)>, ApiError> {
    let Value::Object(map) = value else {
        return Err(ApiError::bad_request(
            "`agentModels` must be an object mapping agent ids to model ids.",
        ));
    };

    let mut resolved = Vec::with_capacity(map.len());

    for (agent, model) in map {
        if !members.iter().any(|member| member == agent) {
            return Err(ApiError::bad_request(format!(
                "`agentModels` names \"{agent}\", which is not a member of this harness. Members: {}.",
                members.join(", ")
            )));
        }

        let Value::String(text) = model else {
            return Err(ApiError::bad_request(format!(
                "`agentModels.{agent}` must be a model id string."
            )));
        };

        let model = text.trim();

        if model.is_empty() {
            return Err(ApiError::bad_request(format!(
                "`agentModels.{agent}` cannot be empty."
            )));
        }

        // The bound is TS's `.length`, i.e. UTF-16 code units (`registry.ts:432`).
        if model.encode_utf16().count() > crate::registry::presets::MAX_MODEL_ID_LENGTH {
            return Err(ApiError::bad_request(format!(
                "`agentModels.{agent}` cannot exceed {} characters.",
                crate::registry::presets::MAX_MODEL_ID_LENGTH
            )));
        }

        resolved.push((agent.clone(), model.to_string()));
    }

    Ok(resolved)
}

/// The `core` block a brand-new session commits (`harness.snapshot()` of a fresh harness,
/// `sessions.ts:1928-1929`): empty rosters and every sequence high-water at zero.
///
/// It states EXACTLY the keys [`SessionState::write_core_into`] writes and the `restore_*` decoders read,
/// because `Store::restore_session` is also the create path: a session that boots empty and one that
/// reloads from its own first commit must decode to the same live state, including
/// `legacy_pumping` (false, because `threads` is present).
#[must_use]
pub fn initial_core_value() -> Value {
    let mut core = json!({
        "version": 1,
        "activeThreadId": null,
        "threads": [],
        "threadSequence": 0,
        "createdTools": [],
        "createdToolCount": 0,
        "disabledTools": [],
        "agentTools": {},
        // `core/discovery.ts`: absent means ENABLED; stating it keeps a document written by this build
        // from reading as "pre-discovery".
        "discovery": { "enabled": true },
        "taskRows": [],
        "sessionAgentOverrides": [],
        "steerMailbox": {},
        "steerActive": 0,
        // The invocation ledger starts empty (W6): a fresh session has run nothing, and stating
        // the key keeps a document written by this build reading as "ledger recorded, empty"
        // rather than "predates the ledger".
        "agentResults": [],
    });

    // THE RECORD ENGINE's fresh shape (W9a): TS states the `records` key unconditionally
    // (`harness.ts:19630` — `records: recordEngine.snapshot()` of an empty engine), so a
    // fresh session's document carries the four empty built-ins rather than an absent key.
    core.as_object_mut()
        .expect("the literal is an object")
        .insert(
            "records".to_owned(),
            crate::store::records::RecordsStore::fresh().snapshot(),
        );

    core
}

/// `validateInput` (`sessions.ts:1278-1290`), shared by both submit surfaces so the two cannot
/// disagree about what a valid task is.
pub(crate) fn validate_input(raw: &str, attachment_count: usize) -> Result<String, ApiError> {
    let input = raw.trim().to_string();

    if input.is_empty() && attachment_count == 0 {
        return Err(ApiError::bad_request(EMPTY_TASK_MESSAGE));
    }

    // NO length ceiling: `MAX_INPUT_CHARS` (200,000) and its 413 were removed by the
    // unrestricted-admission wave. The trimmed text is the whole validity rule here; the published
    // `input_chars` limit is the JS-safe sentinel.

    Ok(input)
}

/// The queue ordinal a receipt reports: `findIndex(row.turn_id) + 1`, or absent when the submit is
/// not in a backlog (`api.ts:2195-2230`).
#[must_use]
pub fn queue_position(state: &SessionState, turn_id: &str) -> Option<u64> {
    queue_rows_of(state)
        .iter()
        .position(|row| row.turn_id == turn_id)
        .map(|position| u64::try_from(position).unwrap_or(u64::MAX) + 1)
}

/// The four links every receipt carries (`api.ts:2233-2241`), built from the mount + the ids the
/// submit knows.
#[must_use]
pub fn receipt_links(session_id: &str, turn_id: &str, thread_id: Option<&str>) -> TaskReceiptLinks {
    let root = crate::contract::HARNESS_API_ROOT;

    TaskReceiptLinks {
        turn: format!("{root}/sessions/{session_id}/turns/{turn_id}"),
        turns: format!("{root}/sessions/{session_id}/turns"),
        thread: thread_id.map_or_else(
            || format!("{root}/sessions/{session_id}/turns"),
            |thread| format!("{root}/sessions/{session_id}/threads/{thread}"),
        ),
        stream: format!("{root}/stream"),
    }
}

/// The `TaskReceipt` body of one accepted submit (`api.ts:2223-2244`).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn receipt(
    session_id: &str,
    turn_id: &str,
    status: contract::SessionTurnStatus,
    thread_id: Option<&str>,
    steered_thread_id: Option<&str>,
    queue_position: Option<u64>,
    session_revision: u64,
    accepted_at: u64,
) -> TaskReceipt {
    TaskReceipt {
        session_id: session_id.to_string(),
        turn_id: turn_id.to_string(),
        status,
        thread_id: thread_id
            .or(steered_thread_id)
            .unwrap_or_default()
            .to_string(),
        steered: steered_thread_id.map(|_| true),
        steered_thread_id: steered_thread_id.map(str::to_string),
        queue_position,
        session_revision,
        accepted_at,
        links: receipt_links(session_id, turn_id, thread_id),
    }
}

/// `sessions.ts:419` `VIEW_CHECKPOINT_INTERVAL_MS`, re-exported where the recorder reads it.
pub const CHECKPOINT_INTERVAL_MS: u64 = store::CHECKPOINT_INTERVAL_MS;

/// The queue preview bound, re-exported for the command/task paths that print a row.
pub const QUEUE_PREVIEW: usize = QUEUE_PREVIEW_CHARS;

/// A queued row's bounded preview, so the pump and the queue page cannot state different text.
#[must_use]
pub fn queued_prompt_preview(prompt: &str) -> String {
    prompt_preview(prompt, QUEUE_PREVIEW_CHARS)
}

// ---------------------------------------------------------------------------
// THE INVOCATION LEDGER (W6, T14)
// ---------------------------------------------------------------------------
//
// TypeScript origin: `engine/harness.ts`'s `invocationRecords` map + `registerInvocation`
// (:5573), the terminal transition (`finishInvocation`), `pruneInvocationRecords` (:5558-5571),
// `agentManageView` (:6084-6140), `agentResultFor` (:6254-6600), the preview/page/candidate
// helpers (:5826-5920, :6030-6060, :6160-6210) and the durable `HarnessAgentResultSnapshot`
// (`engine/types/index.ts:5787-5861`). The bounds are `engine/core/agent-limits.ts:30-38`.
//
// WHY THE RING LIVES ON `SessionState`: the ledger is session-scoped state (the TS ring is the
// harness's, and this crate serves each conversation through its own session), the store lock
// serializes every writer, and `write_core_into`/`restore_session` already fold the session's
// live maps into the document — so the durable half follows the typed-key pattern exactly
// (`core.agentResults`, terminal rows only).

/// `AGENT_RESULT_RETENTION` (`agent-limits.ts:34`): the ring's terminal-row bound. Running rows
/// are retained WITHOUT bound by this policy, so a long-running invocation is always addressable.
pub const AGENT_RESULT_RETENTION: usize = 64;
/// `AGENT_MANAGE_LIST_PER_AGENT` (`agent-limits.ts:32`): the per-agent preview cap.
pub const AGENT_MANAGE_LIST_PER_AGENT: usize = 5;
/// `AGENT_MANAGE_PREVIEW_CHARS` (`agent-limits.ts:30`): the preview clip.
pub const AGENT_MANAGE_PREVIEW_CHARS: usize = 200;
/// `AGENT_RESULT_PAGE_CHARS` / `AGENT_RESULT_PAGE_MAX_CHARS` (`agent-limits.ts:36-38`).
pub const AGENT_RESULT_PAGE_CHARS: u64 = 4_000;
pub const AGENT_RESULT_PAGE_MAX_CHARS: u64 = 8_000;
/// `AGENT_ANSWER_CANDIDATE_CAP` (`types/index.ts:5969` note): the last N substantive turns.
pub const AGENT_ANSWER_CANDIDATE_CAP: usize = 4;
/// `AGENT_ANSWER_CANDIDATE_CHARS` (`types/index.ts:5758` note): the per-candidate capture cap.
pub const AGENT_ANSWER_CANDIDATE_CHARS: usize = 32_000;
/// `TOOL_ACTIVITY_NAME_CAP` (`agent-limits.ts`, issue 0032): the busiest-names bound.
pub const TOOL_ACTIVITY_NAME_CAP: usize = 8;

/// One ledger row, the durable superset of TS's `AgentInvocationRecord` /
/// `HarnessAgentResultSnapshot`. `status` excludes `Running` on every PERSISTED row by
/// construction (the writer never serialized an unfinished run); the live ring holds running
/// rows too, and `write_core_into` drops them on the floor with the note beside the key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentInvocationRecord {
    /// The run's minted invocation id (the turn loop's root-flow identity).
    pub invocation_id: String,
    /// Run sequence, stamped at register from the session high-water; unique, so the per-agent
    /// listing order (`recordsForAgent`, sequence DESC) is total.
    pub sequence: u64,
    pub agent: String,
    /// The rank the session's ladder resolved at register time (the row carries it so a
    /// restored row states its own authority without re-resolving a changed map).
    pub rank: contract::AgentRank,
    pub kind: crate::ports::AgentRunKind,
    pub status: crate::ports::AgentRunStatus,
    /// Epoch milliseconds, reused from the run's own start stamp (TS's DEFECT M1 rule: the
    /// live `ageMs` and the terminal `durationMs` measure from the SAME instant).
    pub started_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    /// THE PARENT CALL'S IDENTITY (W7, `AgentInvocationRecord.parentCallId`/`parentScope`):
    /// stamped at register from the run's seed on a delegated/fork child's row, absent on a
    /// root row. It is what lets a delegation address ITS OWN record while a sibling
    /// delegation to the same agent is in flight.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_scope: Option<String>,
    /// The completed answer text; empty for failed/cancelled (their text is
    /// `partial_content`, and the pair carries ONE answer string between them).
    #[serde(default)]
    pub content: String,
    /// The unfinished run's forensic partial — the last assistant text it committed
    /// (absent when it said nothing substantive; never empty).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partial_content: Option<String>,
    /// Assistant turns the unfinished run had committed (issue 0033's pair with
    /// `partial_content`; absent on a completed row).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancelled_at_message: Option<u64>,
    /// Monotonic completion order, stamped at every terminal transition. `None` is a running
    /// row (never persisted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_order: Option<u64>,
    /// Required for failed/cancelled, absent on completed (TS's snapshot rule).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// WHY the run reached a non-concluded terminal state. This port records no closed
    /// stop-cause vocabulary yet (the `HarnessRunStopReason` union is W7+), so every row
    /// leaves this absent today; the door still projects it when a writer states one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// COMPLETED-ONLY (the snapshot refuses the key elsewhere): the 0-based index of the
    /// answer message within the run's own committed transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_message_index: Option<u64>,
    /// COMPLETED-ONLY, absent (never `[]`) when the run had no substantive turn besides its
    /// answer: the ordinary single-answer run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answer_candidates: Vec<crate::ports::AgentAnswerCandidate>,
    /// Non-completed rows only (TS's `finishInvocation` writes it there), absent when the run
    /// registered no call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_activity: Option<crate::ports::AgentToolActivity>,
}

// ---------------------------------------------------------------------------
// THE BRANCH LEDGER (W7b, `HarnessBranchRecord` + `branchRecords`)
// ---------------------------------------------------------------------------
//
// TS's `createBranchRecord` (`harness.ts:13932-13946`): a branch record is born `running`,
// bounded by `forks.maxBranchRecords` (`MAX_BRANCH_RECORDS` = 64, `branch.ts:70`), pruned on
// every terminal transition AND at creation (`pruneBranchRecords`, `branch.ts:1069-1091`:
// active records are NEVER evicted — evicting one would orphan a live branch — and the newest
// terminal records fill the remaining capacity, input order preserved). Ephemeral: the ledger
// is NOT part of the snapshot (`branch.ts:28-29`), so it lives on `SessionState` beside the
// roster and `write_core_into` never serializes it.

/// One retained branch record (`HarnessBranchRecord` = the summary + the materializer's exact
/// `toolCallIds` + the cloned messages + the status, `harness.ts:13932-13937`).
#[derive(Clone, Debug)]
pub struct BranchRecord {
    pub branch_id: String,
    /// `'fork'` today (the autoanswer kind is W8+); a string column like the thread row's.
    pub kind: String,
    /// The agent the branch runs as — the requester's agent (same-rank actor).
    pub agent: String,
    pub label: Option<String>,
    /// The requester's own branch when IT runs inside one (nesting lineage).
    pub source_branch_id: Option<String>,
    /// The requester's conversation at fork time (`HarnessBranchSummary.sourceThreadId`).
    pub source_thread_id: Option<String>,
    /// THE PERSISTENT OWNER (M2, `harness.ts:14657-14660`): the conversation the requester
    /// runs in — what `deleteThread` purges against. Absent for a threadless requester.
    pub thread_id: Option<String>,
    /// The creating `threadFork` call's id.
    pub call_id: Option<String>,
    /// The creating call's SCOPE (the requester run's turn id): the settle-path fork
    /// backstop resolves the fork task's liveness through the `(parent_scope, call_id)`
    /// pair the board keys on.
    pub parent_scope: Option<String>,
    /// Ordinary-fork nesting depth (a root's fork is 1, `branch.ts:57-60`).
    pub fork_depth: u32,
    /// The requester's model at fork time (the record's baseline).
    pub model: String,
    /// The `allowFamilyWrites: true` opt-in, recorded at creation (F1): the three write doors
    /// read it back; absence is `false`.
    pub allow_family_writes: bool,
    /// `running` | `completed` | `failed` | `cancelled`.
    pub status: String,
    /// The materialized clone at creation, re-captured at the terminal transition (TS's
    /// `finishBranch` `detail.messages` — a terminal branch is FROZEN).
    pub messages: Vec<crate::contract::HarnessMessage>,
    /// The completed answer text (completed rows only).
    pub result: Option<String>,
    /// The failure/cancellation error info's message (non-completed rows).
    pub error: Option<String>,
    /// The materializer's exact origin -> branch tool-id mapping, encounter order.
    pub tool_call_ids: Vec<(String, String)>,
}

/// `pruneBranchRecords` (`branch.ts:1069-1091`): keep EVERY active (running) record, then the
/// NEWEST terminal records up to the remaining capacity; input order preserved.
#[must_use]
pub fn prune_branch_records(records: &[BranchRecord], max_records: usize) -> Vec<BranchRecord> {
    if records.len() <= max_records {
        return records.to_vec();
    }

    let active_count = records
        .iter()
        .filter(|record| record.status == crate::tools::thread_fork::BRANCH_STATUS_RUNNING)
        .count();
    let terminal_budget = max_records.saturating_sub(active_count);

    // Mark the newest terminal records for retention, walking backwards.
    let mut retained: HashSet<usize> = HashSet::new();
    let mut kept = 0usize;

    for index in (0..records.len()).rev() {
        if kept >= terminal_budget {
            break;
        }

        if records[index].status != crate::tools::thread_fork::BRANCH_STATUS_RUNNING {
            retained.insert(index);
            kept += 1;
        }
    }

    records
        .iter()
        .enumerate()
        .filter(|(index, record)| {
            record.status == crate::tools::thread_fork::BRANCH_STATUS_RUNNING
                || retained.contains(index)
        })
        .map(|(_, record)| record.clone())
        .collect()
}

impl SessionState {
    /// `branchRecordOf` (`harness.ts:11498-11499`): the ledger's one read — the cancel arm,
    /// the delegate branch-write gate's record lookup and W8's thread tools all resolve
    /// through it.
    #[must_use]
    pub fn branch_record_of(&self, branch_id: &str) -> Option<&BranchRecord> {
        self.branch_records
            .iter()
            .find(|record| record.branch_id == branch_id)
    }

    /// `createBranchRecord`'s push half: the record goes in born `running`, then the bound
    /// prune runs (TS bounds at creation too — `harness.ts:13940-13942`).
    pub fn push_branch_record(&mut self, record: BranchRecord) {
        self.branch_records.push(record);
        self.branch_records = prune_branch_records(
            &self.branch_records,
            crate::tools::thread_fork::MAX_BRANCH_RECORDS,
        );
    }

    /// `finishBranch` (`harness.ts:11506-11537`): the idempotent terminal transition —
    /// returns true only for the call that actually moved a `running` record to terminal
    /// (the only call allowed to report the terminal), replaces the record's messages/result/
    /// error when the caller states them, and prunes on every transition.
    pub fn finish_branch_record(
        &mut self,
        branch_id: &str,
        status: &str,
        messages: Option<Vec<crate::contract::HarnessMessage>>,
        result: Option<String>,
        error: Option<String>,
    ) -> bool {
        let Some(record) = self
            .branch_records
            .iter_mut()
            .find(|record| record.branch_id == branch_id)
        else {
            return false;
        };

        if record.status != crate::tools::thread_fork::BRANCH_STATUS_RUNNING {
            return false;
        }

        record.status = status.to_owned();

        if let Some(messages) = messages {
            record.messages = messages;
        }

        if let Some(result) = result {
            record.result = Some(result);
        }

        if let Some(error) = error {
            record.error = Some(error);
        }

        self.branch_records = prune_branch_records(
            &self.branch_records,
            crate::tools::thread_fork::MAX_BRANCH_RECORDS,
        );

        true
    }
}

impl SessionState {
    /// `registerInvocation` (`harness.ts:5573-5605`): the row goes in at RUN START with its
    /// start stamp and identity, then the retention prune runs (the TS order — the cap is
    /// stated after the push, and a running row is never the evicted one).
    pub fn register_invocation(&mut self, start: &crate::ports::AgentRunStart) {
        self.agent_sequence = self.agent_sequence.saturating_add(1);

        self.agent_results.push(AgentInvocationRecord {
            invocation_id: start.invocation_id.clone(),
            sequence: self.agent_sequence,
            agent: start.agent.clone(),
            rank: start.rank,
            kind: start.kind,
            status: crate::ports::AgentRunStatus::Running,
            started_at: start.started_at,
            thread_id: start.thread_id.clone(),
            parent_call_id: start.parent_call_id.clone(),
            parent_scope: start.parent_scope.clone(),
            content: String::new(),
            partial_content: None,
            cancelled_at_message: None,
            completed_order: None,
            error: None,
            stop_reason: None,
            duration_ms: None,
            answer_message_index: None,
            answer_candidates: Vec::new(),
            tool_activity: None,
        });

        self.prune_invocations();
    }

    /// `pruneInvocationRecords` (`harness.ts:5558-5571`): evict the OLDEST TERMINAL rows only,
    /// bounded by the overflow; a running row survives without bound.
    fn prune_invocations(&mut self) {
        let overflow = self
            .agent_results
            .len()
            .saturating_sub(AGENT_RESULT_RETENTION);

        if overflow == 0 {
            return;
        }

        let mut removable: Vec<usize> = self
            .agent_results
            .iter()
            .enumerate()
            .filter(|(_, record)| record.status != crate::ports::AgentRunStatus::Running)
            .map(|(index, _)| index)
            .collect();

        removable.sort_by_key(|&index| self.agent_results[index].sequence);

        for index in removable.iter().take(overflow).rev() {
            self.agent_results.remove(*index);
        }
    }

    /// The terminal transition (`finishInvocation`): stamps `completedOrder`, moves the row to
    /// its terminal status and writes TS's field split — `content` for a completed run, the
    /// forensic pair (`partial_content`/`cancelled_at_message`/`error`) for every other one.
    /// An unknown invocation id (pruned out of the window, or never registered) is the honest
    /// no-op.
    pub fn finish_invocation(
        &mut self,
        invocation_id: &str,
        outcome: crate::ports::AgentRunOutcome,
    ) {
        let Some(record) = self.agent_results.iter_mut().find(|record| {
            record.invocation_id == invocation_id
                && record.status == crate::ports::AgentRunStatus::Running
        }) else {
            return;
        };

        self.agent_completed_order = self.agent_completed_order.saturating_add(1);
        record.completed_order = Some(self.agent_completed_order);
        record.status = outcome.status;
        record.duration_ms = Some(outcome.duration_ms);

        if outcome.status == crate::ports::AgentRunStatus::Completed {
            record.content = outcome.content;
            record.answer_message_index = outcome.answer_message_index;
            record.answer_candidates = outcome.answer_candidates;
            return;
        }

        // THE UNFINISHED ROWS: the error is required, the partial only when the run actually
        // said something, and the tally only when it actually called something (TS's AC6:
        // "did nothing" and "reported nothing" stay different).
        record.error = outcome.error;
        record.partial_content = outcome
            .partial_content
            .filter(|text| !text.trim().is_empty());
        record.cancelled_at_message = outcome.cancelled_at_message;
        record.tool_activity = project_tool_activity(
            outcome.tool_calls,
            outcome.tool_settled,
            &outcome.tool_names,
        );
    }
}

/// Issues 0032's projection: the capped busiest-names view, absent (never `{calls: 0}`) when
/// the run registered no call. `by_name` orders by calls DESC with the name ASC as the
/// tie-break, so the list is deterministic across runs.
fn project_tool_activity(
    calls: u64,
    settled: u64,
    names: &[(String, u64)],
) -> Option<crate::ports::AgentToolActivity> {
    if calls == 0 {
        return None;
    }

    let mut ordered: Vec<&(String, u64)> = names.iter().collect();
    ordered.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));

    let truncated = ordered.len() > TOOL_ACTIVITY_NAME_CAP;

    Some(crate::ports::AgentToolActivity {
        calls,
        settled,
        by_name: ordered
            .iter()
            .take(TOOL_ACTIVITY_NAME_CAP)
            .map(|(name, calls)| crate::ports::AgentToolName {
                name: name.clone(),
                calls: *calls,
            })
            .collect(),
        truncated,
    })
}

/// Tolerant reader of the `core.agentResults` key (`readAgentResults`, `core/snapshot.ts`):
/// every row that parses into the record shape counts, the rest is dropped (a durable file is
/// never a reason to fail a boot — the rule every other `restore_*` here keeps). Terminal rows
/// only: a hand-edited `running` row would re-seed a run nothing owns, so it is dropped like
/// the malformed ones.
#[must_use]
pub fn restore_agent_results(core: &Value) -> Vec<AgentInvocationRecord> {
    core.get("agentResults")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| serde_json::from_value::<AgentInvocationRecord>(row.clone()).ok())
                .filter(|record| record.status != crate::ports::AgentRunStatus::Running)
                .collect()
        })
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// THE TWO DOORS' COMPUTATION (agentManageView / agentResultFor)
// ---------------------------------------------------------------------------

/// UTF-16 code-unit length — TS's `text.length` unit, so every count this ledger publishes
/// (`contentLength`, the clip bounds, the clamp note's `{total}`) states the figure a TS
/// reader would compute. Shared with the turn loop's answer-candidate capture (W6).
#[must_use]
pub(crate) fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

/// The prefix of `text` holding at most `units` UTF-16 code units, cut on a character
/// boundary (TS's `clipPrefix`, pair-safe by construction: a Rust `char` never splits a
/// surrogate pair the way a JS slice would). Shared with the turn loop's answer-candidate
/// capture (W6).
#[must_use]
pub(crate) fn clip_units(text: &str, units: usize) -> String {
    let mut taken = 0usize;

    for (offset, character) in text.char_indices() {
        if taken + character.len_utf16() > units {
            return text[..offset].to_owned();
        }

        taken += character.len_utf16();
    }

    text.to_owned()
}

/// The byte range `[start, end)` in UTF-16 units, as a `&str` slice. Both bounds land on
/// character boundaries at every call site (the page arithmetic starts at a clipped offset
/// and ends at `start + limit`), so the walk is total without a repair pass.
#[must_use]
fn slice_units(text: &str, start: usize, end: usize) -> &str {
    let byte_at = |units: usize| -> usize {
        let mut taken = 0usize;

        for (offset, character) in text.char_indices() {
            if taken + character.len_utf16() > units {
                return offset;
            }

            taken += character.len_utf16();
        }

        text.len()
    };

    let start_byte = byte_at(start.min(utf16_len(text)));
    let end_byte = byte_at(end.min(utf16_len(text)));

    &text[start_byte..end_byte.max(start_byte)]
}

/// `previewFieldsOf` (`harness.ts:5826-5842`): the counting asymmetry kept exactly —
/// `contentLength` counts the UNTRIMMED stored text, `preview` shows the TRIMMED form clipped
/// pair-safely at the preview bound with a trailing ellipsis, and `truncated` is the machine
/// flag for that clip. `''` yields the zero shape.
#[must_use]
fn preview_fields_of(text: &str) -> (usize, String, bool) {
    let trimmed = text.trim();
    let truncated = utf16_len(trimmed) > AGENT_MANAGE_PREVIEW_CHARS;

    (
        utf16_len(text),
        if truncated {
            format!("{}…", clip_units(trimmed, AGENT_MANAGE_PREVIEW_CHARS))
        } else {
            trimmed.to_owned()
        },
        truncated,
    )
}

/// `invocationPreviewOf` (`harness.ts:5845-5902`): one listing row. A NON-completed row keeps
/// its partial's preview (D1) plus the absence-conditional cause trio (D2: `error`,
/// `stopReason`, `durationMs`); the `startedAt`/`ageMs` pair is RUNNING-ONLY (a terminal row's
/// span is `durationMs`). A completed row carries the answer preview plus `answerMessageIndex`
/// when the row states one.
#[must_use]
fn invocation_preview_of(record: &AgentInvocationRecord, now: u64) -> Value {
    let (content_length, preview, truncated) =
        if record.status != crate::ports::AgentRunStatus::Completed {
            preview_fields_of(record.partial_content.as_deref().unwrap_or_default())
        } else {
            preview_fields_of(&record.content)
        };

    let kind = serde_json::to_value(record.kind).unwrap_or(Value::Null);
    let status = serde_json::to_value(record.status).unwrap_or(Value::Null);

    let mut row = serde_json::Map::new();
    row.insert("invocationId".into(), json!(record.invocation_id));
    row.insert("kind".into(), kind);
    row.insert("status".into(), status);
    row.insert("contentLength".into(), json!(content_length));
    row.insert("preview".into(), json!(preview));
    row.insert("truncated".into(), json!(truncated));

    if record.status == crate::ports::AgentRunStatus::Running {
        row.insert("startedAt".into(), json!(record.started_at));
        row.insert("ageMs".into(), json!(now.saturating_sub(record.started_at)));
    }

    if record.status != crate::ports::AgentRunStatus::Running
        && record.status != crate::ports::AgentRunStatus::Completed
    {
        if let Some(error) = &record.error {
            row.insert("error".into(), json!(error));
        }

        if let Some(stop_reason) = &record.stop_reason {
            row.insert("stopReason".into(), json!(stop_reason));
        }

        if let Some(duration_ms) = record.duration_ms {
            row.insert("durationMs".into(), json!(duration_ms));
        }
    }

    if record.status == crate::ports::AgentRunStatus::Completed
        && record.answer_message_index.is_some()
    {
        row.insert(
            "answerMessageIndex".into(),
            json!(record.answer_message_index),
        );
    }

    Value::Object(row)
}

/// One agent's rows, newest first (`recordsForAgent`, `harness.ts:5921-5925`). W8b's soft delete
/// gave this the retire filter the reference carries: a row whose OWNING conversation is
/// `inactive` is out of the per-agent DISCOVERY surfaces (`recordIsInactiveOwned`,
/// `threads::record_is_inactive_owned`) while the row itself survives — readable by id through
/// `agentResult`, still in the ring, and counted in `totalResults`. A row whose owning
/// conversation is GONE from the live map entirely stays visible, which keeps every
/// pre-existing listing byte-identical.
#[must_use]
fn records_for_agent<'a>(state: &'a SessionState, name: &str) -> Vec<&'a AgentInvocationRecord> {
    let mut rows: Vec<&AgentInvocationRecord> = state
        .agent_results
        .iter()
        .filter(|record| {
            record.agent == name && !crate::store::threads::record_is_inactive_owned(state, record)
        })
        .collect();

    rows.sort_by_key(|record| std::cmp::Reverse(record.sequence));
    rows
}

/// `agentManageView` (`harness.ts:6084-6140`): every configured agent appears (even with no
/// results), each with its rank/model/`invocationCount` and ≤5 newest previews; the global
/// counters are ring-wide and the arithmetic is exact (`hiddenResults` covers every cause of
/// an unlisted row — cap overflow, rows retired with a dropped transcript, and W8b's rows
/// hidden behind a released conversation: `records_for_agent` retires the last from the
/// listings, and `totalResults` still counts them).
#[must_use]
pub fn agent_manage_view(state: &SessionState, now: u64) -> Value {
    let mut listed = 0usize;
    let mut truncated = false;
    let definition = state.definition();

    let agents: Vec<Value> = state
        .roster()
        .into_iter()
        .map(|name| {
            let recent = records_for_agent(state, &name);
            let visible = recent.len().min(AGENT_MANAGE_LIST_PER_AGENT);
            listed += visible;

            // Per-agent overflow only (the F1-1 correction): `invocationCount` is the retained
            // ring count, so a count above the preview cap IS the flag's condition.
            if visible < recent.len() {
                truncated = true;
            }

            let rank =
                read::session_agent_rank(&name, state.session_agents.get(&name), &definition);

            json!({
                "name": name,
                "rank": rank.as_str(),
                "model": state.agent_model(&name),
                "invocationCount": recent.len(),
                "results": recent
                    .iter()
                    .take(AGENT_MANAGE_LIST_PER_AGENT)
                    .map(|record| invocation_preview_of(record, now))
                    .collect::<Vec<Value>>(),
            })
        })
        .collect();

    json!({
        "agents": agents,
        "totalResults": state.agent_results.len(),
        "activeResults": state
            .agent_results
            .iter()
            .filter(|record| record.status == crate::ports::AgentRunStatus::Running)
            .count(),
        "hiddenResults": state.agent_results.len().saturating_sub(listed),
        "truncated": truncated,
    })
}

/// `resultPageOf` (`harness.ts:6030-6060`): the shared page arithmetic. TS's surrogate repairs
/// are DELIBERATELY ABSENT — a JS slice cuts UTF-16 units and can land mid-pair, a Rust slice
/// cuts characters and never does, so `start`/`end` are already pair-safe here. `pub(crate)`
/// since W7: the `delegate` door pages its envelope through the same arithmetic (`delegateFor`
/// and `agentResult` share ONE page helper in TS, `harness.ts:6030`).
#[must_use]
pub(crate) fn result_page_of(
    source: &str,
    requested_offset: u64,
    limit: u64,
) -> (String, usize, bool, Option<u64>) {
    let total = utf16_len(source) as u64;
    let start = requested_offset.min(total) as usize;
    let end = (start as u64 + limit).min(total) as usize;
    let has_more = (end as u64) < total;

    (
        slice_units(source, start, end).to_owned(),
        start,
        has_more,
        has_more.then_some(end as u64),
    )
}

/// `agentResultClampNote` (`harness.ts:6148-6149`), verbatim — the shared vocabulary both
/// paging branches (and webfetch) use, noun swapped from the fetch mirror.
#[must_use]
fn agent_result_clamp_note(requested: u64, total: usize, clamped_offset: usize) -> String {
    format!(
        "Requested offset {requested} is past the end of this {total}-character result; \
         showing what remains from {clamped_offset}. The result is fully read once \
         \"content\" is empty."
    )
}

/// `answerCandidateViewsOf` (`harness.ts:6173-6183`): the listing a completed envelope shows —
/// address, size, glance preview and the flag that says the CAP or the clip cut it.
#[must_use]
fn answer_candidate_views_of(record: &AgentInvocationRecord) -> Vec<Value> {
    record
        .answer_candidates
        .iter()
        .map(|candidate| {
            let (content_length, preview, truncated) = preview_fields_of(&candidate.content);

            json!({
                "messageIndex": candidate.message_index,
                "contentLength": content_length,
                "preview": preview,
                "truncated": candidate.truncated || truncated,
            })
        })
        .collect()
}

/// `answerCandidateRefusalFor` (`harness.ts:6189-6207`): ONE sentence, four causes, because
/// the remedies differ (drop the parameter / name the legal range / the row's status says why).
#[must_use]
fn answer_candidate_refusal_for(
    record: Option<&AgentInvocationRecord>,
    requested: u64,
    candidates: usize,
) -> String {
    let Some(record) = record else {
        return format!(
            "No invocation of this agent has an answer candidate {requested}: \"message\" selects \
             a turn of a completed result, and this agent has no finished result at all."
        );
    };

    if record.status != crate::ports::AgentRunStatus::Completed {
        let status = serde_json::to_value(record.status)
            .unwrap_or(Value::Null)
            .as_str()
            .unwrap_or_default()
            .to_owned();

        return format!(
            "Invocation \"{}\" has no answer candidate {requested}: a \"{status}\" run never \
             recorded one, because it produced no answer. Its partial text is in \
             \"partialContent\".",
            record.invocation_id
        );
    }

    if candidates == 0 {
        return format!(
            "Invocation \"{}\" has no answer candidate {requested}: its only substantive turn is \
             the answer itself, so omit \"message\" to read that.",
            record.invocation_id
        );
    }

    format!(
        "Invocation \"{}\" has no answer candidate {requested}: \"message\" is a 0-based position \
         in the {candidates} listed under \"answerCandidates\" (0-{}).",
        record.invocation_id,
        candidates - 1
    )
}

/// `agentResultRefusalFor` (`harness.ts:6225-6249`): the foreign/unknown refusal, naming the
/// DISTINCT true owners (sorted, minus the asking agent) so the caller learns WHICH of the two
/// opposite failures this is.
#[must_use]
fn agent_result_refusal_for(state: &SessionState, requested_id: &str, name: &str) -> String {
    let mut owners: Vec<&str> = state
        .agent_results
        .iter()
        .filter(|record| record.invocation_id == requested_id && record.agent != name)
        .map(|record| record.agent.as_str())
        .collect();

    owners.sort_unstable();
    owners.dedup();

    if owners.is_empty() {
        return format!(
            "No result \"{requested_id}\" is available for agent \"{name}\": no such invocation \
             in this harness."
        );
    }

    if owners.len() == 1 {
        return format!(
            "No result \"{requested_id}\" is available for agent \"{name}\"; it belongs to agent \
             \"{}\".",
            owners[0]
        );
    }

    let listed = owners
        .iter()
        .map(|owner| format!("\"{owner}\""))
        .collect::<Vec<String>>()
        .join(", ");

    format!(
        "No result \"{requested_id}\" is available for agent \"{name}\"; it belongs to agents {listed}."
    )
}

/// `agentResultFor` (`harness.ts:6254-6600`): the full selector. Reads the RECORDED answer
/// only — never transcript or tool bodies — and states every TS envelope verbatim.
///
/// # Errors
///
/// The refusal text (`HarnessError`'s seat): an unregistered agent, a foreign/unknown
/// invocation id, or a `message` selector this row cannot serve.
pub fn agent_result_for(
    state: &SessionState,
    parameters: &Value,
    now: u64,
) -> Result<Value, String> {
    let name = parameters
        .get("agent")
        .and_then(Value::as_str)
        .unwrap_or_default();

    let roster = state.roster();

    if !roster.iter().any(|member| member == name) {
        return Err(format!(
            "Agent \"{name}\" is not registered. Configured agents: {}.",
            roster.join(", ")
        ));
    }

    let requested_id = parameters
        .get("invocationId")
        .and_then(Value::as_str)
        .map(str::to_owned);

    let record: Option<AgentInvocationRecord>;

    if let Some(requested_id) = requested_id {
        // W19's generation preference collapses here: this port's ids are per-run uuids and a
        // restore re-seeds terminal rows only, so an id names at most one live row per agent —
        // the last row of that id wins (the "row that owns the id now"), and the agent-scoped
        // fallback keeps an older-generation row reachable exactly as TS's does.
        let candidate = state
            .agent_results
            .iter()
            .rev()
            .find(|candidate| candidate.invocation_id == requested_id)
            .cloned();

        let candidate = match candidate {
            Some(candidate) if candidate.agent == name => Some(candidate),
            Some(_) => state
                .agent_results
                .iter()
                .rev()
                .find(|candidate| {
                    candidate.invocation_id == requested_id && candidate.agent == name
                })
                .cloned(),
            None => None,
        };

        // The scoped rule: an id belonging to another agent is refused NAMING the true owners,
        // so a caller cannot probe a sibling's result through the wrong name.
        if candidate
            .as_ref()
            .is_none_or(|candidate| candidate.agent != name)
        {
            return Err(agent_result_refusal_for(state, &requested_id, name));
        }

        record = candidate;
    } else {
        // The default selector: newest TERMINAL record — completed first, else failed/cancelled,
        // both by COMPLETION order (D5), never by start order; a still-running invocation never
        // hides the last finished answer.
        let recent = records_for_agent(state, name);
        let mut completed: Vec<&&AgentInvocationRecord> = recent
            .iter()
            .filter(|entry| entry.status == crate::ports::AgentRunStatus::Completed)
            .collect();
        completed.sort_by_key(|entry| std::cmp::Reverse(entry.completed_order.unwrap_or(0)));

        let mut terminal: Vec<&&AgentInvocationRecord> = recent
            .iter()
            .filter(|entry| entry.status != crate::ports::AgentRunStatus::Running)
            .collect();
        terminal.sort_by_key(|entry| std::cmp::Reverse(entry.completed_order.unwrap_or(0)));

        record = completed
            .first()
            .or_else(|| terminal.first())
            .map(|entry| AgentInvocationRecord::clone(*entry));
    }

    // THE `message` SELECTOR: a 0-based ORDINAL into the row's listed `answerCandidates`.
    let requested_message = parameters.get("message").and_then(Value::as_u64);
    let candidate_list = record
        .as_ref()
        .map(|record| record.answer_candidates.len())
        .unwrap_or(0);
    let mut selected: Option<crate::ports::AgentAnswerCandidate> = None;

    if let Some(requested_message) = requested_message {
        let in_range = record
            .as_ref()
            .is_some_and(|record| record.status == crate::ports::AgentRunStatus::Completed)
            && (requested_message as usize) < candidate_list;

        if !in_range {
            return Err(answer_candidate_refusal_for(
                record.as_ref(),
                requested_message,
                candidate_list,
            ));
        }

        selected = record
            .as_ref()
            .and_then(|record| record.answer_candidates.get(requested_message as usize))
            .cloned();
    }

    let limit = parameters
        .get("limit")
        .and_then(Value::as_u64)
        .map(|limit| limit.min(AGENT_RESULT_PAGE_MAX_CHARS))
        .unwrap_or(AGENT_RESULT_PAGE_CHARS);

    // No RESULT to report: never ran, or every invocation still in flight. An honest empty
    // state, not an error; an explicit `invocationId` still reaches the running record below.
    let Some(record) = record else {
        return Ok(json!({
            "agent": name,
            "status": "empty",
            "content": "",
            "contentLength": 0,
            "offset": 0,
            "limit": limit,
            "hasMore": false,
        }));
    };

    let kind = serde_json::to_value(record.kind).unwrap_or(Value::Null);
    let status = serde_json::to_value(record.status).unwrap_or(Value::Null);

    let mut base = serde_json::Map::new();
    base.insert("agent".into(), json!(name));
    base.insert("invocationId".into(), json!(record.invocation_id));
    base.insert("kind".into(), kind);
    base.insert("status".into(), status);

    // A run in flight has NO answer yet, and it reports how long it has been in flight (the
    // DEFECT M1 pair — the only additive keys this branch has ever gained).
    if record.status == crate::ports::AgentRunStatus::Running {
        let mut envelope = base;
        envelope.insert("content".into(), json!(""));
        envelope.insert("contentLength".into(), json!(0));
        envelope.insert("offset".into(), json!(0));
        envelope.insert("limit".into(), json!(limit));
        envelope.insert("hasMore".into(), json!(false));
        envelope.insert("startedAt".into(), json!(record.started_at));
        envelope.insert("ageMs".into(), json!(now.saturating_sub(record.started_at)));

        return Ok(Value::Object(envelope));
    }

    // CANCELLED / FAILED: the error plus the paged partial and the forensic trio.
    if record.status != crate::ports::AgentRunStatus::Completed {
        let partial = record.partial_content.clone().unwrap_or_default();
        let partial_total = utf16_len(&partial);
        let requested_offset = parameters
            .get("offset")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        // B1's rule: STRICT overshoot against the stored length; an offset exactly at
        // `contentLength` is the empty tail it looks like and carries no flag.
        let offset_clamped = requested_offset > partial_total as u64;
        let (content, offset, has_more, next_offset) =
            result_page_of(&partial, requested_offset, limit);

        let mut envelope = base;
        envelope.insert("content".into(), json!(content));
        envelope.insert("contentLength".into(), json!(partial_total));
        envelope.insert("offset".into(), json!(offset));
        envelope.insert("limit".into(), json!(limit));
        envelope.insert("hasMore".into(), json!(has_more));

        if let Some(next_offset) = next_offset {
            envelope.insert("nextOffset".into(), json!(next_offset));
        }

        if offset_clamped {
            envelope.insert("offsetClamped".into(), json!(true));
            envelope.insert(
                "note".into(),
                json!(agent_result_clamp_note(
                    requested_offset,
                    partial_total,
                    offset
                )),
            );
        }

        envelope.insert(
            "error".into(),
            json!(
                record
                    .error
                    .clone()
                    .unwrap_or_else(|| "The invocation did not complete.".to_owned())
            ),
        );

        if let Some(partial_content) = &record.partial_content {
            envelope.insert("partialContent".into(), json!(partial_content));
        }

        if let Some(cancelled_at_message) = record.cancelled_at_message {
            envelope.insert("cancelledAtMessage".into(), json!(cancelled_at_message));
        }

        if let Some(tool_activity) = &record.tool_activity {
            envelope.insert(
                "toolActivity".into(),
                serde_json::to_value(tool_activity).unwrap_or(Value::Null),
            );
        }

        if let Some(duration_ms) = record.duration_ms {
            envelope.insert("durationMs".into(), json!(duration_ms));
        }

        if let Some(stop_reason) = &record.stop_reason {
            envelope.insert("stopReason".into(), json!(stop_reason));
        }

        return Ok(Value::Object(envelope));
    }

    // COMPLETED: the terminal answer, or the candidate `message` named — one paging path for
    // both texts, so neither can drift into a second paging contract.
    let source = selected
        .as_ref()
        .map(|candidate| candidate.content.clone())
        .unwrap_or_else(|| record.content.clone());
    let total = utf16_len(&source);
    let requested_offset = parameters
        .get("offset")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let offset_clamped = requested_offset > total as u64;
    let (content, offset, has_more, next_offset) = result_page_of(&source, requested_offset, limit);

    let mut envelope = base;

    if let Some(answer_message_index) = record.answer_message_index {
        envelope.insert("answerMessageIndex".into(), json!(answer_message_index));
    }

    if !record.answer_candidates.is_empty() {
        envelope.insert(
            "answerCandidates".into(),
            json!(answer_candidate_views_of(&record)),
        );
    }

    if let Some(candidate) = &selected {
        envelope.insert("message".into(), json!(requested_message));
        envelope.insert("messageIndex".into(), json!(candidate.message_index));
    }

    envelope.insert("content".into(), json!(content));
    envelope.insert("contentLength".into(), json!(total));
    envelope.insert("offset".into(), json!(offset));
    envelope.insert("limit".into(), json!(limit));
    envelope.insert("hasMore".into(), json!(has_more));

    if let Some(next_offset) = next_offset {
        envelope.insert("nextOffset".into(), json!(next_offset));
    }

    if offset_clamped {
        envelope.insert("offsetClamped".into(), json!(true));
        envelope.insert(
            "note".into(),
            json!(agent_result_clamp_note(requested_offset, total, offset)),
        );
    }

    Ok(Value::Object(envelope))
}

/// THE STORE-BACKED LEDGER HANDLE (W6): one type, both halves of the seam — the store's
/// implementation of [`crate::ports::AgentRuns`] (the two doors' reads) and
/// [`crate::ports::AgentLedger`] (the turn loop's writes), over the session it names. The
/// `SessionDiscovery` posture exactly: a cheap store clone + the session id, one guard per
/// call, and the body runs after that lock is released (`store/tools.rs` "THE LOCK").
#[derive(Clone)]
pub struct SessionAgentRuns {
    store: crate::store::Store,
    session_id: String,
}

impl SessionAgentRuns {
    /// The handle for one session (built under the caller's guard, so no lock is taken here).
    #[must_use]
    pub fn new(store: &crate::store::Store, session_id: &str) -> Self {
        Self {
            store: store.clone(),
            session_id: session_id.to_owned(),
        }
    }
}

impl crate::ports::AgentRuns for SessionAgentRuns {
    fn manage(&self) -> Result<Value, String> {
        let inner = self.store.lock();
        let state = inner
            .session(&self.session_id)
            .ok_or_else(|| agent_runs_missing(&self.session_id))?;

        Ok(agent_manage_view(state, store::now_ms()))
    }

    fn result(&self, parameters: &Value) -> Result<Value, String> {
        let inner = self.store.lock();
        let state = inner
            .session(&self.session_id)
            .ok_or_else(|| agent_runs_missing(&self.session_id))?;

        agent_result_for(state, parameters, store::now_ms())
    }

    /// W8: the `threadList` roster — `store::threads::model_thread_roster` over the session under
    /// one lock step, the same freshness rule the ledger reads keep.
    fn thread_roster(&self, caller: &str) -> Result<Value, String> {
        let inner = self.store.lock();
        let state = inner
            .session(&self.session_id)
            .ok_or_else(|| agent_runs_missing(&self.session_id))?;

        Ok(crate::store::threads::model_thread_roster(state, caller))
    }

    /// W8: one `threadRead` read — the address resolves through `store::threads::resolve_read_target`
    /// (roster, then branch ledger, under the inactive-lineage gate), and the pure reader
    /// (`crate::tools::thread_read::read_transcript`) pages the detached transcript under the
    /// default matching budget.
    fn thread_read(
        &self,
        address: &str,
        caller: &str,
        parameters: &Value,
    ) -> Result<Value, String> {
        let inner = self.store.lock();
        let state = inner
            .session(&self.session_id)
            .ok_or_else(|| agent_runs_missing(&self.session_id))?;
        let target = crate::store::threads::resolve_read_target(state, address, caller)?;

        crate::tools::thread_read::read_transcript(
            &target.identity,
            &target.messages,
            parameters,
            &crate::tools::thread_regex::RegressEngine,
            crate::tools::thread_regex::DEFAULT_MATCH_BUDGET_MS,
        )
    }

    /// W8b: one `threadSend` delivery — the whole ordered chain lives on the store
    /// (`store::threads::thread_send`), reached through the store's own lock, so this handle is
    /// the door's pass-through exactly like the roster and read seams above.
    fn thread_send(
        &self,
        caller: &str,
        sender_agent: &str,
        branch: Option<&crate::ports::BranchClaim>,
        target: &str,
        message: &str,
    ) -> Result<Value, String> {
        self.store.thread_send(
            &self.session_id,
            caller,
            sender_agent,
            branch,
            target,
            message,
        )
    }

    fn thread_send_with_options(
        &self,
        caller: &str,
        sender_agent: &str,
        branch: Option<&crate::ports::BranchClaim>,
        target: &str,
        message: &str,
        run_options: Option<&crate::contract::RunOptions>,
    ) -> Result<Value, String> {
        self.store
            .thread_send_with_options(crate::store::threads::ThreadSendRequest {
                session_id: &self.session_id,
                caller,
                sender_agent,
                branch_claim: branch,
                target,
                message,
                run_options,
            })
    }

    /// W8b: one `threadDelete` release — same pass-through posture
    /// (`store::threads::thread_delete`).
    fn thread_delete(
        &self,
        caller: &str,
        target: &str,
        branch: Option<&crate::ports::BranchClaim>,
    ) -> Result<Value, String> {
        self.store
            .thread_delete(&self.session_id, caller, target, branch)
    }

    /// W9a: one record-engine call — the pass-through posture `store::records::Store::records_call`
    /// keeps (one lock step; persistence inside the guard; the undo point taken first).
    fn records(
        &self,
        tool: &str,
        parameters: &Value,
        by: Option<&str>,
        thread_id: Option<&str>,
    ) -> Result<Value, String> {
        self.store
            .records_call(&self.session_id, tool, parameters, by, thread_id)
    }

    /// W10: one knowledge call — the DEPLOYMENT-scoped base (`Store::knowledge_call`), which takes
    /// no session id at all: the base is deployment state, so the handle is a pass-through and the
    /// session it was built for is irrelevant (the mount's whole point).
    fn knowledge(&self, parameters: &Value) -> Result<Value, String> {
        self.store.knowledge_call(parameters)
    }

    fn knowledge_with_options(
        &self,
        parameters: &Value,
        knowledge_owner: Option<&str>,
    ) -> Result<Value, String> {
        self.store
            .knowledge_call_with_owner(parameters, knowledge_owner)
    }

    /// Issue 0019's child probe: the ring row a `(parent scope, parent call)` pair stamps,
    /// running rows included. One guard step, the same freshness rule the ledger reads keep.
    fn owed_child(
        &self,
        parent_scope: &str,
        parent_call_id: &str,
    ) -> Option<(String, Option<String>)> {
        let inner = self.store.lock();
        let state = inner.session(&self.session_id)?;

        state
            .agent_results
            .iter()
            .find(|record| {
                record.parent_scope.as_deref() == Some(parent_scope)
                    && record.parent_call_id.as_deref() == Some(parent_call_id)
            })
            .map(|record| (record.invocation_id.clone(), record.thread_id.clone()))
    }

    /// Issue 0019's payment-time account: value first (the row carrying `invocation_id`), the
    /// pair as fallback; `None` for a gone row, a still-running child, or a cancelled child
    /// with no text; else the delegate envelope rebuilt from the settled row (the same
    /// `DelegationOutcome` shape `read_outcome` builds, through the door's own envelope
    /// builder at the default page width).
    fn owed_account(
        &self,
        invocation_id: &str,
        parent_scope: &str,
        parent_call_id: &str,
    ) -> Option<String> {
        let inner = self.store.lock();
        let state = inner.session(&self.session_id)?;

        let record = state
            .agent_results
            .iter()
            .find(|record| record.invocation_id == invocation_id)
            .or_else(|| {
                state.agent_results.iter().find(|record| {
                    record.parent_scope.as_deref() == Some(parent_scope)
                        && record.parent_call_id.as_deref() == Some(parent_call_id)
                })
            })?;

        if record.status == crate::ports::AgentRunStatus::Running {
            return None;
        }

        let answer = if !record.content.is_empty() {
            record.content.clone()
        } else {
            record.partial_content.clone().unwrap_or_default()
        };

        // A cancelled child that produced no text owes nothing: its "account" would be the
        // sentence "the caller cancelled it", which the caller caused (`harness.ts:13043-13052`).
        if record.status == crate::ports::AgentRunStatus::Cancelled && answer.is_empty() {
            return None;
        }

        let outcome = crate::ports::DelegationOutcome {
            record_found: true,
            invocation_id: record.invocation_id.clone(),
            thread_id: record.thread_id.clone().unwrap_or_default(),
            status: record.status,
            content: record.content.clone(),
            error: record.error.clone(),
            partial_content: record.partial_content.clone(),
            cancelled_at_message: record.cancelled_at_message,
            tool_activity: record.tool_activity.clone(),
            duration_ms: record.duration_ms.unwrap_or(0),
            timed_out: false,
        };

        Some(crate::tools::delegate::owed_account_envelope(
            &outcome,
            &record.agent,
            &answer,
        ))
    }
}

impl crate::ports::AgentLedger for SessionAgentRuns {
    fn register(&self, start: &crate::ports::AgentRunStart) {
        let mut inner = self.store.lock();

        if let Some(state) = inner.session_mut(&self.session_id) {
            state.register_invocation(start);
        }
    }

    fn finish(&self, invocation_id: &str, outcome: crate::ports::AgentRunOutcome) {
        let mut inner = self.store.lock();

        if let Some(state) = inner.session_mut(&self.session_id) {
            state.finish_invocation(invocation_id, outcome);
        }
    }

    /// W8 vocabulary, run-start half: the record's `epoch` run-key discriminator bumps for this
    /// run and its `stopReason` clears. The bump is a per-thread monotonic counter stringified —
    /// this crate has no process-epoch constant, and the counter is what lets the record tell two
    /// consecutive runs of the same thread apart (the field's doc in `persistence.rs` states the
    /// divergence from TS's process token). A threadless run (`""`) and an unknown conversation
    /// are honest no-ops.
    fn note_run_start(&self, thread_id: &str) {
        if thread_id.is_empty() {
            return;
        }

        let mut inner = self.store.lock();
        let Some(state) = inner.session_mut(&self.session_id) else {
            return;
        };
        let Some(record) = state.thread_mut(thread_id) else {
            return;
        };

        let next = record
            .epoch
            .as_deref()
            .and_then(|epoch| epoch.parse::<u64>().ok())
            .map_or(1, |epoch| epoch.saturating_add(1));

        record.epoch = Some(next.to_string());
        record.stop_reason = None;
    }

    /// W8 vocabulary, terminalization half: write the run's cause onto the record. `reason` is the
    /// turn loop's classification when the exit names one; `None` is a CANCELLED exit, classified
    /// from the record's status exactly like `classifyRunStopReason`'s status legs
    /// (`harness.ts:9440-9460`: `stopped` -> `user-stopped`, `paused` -> `plugin-parked`,
    /// otherwise `caller-released`). The write rides the store's next commit like every other
    /// thread mutation the turn loop makes through this handle.
    fn note_stop(&self, thread_id: &str, reason: Option<&str>) {
        if thread_id.is_empty() {
            return;
        }

        let mut inner = self.store.lock();
        let Some(state) = inner.session_mut(&self.session_id) else {
            return;
        };
        let Some(record) = state.thread_mut(thread_id) else {
            return;
        };

        let reason = reason
            .map(str::to_owned)
            .unwrap_or_else(|| match record.status.as_str() {
                "stopped" => "user-stopped".to_owned(),
                "paused" => "plugin-parked".to_owned(),
                _ => "caller-released".to_owned(),
            });

        record.stop_reason = Some(reason);
    }
}

/// The session-vanished sentence the two doors report (the `SessionDiscovery` twin, named for
/// this seam so a log line says which door lost its session).
fn agent_runs_missing(session_id: &str) -> String {
    format!("Session \"{session_id}\" is no longer available, so its agent ledger cannot be read.")
}
