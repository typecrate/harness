//! The session toolbox: rows, detail, sources, registration and execution.
//!
//! Ported from `underload/harness/src/server/api-reads.ts:785-925` (`sessionToolRowsOf`,
//! `sessionToolDetailOf`, `sessionToolSourceOf`, `toolPolicySourceOf`), `server/api.ts:820-1035`
//! (the toolbox routes) and `src/harness.ts`'s `ActiveToolRegistry` (the created-tool ledger).
//!
//! WHY DECLARATIONS RATHER THAN EXECUTION
//! --------------------------------------
//! A tool BODY is a TS module (`toolCreate` compiles source text). This Rust build ships the
//! catalogue through [`crate::ports::ToolRuntime`], so a tool CREATED in a session is recorded as a
//! declaration the model can be shown, and executing it answers with a stated refusal. The ledger, the
//! budget, the enablement rules and every HTTP-visible field are the real port; only the compile step
//! is absent. See knowledge.md "Decisions".

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::contract::{
    CreateSessionToolRequest, DeleteSessionToolResult, MAX_CREATED_TOOLS, ResourceBudget,
    SessionToolDetail, SessionToolOrigin, SessionToolRegistrationResult, SessionToolSourceResponse,
    SessionToolSummary, ToolDecl, ToolSourceDependency, ToolSummary, ToolVisibility,
};
use crate::error::{ApiError, HarnessResult};
use crate::ports::{ToolCallOrigin, ToolDiscovery, ToolExecCtx, ToolPolicy};
use crate::store::read;
use crate::store::{SessionState, Store, now_ms, status_of_turn};
use crate::tools::discovery::{self, DiscoveryRequest, DiscoveryTool};

/// The `sourceRevision` stamp format: a monotonic per-session counter, so a client can tell a newer
/// revision from an older one without comparing text (`harness.ts ActiveToolRegistry`).
#[must_use]
pub fn revision_stamp(count: u64, name: &str) -> String {
    // The counter is the ordered half; the 8-character tail only keeps two creates issued in the same
    // millisecond from colliding, which is what TS's random suffix is for.
    let tail: String = crate::ids::new_id().chars().take(8).collect();

    format!("rev-{count}-{tail}{name}")
}

/// One tool this session created itself (`ActiveToolRegistry`'s `CreatedToolInfo`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreatedTool {
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parameters: Option<Value>,
    /// The source text the operator or the model submitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// The compiled module text, when the submit carried one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub module_text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_path: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<ToolSourceDependency>,
    pub visibility: ToolVisibility,
    /// Whether the model is told about this tool right now.
    pub enabled: bool,
    pub source_revision: String,
    pub created_at: u64,
    /// The run that created it (`toolCreate`'s audit trail), when a model did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by_turn: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// The refusal a created tool answers with, stated rather than implied.
pub const CREATED_TOOL_NOT_COMPILED: &str = "This tool has no Rust implementation in this build.";

/// The LIVE session registry handle a run carries ([`crate::ports::ToolLedger`]).
///
/// WHY A CLONE OF THE STORE RATHER THAN A SNAPSHOT: a turn spans many model requests and tool
/// calls, and a `toolRequest` (or an operator create/switch over REST) that lands between two calls
/// must be visible to the second one. Every method therefore takes the store lock and reads the
/// session it names at call time; the handle itself holds no state beyond that name. A vanished
/// session answers the honest empty/default read rather than a panic - a run whose session was
/// deleted mid-flight is already on its way to the store's cancellation path.
///
/// THE LOCK IS NEVER HELD ACROSS AN `await`: every method is synchronous and releases its guard
/// before returning, and the tool body runs after the CALLER's guard is gone (`tool_ctx` below),
/// so this handle cannot nest the store lock.
pub struct LiveToolLedger {
    store: Store,
    session_id: String,
}

impl LiveToolLedger {
    /// One read against the named session, or `None` when it no longer exists.
    fn with_state<T>(&self, read: impl FnOnce(&SessionState) -> T) -> Option<T> {
        let inner = self.store.lock();
        let state = inner.session(&self.session_id)?;

        Some(read(state))
    }
}

impl crate::ports::ToolLedger for LiveToolLedger {
    fn created_tools(&self) -> Vec<crate::ports::LedgerTool> {
        self.with_state(ledger_rows).unwrap_or_default()
    }

    fn policy(&self) -> crate::ports::ToolPolicy {
        self.with_state(|state| self.store.tool_policy(state))
            .unwrap_or_default()
    }

    fn snapshot(&self) -> crate::ports::ToolSessionSnapshot {
        // ONE guard for both halves: `toolList`/`toolManage` answer `enabled` from the policy and
        // rows from the ledger, and two reads could straddle a switch or a create.
        let inner = self.store.lock();
        let Some(state) = inner.session(&self.session_id) else {
            return crate::ports::ToolSessionSnapshot::default();
        };

        crate::ports::ToolSessionSnapshot {
            policy: self.store.tool_policy(state),
            created: ledger_rows(state),
        }
    }

    fn declarations(&self) -> Vec<crate::contract::ToolDecl> {
        self.with_state(|state| self.store.declarations_for(state))
            .unwrap_or_default()
    }
}

/// Copies this session's created tools in CREATION order (`created_tools_in_order`: the stamp,
/// then the name as a tiebreak, so two creates in the same millisecond are still deterministic).
fn ledger_rows(state: &SessionState) -> Vec<crate::ports::LedgerTool> {
    state
        .created_tools_in_order()
        .into_iter()
        .map(ledger_tool)
        .collect()
}

/// Projects one stored tool onto the ledger seam's narrower row.
fn ledger_tool(tool: &CreatedTool) -> crate::ports::LedgerTool {
    crate::ports::LedgerTool {
        name: tool.name.clone(),
        description: tool.description.clone(),
        tags: tool.tags.clone(),
        parameters: tool.parameters.clone(),
        source: tool.source.clone(),
        module_text: tool.module_text.clone(),
        source_path: tool.source_path.clone(),
        dependencies: tool.dependencies.clone(),
        visibility: tool.visibility,
        enabled: tool.enabled,
        source_revision: tool.source_revision.clone(),
    }
}

/// Every name this session may never UNREGISTER (`api-reads.ts:1283-1347`): a name whose LIVE
/// registration is `visibility: "core"`.
///
/// THIS IS NOT THE OLD CORE+REGISTERED UNION. The reference's `protected` is the kernel's own
/// `remove` rule (`harness.ts` `toolManage remove` tests `tools[name].visibility === 'core'`), and the
/// two sets genuinely differ: `syntax`, `files`, `shell` and their siblings are registered by the
/// frozen definition yet are perfectly removable, while `toolCancel` is pending-only and removable.
/// A created tool answers with the visibility it was REGISTERED with, not the catalogue's.
#[must_use]
pub fn protected_names(store: &Store, state: &SessionState) -> Vec<String> {
    let mut names: Vec<String> = state
        .created_tools
        .values()
        .filter(|tool| tool.visibility == ToolVisibility::Core)
        .map(|tool| tool.name.clone())
        .collect();

    for summary in store.runtime().catalogue_summaries() {
        if summary.visibility == ToolVisibility::Core
            && !names.iter().any(|name| name == &summary.name)
        {
            names.push(summary.name);
        }
    }

    names
}

/// Whether one name is protected in this session (`api-reads.ts:1347`).
///
/// Read from the SAME live registry the toolbox projects (`store.runtime().catalogue_summaries()`
/// plus the created ledger), never from a static table: a test double's catalogue is the registry
/// that session actually runs on.
#[must_use]
pub fn is_protected(store: &Store, state: &SessionState, name: &str) -> bool {
    if let Some(tool) = state.created_tools.get(name) {
        return tool.visibility == ToolVisibility::Core;
    }

    store
        .runtime()
        .catalogue_summaries()
        .into_iter()
        .find(|summary| summary.name == name)
        .is_some_and(|summary| summary.visibility == ToolVisibility::Core)
}

impl Store {
    /// The frozen definition of one session, as the registry's own descriptor type. The toolbox needs
    /// it for its declared/core sets, which is why it hangs off `Store` rather than the state.
    #[must_use]
    pub fn definition_of(&self, state: &SessionState) -> crate::registry::HarnessDescriptor {
        crate::store::definition_of(state)
    }

    /// The names one session can call (`api-reads.ts:1330-1337`'s call axis).
    #[must_use]
    pub fn tools_for(&self, state: &SessionState) -> Vec<String> {
        let core = self.core_declared_names(state);
        let searchable = self.searchable_registry_names(state);
        read::enabled_tool_names_of(state, &searchable, &core)
    }

    /// The frozen definition's core membership (`sessionToolRowsOf`'s `declared`).
    ///
    /// T21-C9: the persisted `HarnessDescriptorRecord.core_tools` is the authority, exactly as
    /// underload reads `record.definition.coreTools`. Recomputing it from `configured_core_names`
    /// made a provider/config change (a key removed, `fetch` switched off, a rank edit) flip the
    /// `declared` figure of a session created under the older deployment. A catalogue name the
    /// record states but this build no longer ships is dropped with the row it would describe; a
    /// legacy record with no `core_tools` keeps the old computed rule.
    ///
    /// F7: this deliberately stays TRUE when the user withholds a core name. Withholding is the
    /// separate `enabled: false` fact. Created core tools are live declarations for the model, but
    /// they are not part of the frozen definition's `coreTools`, so the reference's row flags them
    /// `declared: false`.
    #[must_use]
    pub fn definition_core_names(&self, state: &SessionState) -> Vec<String> {
        if let Some(frozen) = state.record.definition.core_tools.as_ref() {
            return frozen
                .iter()
                .filter(|name| crate::tools::catalogue::find(name).is_some())
                .cloned()
                .collect();
        }

        let definition = self.definition_of(state);
        let configured = self.runtime.configured_core_names(&definition.subagents());

        definition
            .core_tools()
            .into_iter()
            .filter(|name| configured.iter().any(|candidate| candidate == name))
            .collect()
    }

    /// The CORE names this session's agents have in context on every request: the frozen
    /// definition's `coreTools` UNION the deployment's live configured core rows, filtered by the
    /// same live-registration gate declarations use and by the conversation's switches, plus
    /// created core registrations.
    ///
    /// The union is necessary because the frozen definition is deliberately historical: thread
    /// tools became live Core declarations after sessions frozen them, and their names were absent
    /// from the older `definition.core_tools`. Recomputing the whole set from configuration would
    /// instead let a deployment change rewrite provenance, so `definition_core_names` stays the
    /// frozen `declared` answer and only this call-axis membership grows.
    ///
    /// This is the discovery answer's `alreadyAvailable` and the call axis's core half. It is not
    /// read through `runtime.is_declared` because that predicate also applies the operator's deny
    /// list: the reference's `visibleCoreTools` does NOT, which is what lets discovery report a
    /// denied CORE name under `forbidden` instead of silently dropping it.
    #[must_use]
    pub fn core_declared_names(&self, state: &SessionState) -> Vec<String> {
        let definition = self.definition_of(state);
        let configured = self.runtime.configured_core_names(&definition.subagents());
        let mut names: Vec<String> = self.definition_core_names(state);

        for name in configured {
            if !names.iter().any(|seen| seen == &name) {
                names.push(name);
            }
        }

        // Registration and the conversation's switch compose exactly as `is_declared_with` does:
        // an unregistered / conditional row cannot enter the live set, and withheld is the only
        // per-session gate removed here. The operator deny remains a declaration-layer fact, just
        // as it is for every frozen core name.
        names.retain(|name| {
            crate::tools::catalogue::find(name).is_some_and(|_| self.runtime.is_registered(name))
                && !state.disabled_tools.contains(name)
        });

        // A created tool registered at `visibility: "core"` is a core DECLARATION too, even though
        // the frozen definition never names it: the reference's `visibleCoreTools` reads the live
        // registry, which holds every created revision (`harness.ts:2982-3007`).
        for tool in state.created_tools_in_order() {
            if tool.visibility == ToolVisibility::Core
                && !state.disabled_tools.contains(&tool.name)
                && !names.iter().any(|name| name == &tool.name)
            {
                names.push(tool.name.clone());
            }
        }

        names
    }

    /// The names `enabled_tool_names_of` filters the capped set against: the live, searchable
    /// registrations (catalogue rows this build can execute, plus created searchable tools).
    #[must_use]
    pub fn searchable_registry_names(&self, state: &SessionState) -> Vec<String> {
        let mut names: Vec<String> = self
            .runtime
            .catalogue_summaries()
            .into_iter()
            .filter(|summary| {
                summary.visibility == ToolVisibility::Searchable
                    && crate::tools::missing_capability(&summary.name).is_none()
            })
            .map(|summary| summary.name)
            .collect();

        for tool in state.created_tools_in_order() {
            if tool.visibility == ToolVisibility::Searchable
                && !names.iter().any(|name| name == &tool.name)
            {
                names.push(tool.name.clone());
            }
        }

        names
    }

    /// The declarations a run is offered: enabled catalogue entries plus this session's created tools
    /// (`src/harness.ts buildAgent`).
    #[must_use]
    pub fn declarations_for(&self, state: &SessionState) -> Vec<ToolDecl> {
        let policy = self.tool_policy(state);
        let mut declarations = self.runtime.declarations(&policy);
        let discovered = &state.discovered_tools;

        for tool in state.created_tools_in_order() {
            // F5: the deployment switch applies to CREATED names exactly as it applies to catalogue
            // rows. A hand-edited `toolSettings.disabled` entry for a session-created tool must not
            // leave it in the declaration list while the launch gate refuses every call to it.
            let on = self.runtime.globally_enabled(&tool.name)
                && !state.disabled_tools.contains(&tool.name)
                && (tool.visibility == ToolVisibility::Core
                    || discovered.iter().any(|name| name == &tool.name));

            if !on {
                continue;
            }

            declarations.push(ToolDecl {
                name: tool.name.clone(),
                description: tool.description.clone(),
                parameters: tool.parameters.clone(),
            });
        }

        // THE LIVE DELEGATION DECLARATION (W7, `agentDelegateMetadata`, `delegate.tool.ts:287-343`):
        // the installed catalogue row names a FREE-FORM agent string; the model-facing projection
        // carries the caller's LEGAL TARGETS as the `agent` enum and the allowlist description
        // that names them. Re-minted PER REQUEST here (the pendingOnly-window precedent below: a
        // per-request read, no rebuild), from the policy's subagents list — the entry-relative
        // strictly-lower-ranked members (`registry/descriptor.rs::subagents`), which is the only
        // roster read a declaration site has. An empty list never reaches this projection (the
        // core gate hides the row), so the no-targets literal stays the catalogue row itself.
        if !policy.subagents.is_empty() {
            for decl in &mut declarations {
                if decl.name == crate::tools::delegate::DELEGATE_TOOL_NAME {
                    *decl = crate::tools::delegate::projected_declaration(decl, &policy.subagents);
                }
            }
        }

        // THE PENDING-ONLY WINDOW (W5b-ii, `offerDeclarations`, `harness.ts:8027-8043`):
        // `toolCancel` is declared ONLY while this actor has work in flight — a per-request
        // read of the board, no rebuild — and a WITHHELD name is not declared even a
        // pending-only control (the session switch outranks every grant below). The
        // reserved `async` switch rides the row's advertised copy (inert: the control
        // answers inline and never schedules), and the row is NEVER in the standing set:
        // `is_declared` stays false for it, so `declared_names` and the seed omit it.
        if !state
            .disabled_tools
            .contains(crate::tools::TOOL_CANCEL_NAME)
            && self.board_has_pending_for_session(state)
            && let Some((description, parameters)) = crate::tools::pending_cancel_declaration()
        {
            declarations.push(ToolDecl {
                name: crate::tools::TOOL_CANCEL_NAME.to_owned(),
                description,
                parameters,
            });
        }

        declarations
    }

    /// The window's board read (W5b-ii): does any of this session's ACTIVE runs have
    /// pending work on the store's board? The actor key is the run's scheduler identity
    /// (`thread:<id>` for a conversation, the turn id for a threadless run — the same
    /// spelling `turn.rs` registers under), and `declarations_for` is a per-request read
    /// with no run identity of its own, so every active run's board is consulted.
    fn board_has_pending_for_session(&self, state: &SessionState) -> bool {
        state.active.iter().any(|run| {
            let key = if run.thread_id.is_empty() {
                run.turn_id.clone()
            } else {
                format!("thread:{}", run.thread_id)
            };

            !self.scheduler.board.pending(Some(&key)).is_empty()
        })
    }

    /// The registration/enablement state a runtime call is made with (`ports::ToolPolicy`).
    ///
    /// `declared` is the CORE view (what a request always offers), `enabled` is the whole effective
    /// call axis (core + capped), and `created` names the session's own revisions. All three are
    /// filtered by the conversation's switch here, which is what makes a withheld name disappear from
    /// the declarations on the very next request with no rebuild.
    #[must_use]
    pub fn tool_policy(&self, state: &SessionState) -> ToolPolicy {
        let definition = self.definition_of(state);
        ToolPolicy {
            enabled: self.tools_for(state),
            declared: self.core_declared_names(state),
            // The EFFECTIVE created names: a created revision is on when it is core (slotless) or
            // holds a slot, exactly like every other registration. `declarations_for` appends them
            // separately; this list keeps every policy view (the unknown-name sentence included)
            // from naming a tool the switch or the cap turned off.
            created: state
                .created_tools_in_order()
                .into_iter()
                .filter(|tool| {
                    !state.disabled_tools.contains(&tool.name)
                        && (tool.visibility == ToolVisibility::Core
                            || state.discovered_tools.iter().any(|name| name == &tool.name))
                })
                .map(|tool| tool.name.clone())
                .collect(),
            // The DELEGATION TARGETS of this session's definition: the entry agent's strictly-lower-
            // ranked members, derived from `ranks` (`registry/descriptor.rs::subagents`). The tool plane
            // keeps a NAME LIST because `delegate` resolves a target by name and must refuse a target the
            // rank map does not allow; an empty list is what keeps the tool unregistered on a flat team
            // (`tools/mod.rs`'s `subagents.is_empty()` gate), matching `ranks_declare_delegation`.
            subagents: definition.subagents(),
            // The conversation switch, so the registry's core rule cannot re-declare a name the
            // store's policy lists already dropped.
            withheld: {
                let mut withheld: Vec<String> = state.disabled_tools.iter().cloned().collect();
                withheld.sort();

                withheld
            },
        }
    }

    /// The `{used, limit}` the toolbox page and the registration receipt print.
    #[must_use]
    pub fn tool_budget(state: &SessionState) -> ResourceBudget {
        read::budget_of(state.created_tools.len())
    }

    /// `GET /sessions/:id/tools` (`api.ts:820-860`): the catalogue rows, filtered and paged, with the
    /// created tools appended.
    ///
    /// ONE STATE, FIVE FIGURES (`api-reads.ts:1250-1351` plus the live registration axis):
    /// `declared` is the frozen CORE view, `enabled` is the call axis (`tools_for`) PLUS the
    /// pending-only `toolCancel` exception (see the row loop's comment), `switchable` is
    /// the PATCH gate, `origin` is keyed on the capped set, and `protected` is the live
    /// registration's `visibility: "core"`. None is derived from another.
    #[must_use]
    pub fn session_tool_rows(
        &self,
        state: &SessionState,
        query: &crate::ports::Query,
        limit: u64,
        cursor: u64,
    ) -> (Vec<SessionToolSummary>, u64) {
        // F7: `declared` is the frozen definition's core membership, NOT the call axis. A withheld
        // core row stays `declared: true` and states the switch through `enabled: false`; a created
        // core tool is live but is not in the definition's `coreTools`, so it reads `declared: false`.
        let core_names = self.definition_core_names(state);
        let enabled = self.tools_for(state);
        let search = query
            .get("q")
            .or_else(|| query.get("query"))
            .map(|value| value.to_lowercase());
        let want_enabled = query
            .get("enabled")
            .and_then(|value| value.parse::<bool>().ok());

        let mut rows: Vec<SessionToolSummary> = Vec::new();

        // Catalogue rows, in catalogue order (`api-reads.ts:830-860`). Every row, including the
        // four the GLOBAL page withholds, is considered here. `toolCancel` joined this set in
        // W5b-ii: the scheduler landed and the control registers, so the session toolbox carries
        // its row (declared false — not the frozen definition's; ENABLED unless the switch says
        // otherwise — the pending-only exception below; protected — its visibility is core). The
        // T18-F6 omission stood only while the name was `Registration::Absent`.
        for summary in self.runtime.catalogue_summaries() {
            let is_declared = core_names.contains(&summary.name);
            // THE CALL AXIS plus THE PENDING-ONLY EXCEPTION (R4/T10). The enabled SET states the
            // reference's two kernel halves (`api-reads.ts:1337`: `!withheld && (!holdsSlot ||
            // inCappedSet)`) for every name it carries. `toolCancel` is the ONE catalogue row the
            // set cannot state: it is pending-only, so it is never in the frozen `coreTools` nor
            // in the searchable seed, yet it is a registered slotless control the model is offered
            // while the window is open — "on unless this conversation switched it off". The
            // fallback therefore NAMES THIS ROW ALONE. T10 rejected the general slotless formula:
            // it also flips unconfigured `fetch` and a flat roster's `delegate` on, and the
            // reference has NO row for either in those postures (its rows map the LIVE registry),
            // so those Rust inventory rows keep the registration-gated call-axis figure.
            // `toolCreate`/`toolRegistry` stay off (Absent); a slot-holder's figure is the
            // capped-set membership alone.
            let is_enabled = enabled.contains(&summary.name)
                || (summary.name == crate::tools::TOOL_CANCEL_NAME
                    && !state.is_withheld(&summary.name));
            let origin = state.tool_origin_of(&summary.name);
            let created = state.created_tools.get(&summary.name);
            let mut row = read::session_tool_row_shell(
                summary.clone(),
                state.id(),
                is_declared,
                is_enabled,
                // The EXACT predicate behind `set_session_tool_enabled`'s registration gate, so a
                // row cannot look switchable here while its PATCH answers Unknown tool 404.
                state.is_registered_name(&summary.name),
                origin,
                // `api-reads.ts:1347`: the kernel's own `remove` rule - the LIVE registration's
                // visibility is core - not the frozen definition's membership and not the switch.
                is_protected(self, state, &summary.name),
                created.is_some(),
                created.map(|tool| tool.source_revision.clone()),
            );
            // A name this session created carries THIS session's description, not the catalogue's
            // (`api-reads.ts:862-880`).
            if let Some(tool) = created {
                row.tool = ToolSummary {
                    description: tool.description.clone(),
                    ..summary.clone()
                };
            }
            rows.push(row);
        }

        // Created tools the catalogue does not know at all (`api-reads.ts:882-905`).
        for tool in state.created_tools_in_order() {
            if rows.iter().any(|row| row.tool.name == tool.name) {
                continue;
            }
            rows.push(read::session_tool_row_shell(
                ToolSummary {
                    name: tool.name.clone(),
                    description: tool.description.clone(),
                    // A created tool is its own group, which is what the toolbox UI sorts by.
                    group: "Created".into(),
                    tags: tool.tags.clone(),
                    visibility: tool.visibility,
                    availability: None,
                    // Everything this session authored is session-bound by definition.
                    session_bound: true,
                },
                state.id(),
                false,
                enabled.contains(&tool.name),
                // A created revision is always a live session registration, even though this build
                // cannot compile its body.
                state.is_registered_name(&tool.name),
                SessionToolOrigin::Created,
                is_protected(self, state, &tool.name),
                true,
                Some(tool.source_revision.clone()),
            ));
        }

        // The two catalogue filters (`api.ts:832-852`): `?enabled=true|false` and a `q` that matches the
        // name, the description or any search term (`ToolSummary.tags` IS the search-term list â€” the
        // contract has no separate field).
        let rows: Vec<SessionToolSummary> = rows
            .into_iter()
            .filter(|row| {
                want_enabled.is_none_or(|want| row.enabled == want)
                    && search.as_ref().is_none_or(|needle| {
                        row.tool.name.to_lowercase().contains(needle)
                            || row.tool.description.to_lowercase().contains(needle)
                            || row
                                .tool
                                .tags
                                .iter()
                                .any(|term| term.to_lowercase().contains(needle))
                    })
            })
            .collect();

        let total = u64::try_from(rows.len()).unwrap_or(u64::MAX);
        let start = usize::try_from(cursor).unwrap_or(usize::MAX);
        let take = usize::try_from(limit).unwrap_or(usize::MAX);
        let page: Vec<SessionToolSummary> = rows.into_iter().skip(start).take(take).collect();
        (page, total)
    }

    /// `GET /sessions/:id/tools/:name` (`api.ts:862-905`): a row plus the argument schema and the
    /// execution gate.
    pub fn session_tool_detail(
        &self,
        state: &SessionState,
        name: &str,
    ) -> HarnessResult<SessionToolDetail> {
        let (rows, _) = self.session_tool_rows(state, &crate::ports::Query::new(), u64::MAX, 0);
        let summary = rows
            .into_iter()
            .find(|row| row.tool.name == name)
            .ok_or_else(|| unknown_tool(state, name))?;

        let created = state.created_tools.get(name);
        let parameters = created
            .and_then(|tool| tool.parameters.clone())
            .or_else(|| {
                self.runtime
                    .detail(name)
                    .and_then(|detail| detail.parameters.clone())
            });
        // `api-reads.ts:1424-1445 toolExecutionScopeOf`: `session_required` names the control-plane
        // entries with NO standalone implementation - `CORE_TOOL_NAMES`, i.e. `toolRequest` and
        // `tasks` - because only a live conversation can run them. `protected` (the unregister axis)
        // and `enabled` (the call axis) are DIFFERENT questions and must not be substituted here:
        // `read` is protected and session_only, `toolCancel` is unprotected and session_only, and
        // `toolRequest` is both protected and session_required.
        let scope = if read::is_protected_tool_name(name) {
            crate::contract::ToolExecutionScopeKind::SessionRequired
        } else {
            crate::contract::ToolExecutionScopeKind::SessionOnly
        };
        let execution = Some(crate::contract::ToolExecutionScope {
            scope,
            manual: true,
        });

        Ok(SessionToolDetail {
            summary,
            parameters,
            execution,
        })
    }

    /// `GET /sessions/:id/tools/:name/source` (`api.ts:907-940`).
    pub fn session_tool_source(
        &self,
        state: &SessionState,
        name: &str,
    ) -> HarnessResult<SessionToolSourceResponse> {
        let tool = state.created_tools.get(name).ok_or_else(|| {
            ApiError::not_found(format!(
                "Tool \"{name}\" has no installed source revision in session \"{}\".",
                state.id()
            ))
        })?;
        Ok(SessionToolSourceResponse {
            session_id: state.id().to_owned(),
            name: tool.name.clone(),
            revision: tool.source_revision.clone(),
            source_path: tool.source_path.clone(),
            module_text: tool.module_text.clone(),
            source: tool.source.clone(),
            dependencies: (!tool.dependencies.is_empty()).then(|| tool.dependencies.clone()),
        })
    }

    /// `POST /sessions/:id/tools` (`api.ts:942-1000`): validate, budget-check, record.
    ///
    /// A create NEVER runs the tool (`api-reads.ts`'s "compiles and never executes" rule), so the only
    /// side effect is a ledger entry plus one hub bump.
    pub fn create_session_tool(
        state: &mut SessionState,
        store: &Store,
        input: &CreateSessionToolRequest,
        created_by_turn: Option<&str>,
    ) -> HarnessResult<SessionToolRegistrationResult> {
        let name = input.name.trim();
        validate_tool_name(state, store, name)?;
        let description = input.description.trim();
        if description.is_empty() {
            // The kernel's sentence for a blank description (`creation.ts:128-130`): the route
            // owns the ABSENT case with its own wording, and a present-but-blank one reaches here.
            return Err(ApiError::bad_request(format!(
                "Tool \"{name}\" requires a description."
            )));
        }
        // Tags are REQUIRED because an untagged tool could never be discovered
        // (`harness-api.ts:1082`); a blank/whitespace-only list is the kernel's refusal
        // (`creation.ts:138-140`).
        let tags: Vec<String> = input
            .tags
            .iter()
            .map(|tag| tag.trim().to_lowercase())
            .filter(|tag| !tag.is_empty())
            .collect();
        if tags.is_empty() {
            return Err(ApiError::bad_request(format!(
                "Tool \"{name}\" requires at least one tag, so toolRequest can find it."
            )));
        }

        let existing = state.created_tools.get(name);
        // A name this session already holds is a REPLACEMENT, not a collision (`api.ts:3064-3095`,
        // `harness.ts:1189-1191`: "names are not reserved, 'already registered' is not an error,
        // and replacing an implementation does not consume the new-tool budget"). TypeScript's
        // create path therefore answers 201 with `created: false, replaced: true` plus the previous
        // revision, and `replace` never reaches it as a flag - the POST route refuses that spelling
        // as a capability (`api.ts:3163-3168`), which is what the handler does before calling here.
        let replacing = existing.is_some();
        if !replacing && state.created_tools.len() >= MAX_CREATED_TOOLS {
            // THE SENTENCE AND THE STATUS (C1/R7). TS throws this refusal from the same kernel
            // path this route calls (`harness.ts:3098-3102`, `HarnessError`), and the route maps
            // it by CONTENT (`api.ts:4869-4878`): `if (/budget|limit/i.test(message)) 409 else
            // 400`. The shipped sentence names no "budget" and no "limit", so it falls to the
            // 400 arm — which is what the contract documents:
            // `harness-server.swagger.yaml` ("Creation stops at the created-tool budget ... and
            // that refusal is a 400 carrying the runtime's own advice to reuse an existing tool,
            // not a 409") and `harness-api.ts:433-437` (same rule, quoting this exact sentence).
            // The text is VERBATIM TS, `maxCreatedTools` interpolated; this crate's limit is the
            // same 32 (`core/creation.ts:73` `DEFAULT_CREATED_TOOLS_LIMIT`).
            return Err(ApiError::bad_request(format!(
                "This harness already created {MAX_CREATED_TOOLS} tools; reuse an existing tool instead of creating more."
            )));
        }

        let previous_revision = existing.map(|tool| tool.source_revision.clone());
        state.created_tool_count += 1;
        let source_path = input
            .source_path
            .as_deref()
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .map(|path| format!("tools/{name}/{path}"));
        // ONE stamp for the installed revision: `revision_stamp` embeds a random suffix, so calling it
        // twice minted two different revisions and the receipt stopped naming the revision the ledger
        // and the source route report (`api.ts:920` returns this figure to the caller).
        let source_revision = revision_stamp(state.created_tool_count, name);
        let created_visibility = input.visibility.unwrap_or(ToolVisibility::Searchable);
        let tool = CreatedTool {
            name: name.to_owned(),
            description: description.to_owned(),
            tags,
            parameters: input.parameters.clone(),
            source: input.source.clone(),
            module_text: input.module_text.clone(),
            source_path: source_path.clone(),
            dependencies: input.dependencies.clone().unwrap_or_default(),
            visibility: created_visibility,
            // A newly created tool is ENABLED (`harness.ts toolCreate` -> `acceptTool` ->
            // `enableTools([name])`). The mirror is rewritten below from the ONE switch state.
            enabled: true,
            source_revision: source_revision.clone(),
            created_at: now_ms(),
            created_by_turn: created_by_turn.map(str::to_owned),
            extra: Map::new(),
        };
        state.created_tools.insert(name.to_owned(), tool);
        // F3: A RE-REGISTRATION NEVER UNDOES THE CONVERSATION'S SWITCH. The reference's
        // `acceptTool` keeps `withheldTools` intact across every definition revision and only
        // reconciles the capped set: a core name is slotless, a withheld searchable name must not
        // sit in the capped set, and every other searchable registration takes the newest slot
        // (`harness.ts:3422-3428`). The old unconditional `disabled_tools.remove(name)` here made a
        // replace silently re-enable a name the user had switched off.
        state.discovered_tools.retain(|candidate| candidate != name);
        if created_visibility == ToolVisibility::Searchable && !state.disabled_tools.contains(name)
        {
            state.discovered_tools.insert(0, name.to_owned());
            state
                .discovered_tools
                .truncate(discovery::MAX_ENABLED_TOOLS);
        }
        state.sync_created_enabled();

        Ok(SessionToolRegistrationResult {
            name: name.to_owned(),
            source_revision,
            created: !replacing,
            replaced: replacing,
            previous_revision,
            source_path,
            // No `checks` (`api.ts:3122`: the field is emitted only when the registration produced
            // results). This port registers a declaration without compiling a body, so there is no
            // kernel check to report - an empty list would print as absent anyway, and stating one
            // would invent results this build never ran.
            checks: None,
            budget: read::budget_of(state.created_tools.len()),
        })
    }

    /// `PATCH /sessions/:id/tools/:name` (`api.ts:1002-1050`): whole-field replacement, and the
    /// enable/disable switch.
    ///
    /// A CONTENT patch is a registration write and needs a created revision: this build has no
    /// runtime compiler, so a catalogue row has no source to re-publish and answers the capability
    /// refusal instead of pretending (`api.ts:4750-4770`). An `enabled`-only patch never reaches this
    /// function - the route calls [`Store::set_session_tool_enabled`] - and a combined patch applies
    /// the switch through the SAME kernel after its registration.
    pub fn update_session_tool(
        state: &mut SessionState,
        store: &Store,
        name: &str,
        input: &crate::contract::UpdateSessionToolRequest,
    ) -> HarnessResult<SessionToolRegistrationResult> {
        let Some(tool) = state.created_tools.get(name).cloned() else {
            // The ROW exists (the route proved it) but no session-local revision does, which is the
            // reference's "metadata-only update of a tool with no captured source revision" refusal
            // (`api.ts:4764-4770`). An unknown name stays a 404 so the two cases stay distinct.
            let known = store
                .session_tool_rows(state, &crate::ports::Query::new(), u64::MAX, 0)
                .0
                .iter()
                .any(|row| row.tool.name == name);

            return if known {
                Err(ApiError::forbidden(format!(
                    "PATCH {root}/sessions/{session_id}/tools/{name} is not available: this deployment \
                     does not support replacing a compiled tool implementation (the runtime compiler).",
                    root = crate::contract::HARNESS_API_ROOT,
                    session_id = state.id(),
                )))
            } else {
                Err(unknown_tool(state, name))
            };
        };
        let busy = is_tool_busy(state, name);
        if busy && input.enabled == Some(false) {
            return Err(ApiError::conflict(format!(
                "Tool \"{name}\" is running; wait for it to finish before disabling it."
            )));
        }

        let mut next = tool.clone();
        let mut changed = false;
        if let Some(description) = input.description.as_deref() {
            let description = description.trim();
            if description.is_empty() {
                // The kernel's sentence, same as the create path (`creation.ts:128-130`).
                return Err(ApiError::bad_request(format!(
                    "Tool \"{name}\" requires a description."
                )));
            }
            next.description = description.to_owned();
            changed = true;
        }
        if let Some(tags) = input.tags.as_ref() {
            let tags: Vec<String> = tags
                .iter()
                .map(|tag| tag.trim().to_lowercase())
                .filter(|tag| !tag.is_empty())
                .collect();
            if tags.is_empty() {
                return Err(ApiError::bad_request(format!(
                    "Tool \"{name}\" requires at least one tag, so toolRequest can find it."
                )));
            }
            next.tags = tags;
            changed = true;
        }
        if input.parameters.is_some() {
            next.parameters = input.parameters.clone();
            changed = true;
        }
        if let Some(visibility) = input.visibility {
            if is_protected(store, state, name) && visibility == ToolVisibility::Searchable {
                return Err(ApiError::conflict(format!(
                    "Tool \"{name}\" is harness-owned and cannot become searchable."
                )));
            }
            next.visibility = visibility;
            changed = true;
        }
        for key in ["source", "module_text"] {
            let stated = if key == "source" {
                input.source.as_ref()
            } else {
                input.module_text.as_ref()
            };
            if let Some(value) = stated {
                if is_protected(store, state, name) {
                    return Err(ApiError::conflict(format!(
                        "Tool \"{name}\" is harness-owned; its source cannot be rewritten."
                    )));
                }
                if key == "source" {
                    next.source = Some(value.clone());
                } else {
                    next.module_text = Some(value.clone());
                }
                changed = true;
            }
        }
        if input.dependencies.is_some() {
            next.dependencies = input.dependencies.clone().unwrap_or_default();
            changed = true;
        }
        // The route sends an `enabled`-only patch down the switch path, but a direct store caller
        // (and a combined patch whose other fields all match) still counts this as a change. The
        // actual switch is deferred to the all-or-nothing publish step below.
        if input.enabled.is_some() {
            changed = true;
        }

        if !changed {
            return Err(ApiError::bad_request(
                "A patch must change at least one field.",
            ));
        }

        let previous_revision = Some(tool.source_revision.clone());
        let replacing_source = input.source.is_some()
            || input.module_text.is_some()
            || input.dependencies.is_some()
            || input.replace.unwrap_or(false);
        if replacing_source {
            state.created_tool_count += 1;
            next.source_revision = revision_stamp(state.created_tool_count, name);
        }
        let revision = next.source_revision.clone();

        // F4: EVERY FALLIBLE CHECK ABOVE RAN BEFORE THIS POINT. The registration is published in
        // one step, then the cap membership is reconciled exactly like `acceptTool`, and only then is
        // the caller's `enabled` switch applied. The old order applied the switch first, so a later
        // 409 (a protected source rewrite, for example) left a half-applied in-memory state even
        // though the route answered an error and never committed.
        let searchable = next.visibility == ToolVisibility::Searchable;
        state.created_tools.insert(name.to_owned(), next);
        state.discovered_tools.retain(|candidate| candidate != name);
        if searchable && !state.disabled_tools.contains(name) {
            state.discovered_tools.insert(0, name.to_owned());
            state
                .discovered_tools
                .truncate(discovery::MAX_ENABLED_TOOLS);
        }
        if let Some(enabled) = input.enabled {
            apply_tool_switch(state, store, name, enabled);
        }
        state.sync_created_enabled();

        Ok(SessionToolRegistrationResult {
            name: name.to_owned(),
            source_revision: revision,
            created: false,
            replaced: replacing_source,
            previous_revision,
            source_path: state
                .created_tools
                .get(name)
                .and_then(|stored| stored.source_path.clone()),
            // Same rule as the create: no compiled revision, so no kernel check results
            // (`api.ts:3122`).
            checks: None,
            budget: read::budget_of(state.created_tools.len()),
        })
    }

    /// `DELETE /sessions/:id/tools/:name` (`api.ts:4989-5108`): a created tool ENDS; a name this
    /// session merely DISCOVERED loses its session-local membership.
    ///
    /// The reference's guard is a CAPTURED SESSION-LOCAL REVISION, not "was this registered here": a
    /// created tool has one, a `discovered` catalogue row has its enabled membership, and an
    /// inherited/declared name has neither. This build has no per-session registry overlay (it cannot
    /// compile a replacement or drop a static baseline row), so removing a discovered catalogue name
    /// takes it out of the capped set and the row flips back to `origin: catalogue, enabled: false`
    /// instead of vanishing from the registry. That delta is stated in `docs/parity.md`.
    pub fn delete_session_tool(
        state: &mut SessionState,
        store: &Store,
        name: &str,
    ) -> HarnessResult<DeleteSessionToolResult> {
        if is_tool_busy(state, name) {
            return Err(ApiError::conflict(format!(
                "Tool \"{name}\" is running; wait for it to finish before removing it."
            )));
        }
        if is_protected(store, state, name) {
            return Err(ApiError::conflict(format!(
                "Tool \"{name}\" is harness-owned and cannot be removed."
            )));
        }

        // ALL refusal checks run BEFORE the first mutation (T21-C10). The old order removed the
        // conversation switch and then failed with the unknown-name 404, so a direct Store caller
        // could un-withhold a name while the route answered an error; a later create of that name
        // would then be enabled by a call that "changed nothing". The route's own guards remain the
        // outer layer; this store method is atomic for direct callers too.
        let origin = state.tool_origin_of(name);
        let removed_created = state.created_tools.contains_key(name);
        let was_discovered = origin == SessionToolOrigin::Discovered;

        if !removed_created && !was_discovered {
            // A name this session never registered and never discovered has no local state to take
            // away; the ROUTE reports the reference's inherited-name 400 before this point, so this
            // arm is the store's own unknown-name answer.
            return Err(unknown_tool(state, name));
        }

        // The checks passed: only now do the three session-local facts move. A withheld membership
        // is part of that state even when the name holds no slot - removing the row drops the switch
        // with it, which is what keeps a removed created tool's old decision from shadowing a later
        // create (`harness.ts:4176`).
        state.created_tools.remove(name);
        state.disabled_tools.remove(name);
        state.discovered_tools.retain(|candidate| candidate != name);
        state.sync_created_enabled();

        Ok(DeleteSessionToolResult {
            deleted: true,
            tool_id: name.to_owned(),
            session_id: state.id().to_owned(),
            removed_created,
            // Stated `false` unconditionally, exactly as TS does: restoring an INHERITED baseline
            // needs a second copy of the definition this session overrode, and the registration
            // kernel keeps only the INSTALLED source, so there is nothing to hand back
            // (`api.ts:5095-5104`, the T27 disclosure). Reporting `true` would promise a restore
            // that never happens.
            restored_inherited: false,
        })
    }

    /// The one switch kernel behind the `enabled`-only PATCH (`harness.ts:2879-2915`
    /// `applyToolSwitch`).
    ///
    /// `changed` is "did EITHER set move", not "did the capped set move": re-disabling an already-off
    /// name is a real operator action the caller must see, and a core-name switch only moves the
    /// withheld set. An accepted PATCH still bumps the counter either way, exactly like the reference's
    /// route (`api.ts:4684`).
    pub fn set_session_tool_enabled(
        state: &mut SessionState,
        store: &Store,
        name: &str,
        enabled: bool,
    ) -> HarnessResult<SessionToolRegistrationResult> {
        // A switch is a write about a REGISTRATION. A catalogued-only row is listed by the toolbox
        // (it is inventory) but is not a live registration here, so it answers the same unknown-name
        // 404 a name outside the catalogue does - never a 200 that changes nothing observable.
        if !state.is_registered_name(name) {
            return Err(unknown_tool(state, name));
        }

        apply_tool_switch(state, store, name, enabled);

        let created = state.created_tools.get(name);

        Ok(SessionToolRegistrationResult {
            name: name.to_owned(),
            // A gate change never mints a source revision (`api.ts:4606-4609`): the installed one is
            // restated, and a catalogue row has none at all.
            source_revision: created
                .map(|tool| tool.source_revision.clone())
                .unwrap_or_default(),
            created: false,
            replaced: false,
            previous_revision: None,
            source_path: created.and_then(|tool| tool.source_path.clone()),
            checks: None,
            budget: read::budget_of(state.created_tools.len()),
        })
    }

    /// The session discovery port a run (or a REST manual call) executes `toolRequest` against.
    ///
    /// A CLONE OF THE STORE is cheap (every collaborator is an `Arc`) and gives the port the commit
    /// boundary its mutation must use. The port names its session, so it can never reach another.
    #[must_use]
    pub fn session_discovery(&self, state: &SessionState) -> std::sync::Arc<dyn ToolDiscovery> {
        std::sync::Arc::new(SessionDiscovery {
            store: self.clone(),
            session_id: state.id().to_owned(),
        })
    }

    /// The server's FULL-TOOLBOX SEED (`harness.ts:19029-19083` `seedSwitchableTools`).
    ///
    /// The reference's server build passes `enableAllTools: true`, so a new conversation starts with
    /// every SWITCHABLE tool enabled instead of making the model spend a discovery round trip. This
    /// port keeps that posture: every executable searchable registration, in REGISTRATION order
    /// (catalogue order, then created order), minus the deployment's deny list and the conversation's
    /// switches, capped at [`discovery::MAX_ENABLED_TOOLS`]. A catalogued-only row is NOT switchable
    /// here (it is not registered), so it is never seeded - promising the model a name whose call can
    /// only fail is the one thing the seed must not do.
    #[must_use]
    pub fn seed_discovered_tools(&self, state: &SessionState) -> Vec<String> {
        let mut names: Vec<String> = self
            .runtime
            .catalogue_summaries()
            .into_iter()
            .filter(|summary| {
                summary.visibility == ToolVisibility::Searchable
                    // THE LIVE REGISTRY, not the static table: a missing-capability row and an
                    // environment row without a provider are never registered, so the server seed
                    // must not spend a cap slot promising a call that can only fail (T15-F3).
                    && self.runtime.is_registered(&summary.name)
                    && self.runtime.globally_enabled(&summary.name)
                    && !state.disabled_tools.contains(&summary.name)
            })
            .map(|summary| summary.name)
            .collect();

        for tool in state.created_tools_in_order() {
            // F5: the seed is a model-visibility grant, so the deployment switch must vet a created
            // name as well as a catalogue row. A reset re-runs this seed; a denied created name must
            // not come back through it.
            if tool.visibility == ToolVisibility::Searchable
                && self.runtime.globally_enabled(&tool.name)
                && !state.disabled_tools.contains(&tool.name)
                && !names.iter().any(|name| name == &tool.name)
            {
                names.push(tool.name.clone());
            }
        }

        names.truncate(discovery::MAX_ENABLED_TOOLS);
        names
    }

    /// The context one tool call runs in (`api.ts:700-760` builds it the same way), handed to
    /// [`crate::ports::ToolRuntime::execute`] by the transport. Kept sync because the await happens
    /// outside the store lock â€” the one rule this module exists to protect.
    #[must_use]
    pub fn tool_ctx(
        &self,
        state: &SessionState,
        name: &str,
        arguments: Value,
        call_id: &str,
    ) -> ToolExecCtx {
        ToolExecCtx {
            run_options: None,
            name: name.to_owned(),
            arguments,
            call_id: call_id.to_owned(),
            // THE CALLER IDENTITY OF A MANUAL CALL (W6): no conversation addresses it, so the
            // session's entry agent is the honest default — the same figure a threadless run
            // reports — with the thread empty (the store's "no conversation" spelling) and the
            // run depth at the top level.
            agent: {
                let entry = state.primary_agent();

                crate::ports::AgentIdentity {
                    name: entry.clone(),
                    rank: read::session_agent_rank(
                        &entry,
                        state.session_agents.get(&entry),
                        &state.definition(),
                    ),
                    model: state.model(),
                    // A manual call runs at the top level: no ancestry.
                    lineage: Vec::new(),
                    // A manual call is never a branch run (W7b).
                    branch: None,
                }
            },
            thread_id: String::new(),
            run_depth: 0,
            session_id: Some(state.id().to_owned()),
            cwd: self.cwd(),
            signal: tokio_util::sync::CancellationToken::new(),
            policy: self.tool_policy(state),
            // A REST manual call is the OPERATOR door: it bypasses the model's launch gate
            // (`harness.ts:13093-13096`, `:13116-13119`), which is why the origin travels.
            origin: ToolCallOrigin::Manual,
            action_host: state.active.iter().find_map(|run| {
                run.action_sink
                    .clone()
                    .map(|sink| sink as std::sync::Arc<dyn crate::ports::ActionHost>)
            }),
            task_host: self
                .task_host
                .clone()
                .map(|host| host as std::sync::Arc<dyn crate::ports::TaskHost>),
            // The session's browser host (W4b), read lock-free: a REST manual call runs the
            // same `screenshot` body a model call does, over THIS session's registry.
            browser: self.browser_host_for(state.id()),
            // Snapshot the created-tool ledger HERE, while the caller's lock is still held, and
            // ONLY for the two entries that read it: a snapshot clones every created tool's body,
            // which a `read`/`shell` call would pay for nothing. The tool body runs after the lock
            // is released, so `toolList`/`toolManage` see the registry as of the call, and a tool
            // created DURING the call cannot appear in its own answer - the same "one call, one
            // consistent registry" promise the reference's synchronous `manageTool` makes.
            // The ledger is snapshotted for the two inspection entries AND for a name the static
            // catalogue does not hold: that second case is the session's CREATED revision, and the
            // dispatch needs its metadata to answer the explicit no-implementation refusal (and, for
            // a model call, to run the same launch gate a catalogue row takes).
            ledger: (crate::tools::manage::reads_ledger(name)
                || crate::tools::catalogue::find(name).is_none())
            .then(|| {
                let ledger: std::sync::Arc<dyn crate::ports::ToolLedger> =
                    std::sync::Arc::new(crate::ports::SnapshotToolLedger {
                        tools: ledger_rows(state),
                    });

                ledger
            }),
            // The discovery seam is built ONLY for the entry that mutates it: a `read` call would
            // otherwise clone the store for nothing. `toolRequest` is session-bound, so a global
            // manual call never reaches here (`api/tools.rs` sets `None`).
            discovery: (name == "toolRequest").then(|| self.session_discovery(state)),
            // The ledger read seam (W6), built for the two session-bound agent doors and the
            // four thread doors — the same "one entry, one seam" economy the discovery line
            // above states. The thread tools ride it from W8b onward: TS's manual-execution
            // posture RUNS all four through the live harness reference (`AUTHORITY_RUNTIME_METHODS`
            // routes threadSend/threadList/threadDelete to the canonical harness and threadRead
            // reads through it, `server/workers/capability.ts:432-455`), so the REST door here
            // wires the handle for the same six names instead of answering their no-harness
            // throws. A global manual call (`api/tools.rs`) never reaches here. W9a adds the
            // FOUR record doors to the same rule: TS's `records`/`profiles`/`chapters`/
            // `locations` entries route every call through `context.harness.runtime.executeRecords`
            // (`records.tool.ts:396-399` and siblings), so a REST manual call runs them through
            // the live engine exactly like a model call. W9b adds `tasks` to the same rule: its
            // entry routes identically (`tasks.tool.ts:225`), and the door joined the record
            // family — a manual call that answered the no-harness throw here would be the
            // mismatch's last trace.
            agent_runs: (name == "agentManage"
                || name == "agentResult"
                || name == "threadList"
                || name == "threadRead"
                || name == "threadSend"
                || name == "threadDelete"
                || name == "records"
                || name == "tasks"
                || name == "profiles"
                || name == "chapters"
                || name == "locations"
                // W10: `knowledge` joins the same rule — TS's entry routes every call through the
                // live harness seam (`knowledge.tool.ts:970`, `context.harness.knowledge`), so a
                // REST manual call runs it through the deployment base exactly like a model call.
                || name == "knowledge")
                .then(|| {
                    std::sync::Arc::new(crate::store::session::SessionAgentRuns::new(
                        self,
                        state.id(),
                    )) as std::sync::Arc<dyn crate::ports::AgentRuns>
                }),
            // THE NESTED-RUN HOST (W7), built for the `delegate` door only: a manual delegation
            // call runs its child through this session's machinery exactly like a model call. A
            // global manual call (`api/tools.rs`) never reaches here.
            delegation: (name == crate::tools::delegate::DELEGATE_TOOL_NAME).then(|| {
                std::sync::Arc::new(crate::store::turns::SessionDelegationHost::new(
                    self,
                    state.id(),
                )) as std::sync::Arc<dyn crate::ports::DelegationHost>
            }),
            // THE RUN SCOPE (W7): a manual call owns no run scope, so the trace the `delegate`
            // door would install keys on an empty scope — nothing is addressed later, exactly
            // like a host `runtime.delegate` with neither scope nor call id (`harness.ts:7256-7262`).
            run_scope: String::new(),
        }
    }

    /// The LIVE registry seam a RUN carries (`TurnInput::tool_ledger`), which builds its own
    /// `ToolExecCtx` per call in `src/turn.rs`.
    ///
    /// WHY THIS IS NOT A SNAPSHOT: the run starts once and then executes many model requests and
    /// tool calls. A `toolRequest` in the same turn, or an operator create/switch over REST while
    /// the run is live, must reach the NEXT call's policy and the NEXT request's declarations. The
    /// handle therefore re-reads the named session under the store lock at every call; it stores no
    /// tool metadata of its own. `state` is used only for its id - construction happens under the
    /// caller's guard, so no lock is taken here.
    #[must_use]
    pub fn tool_ledger(
        &self,
        state: &SessionState,
    ) -> std::sync::Arc<dyn crate::ports::ToolLedger> {
        std::sync::Arc::new(LiveToolLedger {
            store: self.clone(),
            session_id: state.id().to_owned(),
        })
    }
}

/// The switch kernel (`applyToolSwitch`, `harness.ts:2879-2915`): moves the withheld set, and for a
/// searchable name also its cap slot, then answers what the cap arithmetic evicted.
///
/// The two sets are INDEPENDENT facts: being pushed out of a full toolbox is not a user decision and
/// never writes the withheld set, while a switch is the user's decision and is the ONLY thing a core
/// name has (`harness.ts:2735-2761`).
pub fn apply_tool_switch(
    state: &mut SessionState,
    store: &Store,
    name: &str,
    enable: bool,
) -> (bool, Vec<String>) {
    let withheld = state.disabled_tools.contains(name);
    let searchable = state.occupies_searchable_slot(name);
    let enabled_now = !withheld
        && searchable
        && state
            .discovered_tools
            .iter()
            .any(|candidate| candidate == name);

    if enable {
        // Already on: not switched off, and (for a searchable name) already holding a slot.
        if !withheld && (!searchable || enabled_now) {
            return (false, Vec::new());
        }

        state.disabled_tools.remove(name);

        // A slotless name (core or unregistered) needs no cap mutation - the un-withhold alone
        // completed the switch - and neither does a searchable name that still holds its slot.
        if !searchable || enabled_now {
            state.sync_created_enabled();
            return (true, Vec::new());
        }

        // Newest-first insertion with the documented eviction, exactly like a toolRequest match.
        let registered = store.searchable_registry_names(state);
        let mut names = vec![name.to_owned()];
        names.extend(state.discovered_tools.iter().cloned());
        let outcome = discovery::enable_tools(&mut state.discovered_tools, &names, |candidate| {
            registered.iter().any(|entry| entry == candidate)
        });

        state.sync_created_enabled();

        return (true, outcome.evicted);
    }

    // Already off: switched off and holding no slot. This is the idempotence the route relies on.
    if withheld && !enabled_now {
        return (false, Vec::new());
    }

    state.disabled_tools.insert(name.to_owned());

    if enabled_now {
        // The registration stays: discovery gates the MODEL, so a switched-off tool is still callable
        // by its host and costs no budget to switch back on.
        state.discovered_tools.retain(|candidate| candidate != name);
    }

    state.sync_created_enabled();

    (true, Vec::new())
}

/// The session discovery port (`ports::ToolDiscovery`), implemented over one session.
///
/// It holds a CLONE of the store (cheap: every collaborator is an `Arc`) so the mutation can use the
/// ordinary commit/rollback boundary. `request` takes the store lock for the whole read-mutate-write
/// step and never holds it across an await (the trait method is synchronous for exactly that reason);
/// the tool body runs after the CALLER's lock is released, so this can never nest.
struct SessionDiscovery {
    store: Store,
    session_id: String,
}

impl SessionDiscovery {
    /// One metadata row for a core declaration: its catalogue entry, or the created revision's own
    /// metadata. A name with neither cannot be a declaration (the store built it from both sources).
    fn core_row(&self, state: &SessionState, name: &str) -> Option<DiscoveryTool> {
        if let Some(tool) = state.created_tools.get(name) {
            return Some(DiscoveryTool {
                name: tool.name.clone(),
                description: tool.description.clone(),
                tags: tool.tags.clone(),
                visibility: tool.visibility,
            });
        }

        crate::tools::catalogue::find(name).map(|entry| DiscoveryTool {
            name: entry.name.to_owned(),
            // The same model-facing copy `declarations` sends (T15-F5).
            description: crate::tools::model_description(entry.name, entry.description),
            tags: entry.tags.iter().map(|tag| (*tag).to_owned()).collect(),
            visibility: entry.visibility,
        })
    }

    /// The searchable pool the selector ranks (`harness.ts:4592-4595`): every live searchable
    /// registration, plus this session's created searchable tools, minus the conversation's
    /// switches. Denied names stay IN the pool - the reference's catalogue is not deny-filtered, so
    /// their tags still count as matched and the selection reports them under `forbidden`.
    fn searchable_pool(&self, state: &SessionState) -> Vec<DiscoveryTool> {
        let mut pool: Vec<DiscoveryTool> = self
            .store
            .runtime
            .catalogue_summaries()
            .into_iter()
            .filter(|summary| {
                summary.visibility == ToolVisibility::Searchable
                    // The same live-registration gate as the seed: an absent name cannot be
                    // selected or enabled by `toolRequest` (T15-F3).
                    && self.store.runtime.is_registered(&summary.name)
                    && !state.disabled_tools.contains(&summary.name)
            })
            .map(|summary| DiscoveryTool {
                // The model-visible row carries the host's availability caveat where one exists;
                // the catalogue entry itself stays canonical (T15-F5).
                description: crate::tools::model_description(&summary.name, &summary.description),
                name: summary.name,
                tags: summary.tags,
                visibility: summary.visibility,
            })
            .collect();

        for tool in state.created_tools_in_order() {
            if tool.visibility != ToolVisibility::Searchable
                || state.disabled_tools.contains(&tool.name)
                || pool.iter().any(|row| row.name == tool.name)
            {
                continue;
            }

            pool.push(DiscoveryTool {
                name: tool.name.clone(),
                description: tool.description.clone(),
                tags: tool.tags.clone(),
                visibility: tool.visibility,
            });
        }

        pool
    }

    /// The caller's core view (`harness.ts::declaredForDiscovery`): the session's core declarations,
    /// already filtered by configuration and the conversation switch.
    fn core_pool(&self, state: &SessionState) -> Vec<DiscoveryTool> {
        self.store
            .core_declared_names(state)
            .into_iter()
            .filter_map(|name| self.core_row(state, &name))
            .collect()
    }

    /// T28's board read (W5b-ii): pending work for this session's actors BEYOND the
    /// calling `toolRequest` call itself. The caller's own entry is the one named
    /// `toolRequest` under its actor key (a lane is single-flight, so that is at most
    /// one); dropping it and requiring the rest keeps a self-pending call from making
    /// `toolCancel` look actionable on every discovery query.
    fn pending_cancel_actionable(&self, state: &SessionState) -> bool {
        state.active.iter().any(|run| {
            let key = if run.thread_id.is_empty() {
                run.turn_id.clone()
            } else {
                format!("thread:{}", run.thread_id)
            };

            let mut entries = self.store.scheduler.board.pending(Some(&key));

            if let Some(position) = entries.iter().position(|entry| entry.name == "toolRequest") {
                entries.remove(position);
            }

            !entries.is_empty()
        })
    }
}

impl ToolDiscovery for SessionDiscovery {
    fn request(&self, parameters: &Value) -> Result<Value, String> {
        let store = &self.store;
        let mut inner = store.lock();
        let before = {
            let state = inner
                .session(&self.session_id)
                .ok_or_else(|| session_discovery_missing(&self.session_id))?;

            state.durable_record()
        };
        let registered = {
            let state = inner
                .session(&self.session_id)
                .ok_or_else(|| session_discovery_missing(&self.session_id))?;

            store.searchable_registry_names(state)
        };

        // The whole read-mutate step runs against ONE guard, and the working vector is LOCAL until
        // the answer has been computed: an invalid regex therefore cannot leave a half-applied set.
        let (value, active) = {
            let state = inner
                .session(&self.session_id)
                .ok_or_else(|| session_discovery_missing(&self.session_id))?;
            let pool = self.searchable_pool(state);
            let mut declared = self.core_pool(state);

            // T28's window (W5b-ii, `declaredForDiscovery`, `harness.ts:3153-3199`): the
            // standing core view PLUS `toolCancel` while the control is genuinely
            // actionable for this actor — the exact condition `offerDeclarations` uses
            // (board non-empty, name not withheld). A withheld name is lost from BOTH
            // views: reporting a control as callable while the launch gate refuses it is
            // the lie T28 exists to prevent. The CALLING `toolRequest` call is pending
            // while it runs, so counting it would answer every discovery query with a
            // false yes: the window drops the one entry named `toolRequest` (the caller's
            // own — a lane is single-flight, so at most one such entry is this actor's)
            // and requires the rest to be non-empty.
            if !state
                .disabled_tools
                .contains(crate::tools::TOOL_CANCEL_NAME)
                && self.pending_cancel_actionable(state)
                && let Some(row) = self.core_row(state, crate::tools::TOOL_CANCEL_NAME)
            {
                declared.push(row);
            }

            let mut active = state.discovered_tools.clone();
            let runtime = std::sync::Arc::clone(&store.runtime);
            let denied = |name: &str| !runtime.globally_enabled(name);
            let occupancy = |name: &str| registered.iter().any(|entry| entry == name);

            let value = discovery::answer(
                DiscoveryRequest {
                    pool: &pool,
                    declared: &declared,
                    active: &mut active,
                    occupies: &occupancy,
                    denied: &denied,
                },
                parameters,
            )
            .map_err(|error| error.0)?;

            (value, active)
        };

        {
            let state = inner
                .session_mut(&self.session_id)
                .ok_or_else(|| session_discovery_missing(&self.session_id))?;

            state.discovered_tools = active;
            state.sync_created_enabled();
        }

        let mut outcome = crate::store::CommitOutcome::default();
        outcome
            .bumps
            .push(("session_tools".to_owned(), Some(self.session_id.clone())));

        if let Err(error) = store.commit(&inner, &self.session_id, &mut outcome) {
            store.rollback_state(&mut inner, &self.session_id, &before);

            return Err(error.message);
        }

        Ok(value)
    }

    fn call_refusal(&self, name: &str) -> Option<String> {
        let inner = self.store.lock();
        let state = inner.session(&self.session_id)?;

        // THE SESSION SWITCH first: it applies to every registered name, core included
        // (`harness.ts:13120-13123`).
        if state.disabled_tools.contains(name) {
            return Some(discovery::session_disable_reason(name));
        }

        // Then the capped set: a core/created-core name is declared already, so only a searchable
        // name can fail this half (`harness.ts:13377-13387`).
        if !state.occupies_searchable_slot(name) {
            return None;
        }

        if state
            .discovered_tools
            .iter()
            .any(|candidate| candidate == name)
        {
            return None;
        }

        let tags = state
            .created_tools
            .get(name)
            .map(|tool| tool.tags.clone())
            .or_else(|| {
                crate::tools::catalogue::find(name)
                    .map(|entry| entry.tags.iter().map(|tag| (*tag).to_owned()).collect())
            })
            .unwrap_or_default();

        Some(discovery::not_enabled_reason(name, &tags))
    }

    fn is_withheld(&self, name: &str) -> bool {
        self.store
            .lock()
            .session(&self.session_id)
            .is_some_and(|state| state.disabled_tools.contains(name))
    }
}

/// The refusal a discovery call on a vanished session reports. The transport would already have
/// answered a 404 for the REST door; this arm covers a run whose session was deleted mid-flight.
fn session_discovery_missing(session_id: &str) -> String {
    format!("Session \"{session_id}\" is no longer available, so toolRequest cannot run.")
}

/// Whether a run is executing one name right now (`api.ts:978-986`'s busy gate).
#[must_use]
pub fn is_tool_busy(state: &SessionState, name: &str) -> bool {
    state.active.iter().any(|run| {
        state.turns.get(&run.turn_id).is_some_and(|turn| {
            status_of_turn(&turn.record.status) == crate::contract::SessionTurnStatus::Running
        }) && state
            .turns
            .get(&run.turn_id)
            .is_some_and(|turn| turn_mentions_tool(&turn.record, name))
    })
}

/// Does one recorded turn reference a tool name (`sessions.ts:4231-4248`).
#[must_use]
fn turn_mentions_tool(turn: &crate::persistence::SessionTurn, name: &str) -> bool {
    turn.events.iter().any(|entry| match &entry.event {
        crate::contract::HarnessEvent::ToolCall { call, .. } => call.name == name,
        crate::contract::HarnessEvent::ToolResult { name: tool, .. } => tool == name,
        _ => false,
    })
}

/// The toolbox name grammar: `tool` plus a PascalCase-ish tail, or a known catalogue name.
fn validate_tool_name(state: &SessionState, store: &Store, name: &str) -> HarnessResult<()> {
    if name.is_empty() {
        return Err(ApiError::bad_request("A tool needs a name."));
    }
    if name.len() > 64 {
        return Err(ApiError::bad_request(
            "A tool name cannot exceed 64 characters.",
        ));
    }
    let valid = name.len() > 4
        && name.starts_with("tool")
        && name.chars().next().is_some_and(char::is_lowercase)
        && name.chars().all(|glyph| glyph.is_ascii_alphanumeric());
    if !valid {
        return Err(ApiError::bad_request(format!(
            "A created tool name must start with \"tool\" and use letters and digits only, e.g. \"toolWordCount\". Got \"{name}\"."
        )));
    }
    if is_protected(store, state, name) {
        return Err(ApiError::conflict(format!(
            "Tool \"{name}\" is harness-owned and cannot be replaced."
        )));
    }
    // The catalogue is the authority on "already a tool": a created name must not shadow a catalogue
    // entry, because the toolbox rows would then state one name twice. The FULL table, listed or
    // not - an unlisted capability row is still a name the toolbox already owns.
    if store
        .runtime()
        .catalogue_summaries()
        .iter()
        .any(|summary| summary.name == name)
    {
        return Err(ApiError::conflict(format!(
            "Tool \"{name}\" is already a catalogue tool in this session."
        )));
    }
    Ok(())
}

/// The toolbox refusal text, shared by the four routes that name a tool (`api.ts:1015-1035`).
#[must_use]
pub fn unknown_tool(state: &SessionState, name: &str) -> ApiError {
    ApiError::not_found(format!(
        "Unknown tool \"{name}\" in session \"{}\".",
        state.id()
    ))
}

/// The registration a create or update answers with, as a hub payload (`api.ts` publishes
/// `session.updated` after a toolbox write; the budget is the part a client re-reads).
#[must_use]
pub fn budget_json(budget: &ResourceBudget) -> Value {
    json!({ "used": budget.used, "limit": budget.limit })
}

// Cross-reference for the next agent: the ledger lives on `SessionState::created_tools`, and the durable
// copy is `record.core.createdTools` (`SessionState::sync_core` in `mod.rs`). The busy gate reads
// `TurnState::record.events` through `status_of_turn` above.
