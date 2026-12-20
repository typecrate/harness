# typecrate-harness - port knowledge

Decisions taken while porting `packages/underload/harness` (TypeScript) to
`packages/typecrate/harness` (Rust). Every entry names the TS source it came from, so a later
stage can re-check it instead of re-deriving it.

## Stage map (what exists, what is next)

1. **T1 (done)** - crate scaffold + primitives: `contract`, `error`, `paging`, `events`,
   `config`, `environment`, `package_root`, `origin`, `ids`, placeholder `bin/server.rs`.
2. **T2 (done)** - the persistent data plane and the host domain: `persistence` (`persistence.ts`),
   `journal` (`journal.ts`), `labels` (`shared/agent-results.ts`), `ports` (the cross-stage seams),
   `registry` (`harnesses/{registry,presets,descriptor}.ts`, definitions only), `agents`
   (`src/agents/**` + `harnesses/agent-state.ts`), `read` (the host half of `api-reads.ts`).
2.5. **T2.5 (done)** - foundation contract remediation against an independent audit: the
   `{scope, manual}` execution gate, `optionId`, a known page total, `subagents` on the card,
   report-only `publish` + the `ops` channel, the origin tables, `id: null`, the service name, and
   the base36 epoch suffix. See "T2.5" below for what a later stage must not re-break.
3. **T3 (done)** - the session store (`store/**`): the `sessions.ts` records, the turn recorder, the
   command registry, the toolbox, conversations, actions and the restore path.
4. **T4 (done)** - the runtime half: the tool catalogue and executable tools (`tools/**`), the
   provider transport (`transport/openai.ts`), the turn engine (`core/agent.ts` + `harness.ts`
   `runAgentCore`) and the display projector (`server/turn-projector.ts` +
   `shared/turn-display.ts`).
5. **T5a (done)** - the HTTP surface: the per-root runtime (`runtime.rs`), the `/v1/harness`
   dispatcher and route table (`api/mod.rs`), the host handlers (`api/{root,config,harnesses,
   agents,tools,models}.rs`), the router + graceful serve + shutdown flush (`server.rs`), the
   standalone executable (`bin/server.rs`). The session-domain routes shipped as reachable stubs;
   their bodies landed with T5b. See "T5a" below.
6. **T5b (done)** - the session-domain route bodies (`api.ts:1958-3898`): the nine
   `api/{sessions,actions,queue,usage,threads,transcript,turns,session_agents,session_tools}.rs`
   handlers, the projector / turn-record merge at the read boundary (`store/read.rs`), and
   `tests/http_sessions.rs`. See "T5b" below for the contract-shape deltas a reader must know.
7. **T5c (done)** - the update stream (`stream/**`): the wire vocabulary and the client-frame
   validator (`stream/protocol.rs`), the subscription/sequence/replay broker (`stream/broker.rs`),
   the per-connection conversation (`stream/connection.rs`), the handshake gates (`stream/mod.rs`),
   the `Arc<StreamBroker>` the runtime owns (`runtime.rs`), `api::handle_stream` delegating to it,
   and `tests/stream.rs`. See "T5c" below for the deviations the port had to make.
8. **T6 (done)** - the `typecrate-services` gateway bridge: `endpoint/harness/harness-route.rs`, the
   generated `service_routes!` table, the `ANY` arm it forced into the services macro, and the gateway
   tests in `packages/typecrate/services/tests/`. See "T6" below for the two facts that bridge rests on.
9. **T7a (done)** - the audit remediation of T2-T6 against the TypeScript spec: the LIVE host view
   inside the store, the session's own provider endpoint, the `actions` stream scope, snapshot section
   ids on live display ops, the durable lane backlog, the `action.opened` / `action.closed` frames, the
   host shutdown step, sampling on the provider request, and steering that survives a failed run. See
   "T7a" below - it changes facts stated in T3, T5c and T6.
10. **T7b (done)** - the second audit remediation: `agentColors`, the list-route revision, the
    replace-on-duplicate tool create, the 31-row LISTED tool surface, the context bar's tool and
    assistant segments, body-less verbs, ECMAScript paging coercion, the usage fold, UTF-16 measures,
    the gateway's harness shutdown hook, and the playground fixture. See "T7b" below.
11. **T9 (done)** - the final honesty pass: the runtime-SUPPORT gate that refuses a `worker` deployment
    instead of silently running it inline (`runtime::validate_supported_execution`, the standalone
    startup abort, the gateway's 400), the route-table pin (`tests/routes.rs`), and the documentation
    corrections the independent verification asked for. See "T9" below.
12. **T10 (done)** - the plugin-system uplift: the built-in catalogue and its operator settings
    (`src/plugins.rs`, `api/plugins.rs`), the two `/v1/harness/plugins` routes and their DTOs, the
    additive `state.json` `pluginSettings` member (no version bump), the boot document's `plugins`
    link, the `local/basalt` provider default, and the three cheap contract corrections (the published
    `tool_result_bytes`, the `paused` thread status, the `session` instruction source). NO plugin hook
    executed AT THAT STAGE; the production wiring landed 2026-12-05 (see "T10" below and Deviation 16).
13. Still to port (re-verified against the source 2026-11-27 - the current state is
    "## Audit re-verification - README and knowledge.md - 2026-11-27" below, and it supersedes what was
    written here while this list was current). The module host that turns a session-created tool's
    installed source into a callable registration, and the runtime-compiler tools the catalogue lists
    but this build cannot execute (see "T4"). A worker backend for the two `*_EXECUTION=worker` knobs is
    the other unported half: today the knobs validate and REPORT, and the runtime refuses to start on
    them (see "T9"). The plugin host is NO LONGER unported, and since 2026-12-05 it is WIRED into the
    production run path (issue 0017): `src/plugin/` carries the bus/host/seam, `src/store/plugin_runtime.rs`
    is the store-backed `PluginRuntime`, the pump dispatches the lifecycle hooks, and
    `context-compaction`'s summarize lane slice plus `async-ping` are Rust `Plugin` impls. What remains
    unported there is the rest of the compaction machine and `context-trimmer` (`README.md` Deviations
    item 16 restates the current shape). A fourth gap this list did not carry: the session record engine
    (`api/records.rs` answers 500).

## Decisions

### Naming and serde shape

- **snake_case vs camelCase is per-struct, not global.** `harness-api.ts:5-10` states the rule:
  REST resources, receipts and stream frames are snake_case; the display subtree and the domain
  payloads keep camelCase. Rust structs therefore carry an explicit `rename_all` so the intent is
  visible per type.
- **TS intersection "extension" types become `#[serde(flatten)]`.** `HarnessDefinition =
  HarnessCard & {...}`, `SessionResource = SessionSummary & {...}`, `ThreadResource`,
  `SessionToolDetail`, `ToolDetail`, `TurnBlockDetail = ContextBlock & {...}` and every `...Page =
  PageMeta & { items }` are flat JSON objects on the wire, so the Rust form is a struct that
  flattens the base struct. Deserialization round-trips exactly.
- **`Option<Option<String>>` where TS writes `string | null` in a PATCH body.** Absent ("no
  change") and explicit `null` ("restore the shipped default") are different instructions
  (`api.ts:1382-1407`), so the nesting is required. Where TS only writes `?: string` (e.g.
  `RunnerSettingsInput`), a plain `Option<String>` is enough because serde maps JSON `null` to
  `None`, which is how `settingsInputOf` (`api.ts:599-631`) treats a null FIELD. The null
  BLOCK is the exception: that helper returns early only for `undefined` (`:605`) and its next
  guard is `settings === null` (`:607-608`), so `{"settings": null}` is the refusal
  `"body.settings" must be an object.` — a shape a serde decode cannot express, which is one of
  the reasons `POST {root}/sessions` reads its body by hand (`api/sessions.rs`).
- **No `deny_unknown_fields` anywhere.** The TS server rejects unknown body fields at the handler
  level with `Unknown field "<key>". Allowed fields: ...` (`api.ts:504-510`), so that job belongs
  to `contract::require_known_fields`. A schema-level rejection would print serde's wording.
- **`Literal true` fields are `bool`.** `deleted: true`, `ok: true`, `reset: true` are TS literal
  types; a Rust `bool` set at the constructor site produces the same wire value.
- **`protected` is spelled `r#protected`** in `SessionToolSummary` (Rust keyword); serde still
  prints `protected`.

### Where `serde_json::Value` stands in for a typed model

Only where the TS type is a large recursive union the projector owns, never for a bounded record:

| Alias / field | Why |
| --- | --- |
| `contract::TurnSection`, `DisplayNode`, `DisplayStep`, `DisplayTail`, `TurnDisplayOp` | `harness-api.ts:27-36` ("PROJECTION DELTAS"): the spec models one closed record per type while `shared/turn-display.ts` emits a discriminated union. `api-reads.ts` sends `projector.display()` **verbatim** (a cast, never a restate), so the Rust HTTP layer must also pass the document through. `TurnDisplay.sections: Vec<Value>` is what the contract's `TurnDisplay` (`harness-api.ts:1881`) carries. |
| `HarnessEvent::BranchStart::branch` | `types/index.ts:2017` carries a `HarnessBranchSummary`, a runtime-owned record with 12 members that no REST route restates. |
| `ToolDetail.parameters`, `SessionToolDetail.parameters`, `GlobalToolExecutionRequest.parameters`, `SessionToolExecutionRequest.parameters`, `UpdateThreadTranscriptRequest.messages` | TS types these `unknown` on purpose (`harness-api.ts:657`, `:687`, `:1541`): the tool, not the contract, decides what is valid, and a structurally broken transcript is a SUCCESSFUL write. |
| `ToolCallSuccess.result` | TS `result: unknown` (`harness-api.ts:709`). Always emitted, so an absent value prints `null`. |

Everything the brief asked to define explicitly (`HarnessUsage`, `HarnessMessage`,
`HarnessEvent`, `HarnessAttachment`, `AttachmentDescriptor`, `AgentResultReference`,
`HarnessActionRequest`/`Option`, `HarnessPendingTool`, `TurnSummary`, `ContextBlock`,
`TurnBlockDetail`, `TurnStepDetail`, `RecordedEventRef`, the display-state enums) is a real Rust
type, so a later stage cannot send a misspelled field on those paths.

### Paging

- `paging::page_body` takes the **epoch** (to stamp `next_cursor`) and echoes the EFFECTIVE page
  size, exactly like `pageMeta` (`api-paging.ts:142-153`). The brief's alternative signature
  `(page, limit, revision, observed_at)` dropped the epoch, which would make an un-stampable
  cursor; `limit` is not a parameter because TS computes it from `items.length`.
- `Page<T>` is a **type alias** of `PageSlice<T>` (the brief lists both names; one struct, no
  drift).
- `slice_page(entries, cursor, limit, total)` takes the total exactly like TS
  (`api-paging.ts:124-139`): `None` is TS's `total = -1` (unknown), where an exactly-full page
  ALWAYS advertises a next page; `Some(n)` is what every real canonical route passes, and then
  `hasMore = items.length === limit && served < n` - so an exactly-full FINAL page answers
  `next_cursor: null` instead of a cursor to an empty page. The comparison uses `n`, never
  `entries.len()`, because a windowed store read legitimately materializes less than the total.
- `resolve_limit` treats `?limit=` as ABSENT (the default, 25), because TS reads the query
  through `paramOf` (`api.ts:482-488`), which trims and maps an empty value to `undefined`
  before `resolveLimit` sees it (`api-paging.ts:95`). A raw `Number('') === 0` refusal would be
  a Rust-only 400.
- A cursor token is decoded with `URL_SAFE_NO_PAD` after stripping any `=` the client re-added.
  A decode failure (bad symbols / bad length / non-UTF-8) answers `is not a cursor this server
  issued.`, matching the brief's "malformed" case; TS would fall through to the epoch check and
  answer `stale or foreign` instead. Both are 400 on `cursor`; the distinction is only which of
  the two contract sentences prints.
- The ordinal must be plain digits. TS accepts anything `Number()` coerces (`"1e3"`, `"+5"`);
  a token this server issued is always digits, so a coercion-form token is reported as
  stale/foreign rather than guessed.
- **`serde_json`'s `preserve_order` feature is not enabled** (the dependency list is fixed), so a
  `Value`-built page body enumerates keys alphabetically (`BTreeMap`) and
  `require_known_fields` reports the alphabetically-first unknown key. Struct-serialized
  responses keep their declared field order. JSON objects are unordered, so this changes only
  byte layout; a body with several unknown fields could name a different one than TS names, and
  no contract test pins that case.

### Event hub

- **`publish` REPORTS; `bump` advances.** This is the TS split verbatim
  (`api-events.ts:299-316`): the publisher owns its counters, so a write calls `hub.bump(..)`
  for every resource it moves and ONLY THEN `hub.publish(..)`, which states where each counter
  now stands and fans the change out. A route that bumped and published therefore moves a
  counter exactly once, and `PageMeta.revision` can never disagree with the
  `subscription_state` frame a listener sends. (The T1 port folded the advance into `publish`;
  that deviation is removed, and the T1 tests moved with it.)
- **`publish_with_ops` carries `ops` next to the payload** (`api-events.ts:120-121`
  `ops?: TurnDisplayOp[]`, the `display.ops` channel). The Rust field is always present
  (`HubEvent::ops: Vec<Value>`) and the wire skips it when empty, which is how TS spells an
  absent optional member; `publish` is the same call with an empty list. `Value` rather than a
  typed union because the display op model belongs to the display stage, and the hub only
  relays it.
- **`ResourceRef.id` and `RevisionRecord.id` always serialize**, as `id: null` for a host-wide
  kind (`api-events.ts:93-96` declares `id: string | null` on a closed object). The earlier
  `skip_serializing_if` printed nothing where TS prints `null`.
- The epoch is process-global (`events::process_epoch`, a `OnceLock`), because the contract's one
  comparison rule requires REST and the stream to print the same string
  (`api-events.ts:82-83`, `stream/mount.ts:304`). `EventHub::new()` uses it, so two hubs in one
  process share the epoch and keep separate counters (which is what a test wants).
- Epoch suffix is 12 lowercase **base36** characters: 6 random bytes, each rendered as 2 padded
  base36 digits, exactly like `randomEpochSuffix` (`api-events.ts:65-80`). Same length and same
  48 bits as before, and `uuid` (already a dependency) is the byte source because this crate
  declares no `rand`.
- Listener isolation uses `catch_unwind(AssertUnwindSafe(..))`. Under the release profile
  (`panic = "abort"`) a panicking listener still takes the process down; the isolation is debug/
  test behaviour, and it is documented at `events.rs::fan_out`.
- `HubEvent` carries `session_id`/`thread_id`/`turn_id` directly instead of TS's composite
  `target: {resource, id}` id (`api-events.ts:117`), so no stage has to split and re-join
  `session:turn` strings to route a frame. `baseline_link` still accepts the composite spelling
  for the child kinds, because that is the table's key format.

### Config

- `Invalid runtime settings: ` + each issue joined with `"; "`. The TS loader raises the FIRST bad
  value as a `ServerRuntimeError` (`config.ts:226`, `:232`, and `:246` for an execution mode); this
  port collects every problem so
  an operator fixes all of them in one pass. `format_server_runtime_issues` is the aggregator the
  brief asked for; there is no `config-validation.ts` / `formatServerRuntimeIssues` in the TS
  package today (verified by grep), so the message text of each individual issue is copied from
  `config.ts` verbatim and only the joining is new.
- A bad runtime/settings value surfaces as `ApiError::bad_request` (400) rather than a distinct
  deployment error type: `ApiError` is this crate's one refusal type, and the message keeps the
  variable name and range that made it a deployment error.
- **`HARNESS_IO_EXECUTION` accepts `inline` | `worker` only.** The brief listed `off` as well, but
  `parseIoExecutionMode` REUSES `parseThreadExecutionMode` (`config.ts:249-250`), so TS has no
  `off` spelling and the refusal message names both accepted words. Default is `inline`
  (`config.ts:118`, and `:124` for the io knob).
- **ACCEPTANCE is the parser's, SUPPORT is the runtime's (T9).** This loader accepts `worker` for both
  knobs, exactly like TS, because it is also the channel `GET /config` reports through and the config
  tests feed it explicit maps. What this BUILD provides is `inline` only, so
  `runtime::validate_supported_execution` refuses a `worker` deployment at runtime-construction time
  (400, naming the variable) and the standalone executable aborts before binding. Do not move the
  check into `load_server_config`: that would make a worker deployment unreportable and would change
  every config-loader test.
- `ServerConfig.max_retries` / `retry_delay_ms` / `request_timeout_ms` are Rust-side additions (the
  TS retry policy is an agent constructor option, not an environment). Defaults come from
  `core/agent.ts:175-176` (10 retries, 1000 ms base); `request_timeout_ms` defaults to **0 = no
  timeout**, because the TS transport sets none (`transport/openai.ts`). Env names:
  `HARNESS_MAX_RETRIES`, `HARNESS_RETRY_DELAY_MS`, `HARNESS_REQUEST_TIMEOUT_MS`.
- The provider URL is validated at load time (absolute, http/https, <=2048) even though TS only
  validates it when a provider call is built (`transport/models.ts:99-131`). Messages are copied
  from that function. The parser here is a small one (no `url` crate), so `localhost:8800/v1`
  - which `new URL` accepts as the scheme `localhost:` and then refuses for the protocol - is
  refused as "not an absolute URL" instead. Same status, same value named, different sentence.
- `apply_settings_patch` models the credential rule as the brief states it (moving `base_url` to a
  different provider clears the key unless the same patch issues one). In TS the state is split
  (`globalSettings.apiKey` + `credentialBaseURL`, `api.ts:1370-1446`) and the clearing happens
  lazily inside `mergeSettings`; a single `HarnessRuntimeSettings` pair cannot represent "key
  retained but out of scope", so the observable answer (the key a provider call would send) is
  identical.
- A `null` write to `api_key` is a **no-op** in `apply_settings_patch`, whereas TS restores the
  *boot* credential (`api.ts:1428-1431`). The Rust settings struct has one key slot, so the boot
  credential is what it already holds. `null` on `base_url`/`model` restores this crate's built-in
  default rather than the boot document's value, for the same reason. A later stage that persists
  a `defaults` block separately should pass those in explicitly.
- `merge_settings` (the per-session/discovery merge of `config.ts:408-449`) is ported alongside it,
  with the same caps and messages, because sessions and model discovery need the scoped-key rule
  too.

### Origin (URL reader only since 2026-12-11)

- The browser-origin POLICY is gone: `LOOPBACK_HOSTNAMES`, `PAGES_HOST_SUFFIX`,
  `check_rest_origin`, `check_stream_origin`, their 403 sentences and every gate test were deleted
  by the unrestricted-admission wave. Any Origin - foreign, LAN, `null`, malformed - is admitted.
  The listener's wildcard CORS layer (`server.rs`) is the only cross-origin statement left.
- `origin.rs` now owns only `parse_url` and `ParsedUrl`, shared by the provider validation and the
  models display URL. The behaviours below still matter to those callers.
- The host comparison normalizes a **default port away** and lowercases the host, which is what
  `new URL` does and what `config.ts:172-175` depends on for `isSameProvider`. IPv6 brackets are
  kept in the hostname (`[::1]`), matching `URL.hostname`.
- `ParsedUrl` must have a host (an absolute URL with an authority); `file:`/`data:`/relative text
  parse as `None`, which the provider rules treat as "not an absolute URL".

### Ids and labels

- Session/turn/request ids are UUID v4 lowercase. The TS host mints `session-<n>` / opaque turn
  ids, and no route parses an id back into parts, so one opaque accessor is enough.
- `host_thread_id(n)` = `thread-<n>` (`core/thread.ts:36`, `workers/lane-identity.ts:294`).
- `agent_code` ports `codeOf` (`agent-results.ts:177-192`): normalize to trimmed lowercase, keep
  ASCII LETTERS only, first + last, uppercase, `AG` fallback.
- The brief's `thread_label(sequence: u64)` has no agent argument, and the TS label is
  `<CODE><ordinal>` where the CODE comes from the agent id, so:
  `thread_label_for(agent, sequence)` is the real rule and `thread_label(sequence)` is the `AG`
  fallback spelling.

### Environment and paths

- `load_harness_environment` uses `dotenvy::from_path`, which does NOT override an existing process
  value (including an explicitly empty one) - the same precedence as dotenv's default
  (`environment.ts:23-27`). The parsed pairs are read a second time with `from_path_iter` so the
  merged map can be built without re-reading the file.
- `HarnessEnvironment` carries `path`/`loaded`/`error` only - never values - because the status is
  what a caller logs (`environment.ts:52-57`). The parsed values live in the private cache.
- `HARNESS_ENV_DEBUG=1` prints the resolved path and the result. TS is deliberately silent
  (`quiet: true`), so this is an opt-in escape hatch only, read from the PROCESS environment.
- A test points the loader at a fixture with `set_harness_environment_path` (the Rust form of
  `EnvironmentFileOptions.path`), and the fixture lives under the repo `Temp/typecrate-harness/`
  per the repo scratch rule.
- `package_root()` is `env!("CARGO_MANIFEST_DIR")` (absolute at compile time), which is the stronger
  answer to the same problem `package-root.ts` solves by walking to `package.json`: no bundle
  layout can disagree, and nothing depends on the cwd.
- `repo_root()` walks up to the nearest `package.json` that declares `"workspaces"` (the monorepo
  marker; a workspace member manifest does not have one) and falls back to three parents.
  *Corrected 2026-11-27:* the fallback said FOUR parents, which is wrong arithmetic - the package sits
  at `<repo>/packages/<scope>/<name>`, only three segments below the root, so four pops lands one level
  ABOVE it. Authority for three: the TS reference at the same depth, `packages/underload/service/server.ts:13`
  (`ROOT = path.join(__dirname, '..', '..', '..')`), and the sibling crate, which states the arithmetic
  out loud - `packages/typecrate/services/src/server/mod.rs:130-131` ("the repo root is `../../../` from
  the manifest and the data root is one level further up"), implemented `:141-143` and asserted `:636-638`.
  The count only matters when the walk-up finds nothing, which is exactly what CI does: the standalone
  `typecrate/harness` checkout has no ancestor declaring `workspaces`, so the fallback is the answer that
  runs, and four pops put `Temp/` scratch outside the checkout and read `tests/routes.rs` above
  `$GITHUB_WORKSPACE`. `default_database_root()` is untouched - it still joins one more `..`, so the dump
  root stays one above the repo root (four pops total, as `README.md:69` and the next bullet already say).
- `default_database_root()` = `<repo-root>/../temporary/dump` lexically normalized, i.e.
  `D:\Projects\typescript\temporary\dump` on this machine, matching
  `packages/underload/service/server.ts:25` and `default_database_root()` in `packages/typecrate/services/src/server/mod.rs` (decl `:119`).
  The directory is not created here.
  *Re-verified 2026-11-27:* the rule itself still matches - `packages/underload/service/server.ts:25`
  joins `('..', 'temporary', 'dump')`, and `provider-server.ts:80-84` repeats it behind
  `UNDERLOAD_DATABASE_ROOT` - but both line cites have moved: the services Rust default is now
  `src/server/mod.rs:139`. The machine-specific path above is a Windows observation, not part of the
  rule. The TypeScript HARNESS package contributes no default of its own ("no root means in-memory",
  `src/server/service.ts:327`); the root always arrives from its host.

### Crate / build

- Standalone `[workspace]` with `resolver = "3"`, no `members`, so the root `rust/crates` workspace
  is untouched (same trick `packages/typecrate/services/Cargo.toml:28-31` documents).
- `panic = "abort"` in `[profile.release]` mirrors the sibling crate; it is why the hub's listener
  isolation is documented as debug/test behaviour.
- `src/bin/server.rs` is a placeholder that exits 0. It exists because a declared `[[bin]]` target
  needs a compilable file today; the HTTP stage replaces it.
- `Cargo.lock` is generated by the first build and left uncommitted-by-choice for this stage (the
  sibling package commits `--locked`; this one does not yet, because the dependency graph is still
  being added to by the next stages).

---

## T2 - the persistent data plane (`persistence`, `journal`, `labels`, `ports`, `registry`, `agents`, `read`)

Same rule as above: every entry names the TypeScript source it came from, and every place the stage
brief and `persistence.ts` disagreed is recorded with the side that won and why.

### On-disk shape

> **Still the shape this crate writes - but "compatible with the TypeScript server" is no longer true.**
> `persistence::HARNESS_DATABASE_VERSION` is `1` and the document is still the single
> `harness/state.json` (`src/persistence.rs:70`/`:77`), so everything below is current for THIS crate.
> What has moved is the other side: the reference is at **v2** and never opens `state.json`
> (`packages/underload/harness/src/server/persistence.ts:223`, `:31-33`), and it neither shares the
> default root's meaning nor keeps this envelope for `agents.json` (its `readHarnessAgentRecords`
> requires a bare array, `:3570`). "Audit re-verification - 2026-11-27", item 4, and `README.md`
> Deviations item 18 carry the consequence - one root serves one runtime, and the reference's erase
> pass can destroy this crate's journals. A line cite into the reference's `persistence.ts` from before
> that split is stale on its own: the file is 3608 lines now.

- **`baseURL`, capital `URL`.** `rename_all = "camelCase"` would print `baseUrl`, which is NOT what
  TS writes (`persistence.ts:134-137`, `sessions.ts databaseRecord`), so `base_url` carries an
  explicit `#[serde(rename = "baseURL", alias = "baseUrl")]` on both settings records. The alias
  keeps a document that used the lowercase spelling readable.
- **Tolerance is per-record.** Every record has `#[serde(flatten)] extra: Map<String, Value>` and
  `#[serde(default)]` on every optional/collection field; NO record uses `deny_unknown_fields`.
  Required SCALARS (`id`, `harness`, `name`, `title`, the settings pair) deliberately have no
  default, so a missing one is a refusal naming the field rather than a silent empty string.
  Consequence a later stage must know: a `SessionTurn.events` element is a `contract::HarnessEvent`,
  which is a CLOSED union with no catch-all, so unknown keys INSIDE an event are dropped on a
  round trip. Everything around the events survives; the event payloads themselves are the
  contract's, and `contract.rs` is not this stage's file.
- **Field-level reasons come from `validate_document`, not serde.** `readTurn`/`readSessionRecord`/
  `readPresetRecord` report the offending PATH (`sessions[3].turns[1].threadLabel must be a
  conversation label such as "RR1".`), so the port walks the raw `Value` first (version gate, the
  two array gates, the credential refusals, the known-status gates, the queue join, the label
  grammar, the 64-entry steer bound, duplicate session ids), then decodes into the typed structs,
  then applies the TS normalizations (`title` trim/blank-absent, `deleted`/`sessionAgents`
  trim+dedupe, label uppercase). Serde's own wording only appears for a shape the raw pass did not
  model, wrapped in TS's `The harness database has an invalid shape or version: ` prefix.
- **Messages are TS's, statuses are the brief's.** The brief paraphrases (`state.json is missing or
  malformed.`, `Unsupported state.json version: {v}.`) and then says "read TS for the exact set",
  so the sentences are `persistence.ts`'s verbatim, prefixed with the absolute path the way
  `HarnessPersistence.load` does (`:1550-1574`), and the status is 400 for every malformed/version
  case (the brief's test contract). TS has no status on a persistence error at all - the dispatcher
  maps an unwrapped throw to 500 (`:311-324`) - so a route that must answer 500 for a corrupt
  database re-maps this 400; the message is the load-bearing part either way.
- **`agents.json` accepts both spellings.** The brief specifies a `{ version, records }` envelope,
  TS writes a bare ARRAY (`persistence.ts:1679`). `serialize_agent_records` writes the envelope;
  `parse_harness_agent_records` reads the envelope OR a bare array, so a database written by the TS
  server still loads and a future format change has a version to gate on. Duplicate-name and
  per-field refusals are TS's (`The harness agent overlay lists agent "x" more than once.`,
  `agents[i].guidelines[j] must not be blank.`).
- **Staging names follow their own target.** TS reuses the `state.json.` prefix for the overlay
  commit (`:1680-1683`), which works but makes an `agents.json` staging file look like an abandoned
  checkpoint. Here the prefix is the canonical file's own name, so the two commits can never
  collide and `state.json.<owner>.<seq>.tmp` still matches the brief.
- **The retry loop is the Windows half of `writeHarnessDatabaseFile`.** A rename onto a file a
  scanner still holds fails with `ERROR_SHARING_VIOLATION` (32) / `ERROR_LOCK_VIOLATION` (33), which
  std reports as `ErrorKind::Uncategorized`, so both the `ErrorKind`s (incl. `PermissionDenied`,
  `AlreadyExists`, `DirectoryNotEmpty`, `WouldBlock`, `TimedOut`, `ResourceBusy`) and the raw codes
  (Windows 5/32/33/145/183, POSIX 1/13/16/17/39/66) are retried, 8 times with a capped 0-160 ms
  backoff. Every attempt removes its staging file, and the staging file is created with
  `create_new`, so a stale name means "take the next sequence", never "append to a half-write".
  `File::sync_all` before the rename is the fsync, and the directory is fsynced where the platform
  can open one (Windows cannot, so that half is best-effort - the same boundary `:1436-1439` states).
- **`repair_interrupted_tool_calls` fixes TURN rows; `repair_interrupted_snapshot` fixes
  transcripts.** The two functions in TS are different: `persistence.ts:1334` (`repairInterruptedTool
  Calls`) repairs the `core` snapshot's agent/thread transcripts, and `sessions.ts:3007-3013`
  closes the server's in-flight turn rows. The brief names the first function for the second job, so
  BOTH are ported: `repair_interrupted_tool_calls(&mut HarnessSessionRecord) -> usize` implements the
  brief's rules (running turn -> `error` + the session-level `INTERRUPTED_MESSAGE` sentence; one
  terminal `isError: true` + `outcome: cancelled` record per dangling call; an orphan result gets a
  synthetic id), and `repair_interrupted_snapshot(&mut Value) -> usize` is TS's transcript repair
  verbatim (`:1278-1330`), kept because the store stage needs it before `harness.restore()`.
- **`INTERRUPTED_TOOL_RESULT_TEXT` is the brief's sentence**, not TS's longer one
  (`persistence.ts:1273-1274`), and `interrupted_turn_message()` is TS's session-level sentence
  (`sessions.ts:704-705`). An orphan result keeps its recorded `content` (evidence is never trimmed,
  `:1263-1267`) and is marked failed/cancelled with the synthetic id `<turnId>:interrupted-result:
  <index>`. `kind: "interrupted_result"` has no wire home: `contract::HarnessEvent` is closed and
  carries no `kind`, so the marker is `INTERRUPTED_RESULT_KIND` + the id prefix
  (`interrupted_result_call_id`), which is what a later reader can test.

### Journal

> **Superseded - read fact 2 of the 2026-11-11 section instead.** The event line below is the brief's
> envelope, not what the writer emits today: the current line is the reference's
> `{type:"event", v:1, turnId, index, at, event}` (`journal_event_line`, `src/journal.rs:144-153`), the
> per-file `sequence` cursor is gone (`src/journal.rs:45-46`), and a journal written in the envelope
> described here is now REFUSED on read (`src/journal.rs:74-80`). The `{"type":"header", ...}` first
> line and the "accepts both spellings on scan" tolerance recorded below are the parts that survive -
> though "both spellings" today means the reference's two key ORDERINGS (the append order and the
> rewrite order, `src/journal.rs:15-33`), not this section's envelope, which is refused.

- **The event line is the brief's envelope, the header line is TS's.** `{"version":1,"sequence":N,
  "timestamp":<ms>,"event":{...}}` replaced TS's per-turn `{"type":"event","v":1,"turnId","index",
  "at"}` (`journal.ts:99-106`) because `read(from_sequence, limit)` needs a per-FILE cursor, and the
  header `{"type":"header","v":1,"sessionId","createdAt"}` is kept byte-identical (`:280`) so an
  empty journal is distinguishable from a stray file. `scan` ACCEPTS both event spellings, so a
  database written by the TS server replays (a TS record simply has no `sequence`, and the gap check
  treats that as unknown).
- **Tail policy.** A file not ending in a newline means the last line is a crash tail: the snapshot
  fold (`read`, `truncate_after`, `create`) drops it silently whether or not it parses - its
  completion is unproven - while an explicit read (`read_all_with_problems`) returns it when it
  parses and always reports `... (truncated tail)`. A corrupt or blank MIDDLE line, an unknown
  version, an event before the header, a header on a later line, and a sequence gap are always
  problems and never carry the tail flag (`:20-22`, `:358-363`).
- **Problems are strings, not `JournalProblem` structs.** The brief's channel is `Vec<String>`, so
  the four TS kinds are folded into `line <n>: <reason>` sentences, and the boolean `tail` is the
  ` (truncated tail)` suffix a caller can test.
- **`truncate_after(keep_count)` re-emits the kept records verbatim** (their own `timestamp` kept)
  and only renumbers the sequence; `rewrite(events)` is the fresh-timestamp form.
- **`remove()` retries the whole directory removal**, for the same sharing-violation reason as the
  checkpoint writer.

### Registry and agents

- **Definitions, not factories.** A TS `HarnessPreset` carries a `create` closure; the Rust
  `HarnessDescriptor` carries metadata only, with `template`/`live` retained as data so a scripted
  row restored from a TS document is not silently promoted to a live harness (`persistence.ts:107-
  110`). The scripted-upgrade prose rule is still ported (`registry.ts:1205-1217`), because it is a
  restore-path rule, not a factory rule.
- **The harness name pattern is TS's `^[A-Za-z][A-Za-z0-9_-]{0,63}$`**, not the brief's
  `^[a-z][a-z0-9_-]*$`: the refusal sentence the registry prints names a 64-character ceiling and
  both cases, and the message and the rule have to agree.
- **`demo`/`flaky` are not shipped** - as agents and as presets. *(SUPERSEDED 2026-11-27 on the counts,
  unchanged on the decision: `demo` and `flaky` are still absent, and the presets module says why -
  upstream deleted them, and a card a user picks has to be a configuration that runs a model. What has
  changed is that the catalogue is no longer six: `agents/profiles.rs::shipped_profiles()` returns
  EIGHT profiles and `registry/presets.rs::shipped_presets()` returns EIGHT cards (`general`, `instruct`,
  `research`, `workspace`, `reviewer`, `planner`, `debugger`, `chat`), so the "Known agents: ..." refusal
  prints the eight names the reference prints (`agents/profiles.rs:27`). The tool catalogue is a third
  table again: `tools/catalogue.rs::ENTRIES: [Entry; 36]`.)* The catalogue has six entries, so
  the "Known agents: ..." refusal lists six names instead of TS's eight, and a saved row that names a
  fixture is skipped on restore (a built-in row this build does not ship) instead of being created.
- **`get` is direct, `find`/`resolve` follow an alias** - the TS distinction at
  `registry.ts:1118`/`:1270` ("`PATCH/DELETE /harnesses/writer` must never rewrite `instruct`"), kept
  because the write routes need the direct form.
- **`cards()` has no hub, so `definition_revision` is 0.** The route stamps real counters through
  `cards_with(hub)` (or `card(name, hub)`), which is what `api.ts:1505-1508` does per page.
- **`environment_tools` are all advertised.** `descriptor.ts:69-95` filters them against the runtime
  tool catalogue, which this stage has no dependency on, so `registered_tools()` reports every
  declared environment tool and the catalogue stage narrows the list before building a card. With a
  configured host that is exactly what TS computes (`presets.test.ts:479-492`).
- **`from_records` is `restoreHarnessRegistry`**: tombstones first, then per-row replay with
  `presetRecordEquals` skipping (absent and empty maps are the same fact), the
  `LEGACY_PRESET_DEFINITIONS` refresh (ported verbatim, incl. its three entries), and executable
  fields replayed only for non-scripted rows. A user row is re-created through `create`, which means
  a saved row naming a RETIRED agent still fails with the 409 - TS's behaviour at `:865-875`.
- **`AgentCatalogue` is catalogue + overlay + projections in one owner** (`src/agents/index.ts` +
  `harnesses/agent-state.ts` + `api-reads.ts:1174-1222`). The subtle rules that had to survive the
  merge: an override equal to the shipped value is DROPPED (`agent-state.ts:274-290`), so
  `records()` stays a decision list; `retired` removes a profile from `selectable()`/`effective()`
  but never from `shipped()`/`names()`; `apply_records` SETS entries without clearing (the
  `createAgentState(initialRecords)` loop, `:166-177`).
- **Two 404 wordings, on purpose.** `delete` answers `Agent "x" is already retired.` (the `retire`
  rule, `:303-305`) while `update` answers `Agent "x" is retired; it is no longer part of the
  selectable catalogue.` (the `patch` rule, `:248-253`). The api route pre-checks both with
  `Unknown agent "x".` (`api.ts:1714`, `:1760`); a route that wants that wording for a retired id
  checks `effective()` itself, exactly as TS does.
- **`update` returns `referenced_by: []`** and `delete` returns `restored_by_restart: false`: the
  first is the registry's knowledge (`api.ts:1659-1663`), the second is the deployment's
  (`restored_by_restart: databaseRoot === undefined`, `:1783`).
- **The instruction ladder lives in `registry`** (`instruction_index` / `instruction_text`), matching
  where TS puts the composition (`instructionSummaryOf`/`instructionTextOf`) and where it puts the
  membership 404 (`api.ts:1647-1649`) - the membership refusal was pulled down into
  `instruction_text` so a non-HTTP caller cannot skip it. `chars` counts `chars().count()`; TS counts
  UTF-16 code units, which differ only for astral text.
- **Selectability has two gates** (`requireAgent`, `registry.ts:371-395` — the 400 at `:378-384`, the
  409 at `:386-392`): unknown id -> 400 listing
  the known names, retired id -> 409 - and a PATCH may keep a member the entry ALREADY selects
  (`:1128-1133`), which is what keeps a saved row restorable after a retirement.

### Read models and the hub

- **`read::provider_defaults` delegates to `config::provider_defaults`** (T1 already owned that
  rule), so the "is a credential present" test has one owner.
- **`/config`**: `runtime` is always present, `writable_fields` is exactly
  `["settings.base_url","settings.model","settings.api_key"]`, and `revision` is
  `hub.revision("config", None)` - read, not bumped. The route owns the advance (TS
  `api-events.ts:302-306`): bump `config`, publish, then call this builder, and the document it
  returns carries the revision the bump produced.
- **`ToolDetail.execution` / `SessionToolDetail.execution` are the closed `{scope, manual}`
  object** (`harness-api.ts:660-664`, `:1051-1054`, `:1038-1044`): `contract::ToolExecutionScope`
  is a struct over `ToolExecutionScopeKind` + `manual`, so the wire prints
  `{"execution":{"scope":"session_required","manual":false}}` and never the bare
  `"execution":"global"` string the T1 enum used to print. `read::execution_scope_of` fills both
  halves from the catalogue entry exactly like `toolDetailOf` (`api-reads.ts:1493-1505`):
  `session_bound` picks the scope, the entry's own `manual` flag is the second half (the TS
  `entry?.tool !== undefined`). The session surface states `scope` from the protected-tool test
  and `manual: true` (`api-reads.ts:900-905`), which the session/tool stage builds here.
- **`HarnessCard.subagents` is always serialized** (`harness-api.ts:428`): an empty array is the
  statement "this harness registers no `delegate`", so `skip_serializing_if` is off while
  `#[serde(default)]` stays for tolerant input.
- **`contract::SERVICE_NAME` is `noobscript-harness`** (`api.ts:1307`), i.e. the root document
  advertises the published service name, not this crate's. `api_root` (`/v1/harness`) and
  `api_version` (`v1`) are unchanged.
- **`_hub` on `tool_summary_of` / `agent_summary_of`**: TS takes no hub for either row (a page stamps
  the revision, `api.ts:1672-1675`); the parameter is kept for signature symmetry with the brief.
- **`serde_json`'s `preserve_order` is now ON.** The T1 note about alphabetically-ordered `Value`
  maps is obsolete: an unknown field now round-trips in the document's own key order, which is what
  makes the "no rewrites on a restart" guarantee testable, and `contract::require_known_fields` now
  reports the FIRST unknown key in document order like TS's `Object.keys` does.
- **`labels` re-uses `ids::agent_code`** and adds the grammar (`^[A-Z]{2}\d+$`), the ordinal rule
  (`RR0` is not a label), and `LabelAllocator` with `reserve` (an adopted label reserves its ordinal
  without minting a new one) and `seed` (never lowers a counter). `research` -> `RH`, not `RR`: the
  transcript label keys on the agent ID (`agent-results.ts:194-201`).

### Tests

- `tests/data_plane.rs`: 13 tests over the round trip, the read gate, the atomic commit, both
  repairs, the journal, the registry, the catalogue, the instruction ladder, and the config/tool/
  label projections. Fixtures live in `Temp/typecrate-harness/data-plane/<pid>-<n>-<test>/` and are
  removed on `Drop`, so a parallel `cargo test` cannot share a directory.
- `tests/foundation.rs`: 22 tests over the boot document, the wire spellings, cursors/limits/page
  slicing (including a known total), the config loader, the hub (bump ownership, report-only
  publish, ops fan-out, baseline links), the body validators, and the paths. (The origin-gate
  tests were deleted on 2026-12-11 with the gate itself; `origin.rs` is covered through the config
  and models URL rules.)

### T2.5 - foundation contract remediation (audit fixes, this stage)

Ten contract defects were fixed in the foundation files; the ones a later stage must not re-break:

1. `ToolDetail.execution` / `SessionToolDetail.execution` are `{scope, manual}` objects
   (`ToolExecutionScope` struct + `ToolExecutionScopeKind` enum).
2. `HarnessActionChoice::Option` serializes `optionId` (camelCase, recorded payload);
   `ActionChoiceInput` keeps the snake_case `option_id` (request wire type).
3. `paging::slice_page(entries, cursor, limit, total: Option<usize>)` honours a known total, and
   `resolve_limit` treats `?limit=` as absent.
4. `HarnessCard.subagents` always serializes.
5. `EventHub::publish` is report-only; callers `bump` first.
6. `HubEvent::ops` + `EventHub::publish_with_ops` carry the `display.ops` channel.
7. `LOOPBACK_HOSTNAMES` is TS's four hosts, and the stream gate allows `https://*.github.io`.
8. `ResourceRef.id` / `RevisionRecord.id` print `null` instead of being omitted.
9. `SERVICE_NAME` is `noobscript-harness`.
10. The epoch suffix is 12 base36 characters (`[0-9a-z]{12}`).

Still open for the later stages (deliberately NOT touched here): the WS frame models and the
stream scope tables, the three-channel `ProviderCredential` model in `config.rs` (the `/config`
handler stage decides), the journal line format, the registry name pattern, and the
`agents.json` envelope.

## T3 - the session store (`store/`: `mod`, `session`, `turns`, `commands`, `tools`, `transcript`, `threads`, `agents`, `actions`, `read`)

### What landed

`Store` (`pub type SessionStore = Store`) owns every session aggregate behind ONE
`std::sync::Mutex<StoreInner>`, with `EventHub` as the single revision/publish source.
`Store::open(config, settings, agents, runtime, executor, projector, registry, hub, task_host)`
loads the durable document once (`restore_all`) and never blocks on it.

The submit surface is `submit_task` (a slash line becomes a COMMAND turn, everything else the queue
path), and the queue path keeps TS's order exactly: attachments, empty/200k bounds, references, the
pending cap, steering, then the turn (`turns.rs:114-298`). `submit_command` settles a turn that is
TERMINAL before its own receipt returns: no lane, no pump, no model request, and the synthesized
`toolCall`/`tool` pair is what the record keeps (`turns.rs:305-565`).

Lanes are per conversation with a single-flight pump; the flag is taken synchronously under the guard
(`ThreadLane::pumping`, `spawn_pump`), the claim happens when a run starts (peek, never shift), and
`settle_turn` releases the slot, folds usage from the RECORDED events (an outcome tally loses to the
event fold when both exist), replaces the conversation's transcript from `TurnOutcome.messages`,
expires that conversation's unanswered action requests, and checkpoints before it publishes
(`turns.rs:688-1295`).

### Rules this stage re-proved

1. The mutex is never held across an `.await`; the only awaits are the executor, the action host and
   the journal's own fences.
2. Every mutation takes an undo point BEFORE it mutates (`durable_record()` / `snapshot_state()`) and
   rolls back on a failed write, so a 500 leaves the previous state readable.
3. Durability gates the receipt: a queued submit persists its backlog before the 202, and a command
   persists the turn before the first event. A terminal save is a CHECKPOINT, not a gate.
4. The credential never enters the document: `restore_session` sets `provider_key: None`, while
   `settings_provider()` (and `session_resource_of`'s `endpoint`) synthesize the deployment pair.

### Fixed while verifying (production, not test-only)

* `commands::dispatch` answered a bare `/help` with the usage card, so the command LIST was
  unreachable; `/help` now lists the registry and `/help <command>` still prints the card
  (`command-builtins.ts:20-34`, which is also what the registry's own description states).
* `transcript_page` minted `next_cursor` from the unfiltered total while serving filtered rows, so a
  role-filtered client looped forever on an empty tail; a page now ends unless it is exactly full
  (`api.ts:3605`).
* A transcript write bumped `transcript` under the BARE thread id while every transcript read
  addresses the composite `session:thread` key, and the paged read reported the SESSION counter. The
  write now bumps `transcript` and `transcript_messages` on the composite key (the two kinds TS bumps
  for one write, `api.ts:1176-1185`), and the page reports the `transcript_messages` figure.
  `Store::transcript_revision_of` therefore gained a `session_id` parameter - the only public store
  signature this stage changed.
* `create_session_tool` stamped the installed revision twice (the stamp embeds a random tail), so the
  receipt, the ledger row and the source route named three different revisions; one stamp is minted
  and reused.
* `create_thread` read only `ownerThreadId`; the contract's REST spelling is `owner_thread_id`
  (`contract::CreateSessionThreadRequest`), so both are accepted now.
* `delete_thread` removed only the named conversation, leaving its descendants pointing at a dead
  owner; the cascade is transitive now (`harness-api.ts:1447`'s `removed_descendants`).
* `delete_session_tool` reported `restored_inherited: true` whenever a session-local disable went
  away. TS states `false` unconditionally, because restoring an inherited baseline needs a second
  copy of the definition that the registration kernel does not keep (the T27 disclosure,
  `api.ts:3296-3306`).

### Deliberate simplifications (stated, not hidden)

* A created tool is a DECLARATION: it registers and enables, but this build cannot compile a body, so
  the source route is the only copy of the text and manual execution has nothing to run
  (`tools.rs:72 CREATED_TOOL_NOT_COMPILED`).
* `/websearch` and `/webfetch` answer with the tool-contract bridge note instead of running the
  agent-loop tool (`commands.rs:178-182`); the integrated runtime replaces the text in T7.
* `/task` addresses the STORE's task host, not a per-session board: the session argument is carried
  (`_state`) for the day the board becomes session-scoped, and `?thread=` narrowing on the task list
  is not implemented, so that filter answers empty.
* `Store::runtime_snapshot()` states the BUILT-IN deployment runtime with the session's provider trio
  substituted (no environment read inside a request), so `runtime_execution` is
  `DEFAULT_THREAD_EXECUTION` (`inline`) unless the operator changes it.
* Pump `JoinHandle`s are not retained: `shutting_down` plus each run's cancellation token are the
  cooperative stop, and a pump exits by itself once its lane is empty.

### Facts the transport (T4) must not rediscover

* Two "transcript revision" figures are live on purpose: the THREAD RECORD's counter is what an
  `if_revision` guard compares against (`transcript.rs:364-376`), the HUB's `transcript` counter is
  what the metadata read and the thread resource report, and the paged read reports
  `transcript_messages`. `put_transcript` moves all three except the record's own.
* `session_summary_of.thread_count` counts HOST conversations only (`api-reads.ts:175-177`), while
  `list_threads` pages the whole roster. An agent-origin row (a delegated child, or a `POST /threads`
  without `"origin": "host"`) is therefore in the roster but not in the count.
* A route that creates a conversation should pass `"origin": "host"`: the minted label continues the
  reserved per-agent-code ordinal (`labels.rs:165-186`), so an explicit `RH9` makes the next mint
  `RH10`.
* `pending_action_count` is the ENTRY count (`api-reads.ts:257` `pendingActions.size`), so an answered
  question keeps counting until it is pruned; the live list is `list_actions`'s `pending`.
* The settled history keeps the NEWEST `COMPLETED_TASK_LIMIT` (64) entries - `prune_actions` drops the
  OLDEST, mirroring `rememberCompletedAction`'s `shift()` (`sessions.ts:3738-3759`) - and
  `completed_actions(limit)` answers with the newest `limit`, oldest-first. Because the vector is
  capped AT 64, `ActionList::truncated` cannot be `settled > 64` (always false); it reads
  `SessionState::pruned_actions`, the running count of entries that fell out of the window.
* The action host mints its own `requestId` and REPLACES a submitted one (`types/index.ts:865`); the
  cap is ten LIVE waiting questions per SESSION (`sessions.ts:3604`, also the `actionRequest` batch
  ceiling, so a full 10-question call can park every entry) - all runs/turns share it. The resolved
  host-promise payload is the recorded `HarnessActionAnswer` verbatim, but the TOOL result is TS's
  model-facing projection: `{requestId, answeredBy, choice}` for the LEGACY single form (the option
  label/description resolved from the question, never `source`/`branchId`), and the compact
  `{answers:[{index, requestId, answeredBy, choice}]}` array for the batch form (`index` 1-based
  and FIRST, matching TS's literal key order; descriptions omitted). That batch result is delivered against the action-batch budget (320 KiB of model payload, C3)
  because ten 4,000-character custom answers exceed the ordinary 32 KiB per-result cap. A FAILED
  batch keeps TS's sentence (D9): the LOWEST failed input index is named 1-based
  (`actionRequest owner handler failed for question N of M: <message>`), other failures follow as
  ` Other questions also failed: questions[a], questions[b].` (0-based here), and the answers that
  settled ride in the same compact document inside TS's obtained-answer note, capped at the
  ordinary 32 KiB failure envelope (`failed_outcome`) with an explicit omission marker. A
  single-form rejection is `actionRequest owner handler failed: <message>`. Sibling CANCELLATION
  is the one deliberate difference: TS aborts the batch through its `AbortSignal`, while
  `ActionHost` deliberately has no cancellation and the store owns one pending entry per question,
  so every Rust future is awaited and every failure reported afterwards - reported parity, not
  cancellation parity. A custom
  answer is capped at 4,000 UTF-16 code units on BOTH answer doors (`src/action_wire.rs`
  `ACTION_CUSTOM_TEXT_MAX`), so an oversized answer is a 400 instead of a batch document the
  budget must refuse whole. The batch is the only way to have more than one live owner question per
  run on this build's sequentially executed turn loop. The reserved CALL-LEVEL `async` boolean is
  accepted and stripped before the exact-key validator (TS accepts it on `actionRequest`), but this
  crate has no background tool-call mode, so the switch is ignored and the call always runs inline;
  a non-boolean is a readable type refusal, and every other undeclared key stays rejected. The
  strict question validator (`src/action_wire.rs`) is shared by the model tool path, the host seam
  and the answer route, so those three cannot drift. Every bounded text description in the
  catalogue mirror states UTF-16 code units ("one astral character such as an emoji counts as 2"),
  matching that runtime count rather than a JSON Schema `maxLength` code-point count (D4; the
  4000/120/500/32 limits themselves are unchanged).
* `reset_session` refuses with its own sentence while a run or a backlog exists; the shared busy
  sentence is used by exactly two verbs (`agents.rs:174`, `threads.rs:376`), and a declarative PATCH
  lands during a run. `delete_thread` states the specific "still has live work" refusal first.
* `initialize` does not start a lane pump: the restored backlog waits for the next submit or the next
  free slot in that lane to claim it (`sessions.ts:6461-6495` starts a pump on submit, not on open).
  It IS durable, though - `record.queue` is the union of the legacy array and every lane's queue, in
  turn-index order, and `restore_session` re-homes each row into its own lane exactly as TS's F1
  distribution does (`write_core_into`'s backlog fold and the lane split in `restore_session`, both in `src/store/mod.rs`). T3 shipped this as the
  LEGACY array only, which made a per-lane backlog memory-only; T7a closed that simplification.

### Tests

`tests/store.rs` - 22 tests driving the public store surface over the real registry, catalogue and
hub with scripted `TurnExecutor` / `ToolRuntime` / `ProjectorFactory` doubles: create/read/list with
paging end-of-collection rules, every 404/400 refusal sentence, the full submit→receipt→pump→done
fold (event list, `eventTimes` parallelism, usage fold, transcript replacement, journal lines and
sequences), failure and banner clearing, lane FIFO with a durable clip backlog, per-conversation
concurrency via a rendezvous, steering (including the `null` vs absent `threadId` deviation),
cancel/reset/delete, the 100-task pending cap, the attachment matrix (415 table, 415 signature, 413
bytes, 400 marker/count/duplicate), transcripts (paged, metadata, document, raw-accepted placeholder,
`if_revision` 409 naming both figures), command turns and the command registry, the action
lifecycle (park → list → refuse malformed → answer → conflict on re-answer → cap → expiry), the
session toolbox, conversations with label reservation and descendant cascade, and the
`StreamExists` truth table. `tests/store_restore.rs` - 4 tests over a second `Store::open` on the same
root: full session/turn/transcript/label/journal restore, the durable-backlog gap above, the
interrupted-run repair written into the document by hand, and the credential rule.
Fixtures live under `Temp/typecrate-harness/{store,store-restore}/<pid>-<test>/` and are removed on
`Drop`.

## T4 - the runtime (`tools/`: `catalogue`, `result`, `files`, `command`, `syntax`, `text`, `web`, `mod`; `transport`, `turn`, `projector`)

### What landed

`src/tools/` is the catalogue AND the executable half of it: `catalogue.rs` (506 lines, generated),
`result.rs` (725 - the model result budget, the `__toolUi`/`__toolMedia` unwrap, and the three
outcome builders), `files.rs` (2 269 - `read`/`write`/`edit`/`fileList`/`glob`/`grep`), `command.rs`
(335 - `shell`/`gitDiff` through the platform shell), `syntax.rs` (294), `text.rs` (439 - the five
app tools), `web.rs` (818 - `fetch`/`search`/`download`), `mod.rs` (1 045 - `ToolRegistry`, the one
dispatch path, and the two discovery tools). `src/transport.rs` (1 090) is the OpenAI-compatible
client and the SSE fold; `src/turn.rs` (727) is `runAgentCore` plus `core/agent.ts`'s retry policy;
`src/projector.rs` (2 048) is `server/turn-projector.ts`'s display fold. `Cargo.toml` gained exactly
one build fact: tokio's `process` feature, because `shell`/`gitDiff` spawn the platform shell and a
blocking `std::process` would park the turn's task while a build runs.

### The catalogue is generated, not typed

`catalogue.rs` is written by `Temp/typecrate-harness/t4/generate-catalogue.ts` from
`packages/underload/harness/src/engine/core/tool-manifest.ts` (the AST scan of
`src/tools/**/*.tool.ts`; that is where the manifest sits since the upstream engine split of
2026-11-21, and it is `src/core/tool-manifest.ts` in every reference written before that date)
plus the `metadata` literals of `src/server/tools/shared/*.tool.ts`. Regenerate instead of editing: a
hand-copied description or schema drifts silently, and `/tools` is a document the model quotes back —
except that generator is not a checked-in artifact, so the table is HAND-MIRRORED row by row against
the TypeScript bytes, and every wave that does it gets a dated note below.
45 rows in `GET /tools` order (core, presets, app tools, then `search`/`fetch`), never sorted by
name. They are the TypeScript inventory minus one name: TS has **46** distinct tool rows (the 41 in
`tool-manifest.ts` plus the five `server/tools/shared` literals; RE-COUNTED on 2026-12-20 —
`knowledge` and `sleep` joined the manifest on 2026-11-27 and the seven browser/canvas rows
(`screenshot`, `browser`, `userClick`, `userType`, `canvas`, `userDraw`, `userView`) on
2026-11-28/29/30, and the R2 re-sync of 2026-12-20 ported all nine as catalogued-only rows), and
the reference's own `/tools` page composition was last counted 2026-11-14 (`createCoreToolEntries()`
15 + `createToolCatalogue()` 17 = 32, joined at `api.ts:1050-1051`) and is not re-run here — only
the reference build can count it. This table carries those 46 minus `threadDelete`, and withholds
four by name, so its surfaces answer **41** LISTED rows — pinned by
`tests/tools.rs::the_catalogue_lists_every_group_in_the_published_order`, and by the gateway pin at
`packages/typecrate/services/tests/harness_gateway.rs:626-670`, which reads **41** as of this
change — that pin moved with the re-sync (its own comment says a harness-side row moves the
number) and its suite passes.
The deviations from the TS table are stated in the generated header, and the two that matter for a
diff are: TS withholds FIVE runtime rows from `/tools` — `toolCancel`, `threadDelete`, `threadSend`,
`threadRead`, `threadList` (each row's `listed: false` line on the current TypeScript tree; the
numbers before 2026-11-27 pointed at the pre-split `src/core/tool-manifest.ts`) — while `search`/`fetch`
carry the same flag yet stay listed because the server appends them through their own factories, and
the `listed: false` on the 10 preset rows is a GROUP rule the server does not apply; here the four
withheld names are `catalogue::UNLISTED` (`const UNLISTED: [&str; 4]`, `catalogue.rs:750`). The fifth withheld name,
`threadDelete`, is the only name-level difference between the two tables, and it is NOT restated
here: `README.md`'s "Tool catalogue" parity row (`README.md:223`) is the one place this crate states
what it does with that name and why keeping it unported is an open port-owner decision.
`search`/`fetch` rows follow the SERVER's "not session-bound" reading rather than the descriptor
table's. `execution` is `{scope: session_required | global, manual: true}` per the stage contract;
TS spells the session scope `session_only`, which is the same gate under the contract's enum.
`testFlaky` (the example harness) is not part of the shared catalogue and is not listed.

### Dated 2026-12-20: R2 catalogue re-sync (nine rows) and R3 restore auto-seed

**R2 — the catalogue re-sync.** `ENTRIES` went from `[Entry; 36]` to `[Entry; 45]`: the nine rows
the 2026-11-27 mirror lacked were copied byte-for-byte off the CURRENT
`packages/underload/harness/src/engine/core/tool-manifest.ts` — `knowledge` (order 95), `sleep`
(145), `screenshot` (255), `browser` (256), `userClick` (257), `userType` (258), `canvas` (259),
`userDraw` (260) and `userView` (261) — each slotted at its manifest `order` inside the Core block,
so the published order stays "never sorted by name". None of the nine EXECUTES here (the browser
sessions, the retained canvas scenes, the knowledge store and the run-waking timer are all unported
runtimes): all nine joined `src/tools/mod.rs`'s `MISSING_CAPABILITY`, which is now 23 names, so each
registers `Absent` — never seeded, never declared, `is_declared_with` false, and the LISTED rows
carry the identical refusal sentence `dispatch` answers with. `tests/tools.rs`'s catalogue test pins
the whole 41-name listed order, the new rows' group/visibility/tags and the enlarged
missing-capability hint set; `tests/http_host.rs` pins the 41-row page. `threadDelete` stays
unported (the port-owner decision) and `testFlaky` stays excluded. The reference-side factory counts
in `README.md`'s parity row remain the 2026-11-14 measurement; the cross-package gateway pin
(`packages/typecrate/services/tests/harness_gateway.rs`) was updated to the 41 LISTED rows as part
of this change, and its `harness_gateway` suite passes.

**R3 — restore auto-seed.** `restore_session` (`src/store/mod.rs`) now runs the create/reset
full-toolbox seed as a UNION after its prune pass: the persisted enabled order keeps its leading
slots and every live seeded name the record never mentioned is appended after it, trimmed from the
END at `MAX_ENABLED_TOOLS`. A tool that became live after a document was written is therefore
enabled in every session restored from it — the record's silence no longer hides a live tool. The
seed itself carries every gate: withheld names, the deployment deny list, `Absent` rows, unconfigured
environment rows (`search` keyless, `fetch` off) and denied created tools are all skipped, and
`sync_created_enabled` re-derives the created mirrors after the append. `tests/discovery.rs` pins
both halves: `a_restore_seeds_live_tools_the_persisted_record_never_named` (union order and the call
axis) and `a_restore_seed_honors_withheld_denied_absent_and_unconfigured_names` (the gates), and the
three pre-existing prune-only restore tests were re-pinned to the union outcome.

### Dated 2026-11-15: four rows were hand-edited, and they now describe behaviour this crate lacks

The TypeScript package shipped IT19 R1-R5 on 2026-11-15 (recorded in upstream
issue 0036, now closed):
a cancelled run bound to a conversation KEEPS its committed turns and only a tool call left without
an answer is closed with a synthesized interrupted result; `threadDelete` MARKS a conversation
`inactive` (+ `inactiveAt`) instead of destroying it; a stopped record carries `stopReason` as its
CAUSE; and an agent send now has THREE receipts - `queued` (steering), `started` (continue) and
`resumed` (continue a run that was cut short). Four catalogue rows here were re-worded to keep the
prose mirror true: `agentResult`, `delegate`, `threadSend` (description AND `parameters_json`), and
`threadList`. PROSE ONLY - no row added or removed, and the pinned shape is unchanged
(`ENTRIES: [Entry; 36]` at `catalogue.rs:103`, `const UNLISTED: [&str; 4]` at `:563`, 36 `name:`
rows, 32 LISTED at the gateway). The edit was HAND-WRITTEN because the generator the section above
names (`Temp/typecrate-harness/t4/generate-catalogue.ts`) is not a checked-in artifact, so
regeneration is not an available route (the same fact issue 0035 records).

**What this crate still does NOT model, stated so nobody reads the rows as a spec of this runtime:**

- The rollback rule is still the opposite one. `src/turn.rs:30-34` declares that "a run that does
  not succeed leaves the transcript exactly as it found it", and both terminal arms honour it by
  returning `messages: run.original.clone()` (`src/turn.rs:253` cancelled, `:275` failed); the store replaces
  the conversation's messages on that contract (`src/store/turns.rs:1189-1194`, where an empty
  vector means "the executor changed nothing"). Both arms also carry `stop_reason: None`, so the
  cause the TypeScript side now stamps has no field to land in here. TypeScript now retains for a
  thread-bound run and splices only for a branch; this crate splices for both.
- There is no `inactive` / `inactiveAt` on a thread record and no thread-level `stopReason`. The
  lifecycle union is `running` / `stopped` / `paused` / `idle` (`src/contract.rs:362-373`, the R7
  widening), and both readers fold anything unknown to `idle` (`src/store/read.rs:1320-1327`
  `parse_lifecycle`, `src/api/threads.rs:326-330` `thread_lifecycle_of`), so a soft-deleted
  conversation and a stop-with-cause have nowhere to live yet.
- The interrupted-result vocabulary exists ONLY on the restore side: `INTERRUPTED_TOOL_RESULT_TEXT`
  (`src/persistence.rs:86-90`) and the recovery pass that closes dangling calls
  (`:2104-2127`). Nothing synthesizes it when a turn is cut short in a live run, because a live run
  discards its tail instead.

So the four rows are a TypeScript-parity document, not a description of the Rust runtime, and
closing the gap is a behaviour port (retention + `stopReason` + the soft delete + the third
receipt), not another wording change. **Verification limit, stated plainly: `cargo` was not run in
that session**, so the edit is text-verified only - the string literals were re-parsed to confirm
every `description:` / `parameters_json:` value still terminates where it should and the counts
above did not move, and no Rust test pins description text anyway
(`packages/typecrate/services/tests/harness_gateway.rs:626` pins names and counts).

### Dated 2026-11-27, first pass: seven rows re-mirrored; the fork gained a write door and `agentResult` a second answer

The TypeScript package's week of fix waves (upstream `src/engine/core/tool-manifest.ts`, the copy
at `src/core/tool-manifest.ts` on `1eb612a` 2026-11-19 diffed against `e66bce8` 2026-11-27 — the
path itself changed in the 2026-11-21 engine split) moved the manifest text of SEVEN names that have
rows here. Every one of them was re-copied byte-for-byte, which is why the rows also absorbed the
older drift they were carrying. The numbers are the DECODED text length of the Rust row before the
sync, then of the TypeScript row it now matches byte for byte — SUPERSEDED IN PART the same day: the
wave became EIGHT rows when another lane re-mirrored `threadRead`, and two of the rows below moved
again under the correction wave. The live state is the second-pass note that follows; this section
stays as the record of what the first pass changed:

| Row | description | `parameters_json` | tags |
| --- | --- | --- | --- |
| `agentManage` | 1 314 → 2 510 chars | unchanged (the row takes no arguments) | `subagent` → `rank` |
| `agentResult` | 3 110 → 5 356 | 899 → 1 540 (new `message` argument + the `offsetClamped` prose) | `subagent` → `rank` |
| `delegate` | 2 697 → 3 131 | 3 538 → 3 767 | `subagent` → `rank` |
| `threadFork` | 2 226 → 2 890 | 1 641 → 2 393 (new `allowFamilyWrites`) | — |
| `toolCancel` | 1 208 → 1 535 | 208 → 380 (a branch id names the call) | — |
| `threadSend` | 3 403 → 4 466 | 862 → 1 526 (a running branch is addressable) | — |
| `threadList` | 3 223 → 4 736 | unchanged | — |

What the new prose actually says, in one line each: `threadFork` is ISOLATED by default — inside a
branch run `threadSend`, `delegate` and `threadDelete` are refused unless the fork passed
`allowFamilyWrites: true`, and the READ doors are never gated; `delegate` refuses the same thing from
the other side; `toolCancel` accepts a background fork's `branch-N` id as well as its `callId` and the
receipt then echoes `branchId`/`invocationId`/`threadId`; `threadSend` separates `resumed` (status
"stopped" AND a continuable `stopReason`) from `started`, and withholds its redirect `note` when the
default conversation addressed IS the calling run; `agentResult` names WHICH message the answer was
(`answerMessageIndex`), lists up to 4 `answerCandidates`, and `message` pages one of them through the
same offset/limit machinery; `agentManage` splits ring-wide from per-agent result counts
(`hiddenResults`); `threadList` now spells out the two writing doors' lineage gates and why
`ownerThreadId` is absent for both kinds of top-level thread.

**The `subagent` → `rank` tag swap is pre-existing drift this sync absorbed**, not this wave's change:
the rename happened upstream before 2026-11-19. It is stated because `tags` feed `toolRequest`'s
capability search, and no test pins these three rows' tags (`tests/tools.rs:378-383` pins only
`timeNow`, `grep` and `shell`).

**Confirmed, not synced: `threadDelete` still has no row here.** The row moved upstream too
(description +339, `parameters_json` +206 — the pointer-loss warning and `removedInvocationIds`), but
this crate never ported the tool: no `Entry`, no `UNLISTED` member, no `dispatch` arm
(`catalogue.rs:34-52`, `src/tools/mod.rs`'s dispatch), so there was nothing to rewrite and the fifth
withheld name stays exactly five.

**Left alone on purpose — `threadRead` SUPERSEDED the same day, the rest still stands:** at this pass
`threadRead`'s TS text had NOT moved in the window (the 2026-11-19 and 2026-11-27 trees are identical
for that row), so its standing drift (description 3 264 vs 3 630, `parameters_json` 3 462 vs 3 718)
was reported rather than touched. Another lane has since re-mirrored it and its TypeScript text moved
again, so `threadRead` is byte-exact now (3 879 / 3 845 both sides) and the lagging set is FIFTEEN
rows — the list below without it: `toolRequest`, `toolList`, `toolManage`, `toolCreate`, `records`,
`tasks`, `profiles`, `chapters`, `locations`, `read`, `write`, `edit`, `files`, `glob`, `grep` (16 of
the 36 rows as counted at this pass, `search`/`fetch` excluded — their `sessionBound` difference is
the documented SERVER reading in `catalogue.rs`'s header, not drift). The next wave that touches one
of those tools should re-mirror that whole row, which is what this wave did for its seven.

**`threadList` is the wave's one judgement call.** It sits in the "check whether it moved" list rather
than the "sync it" list, and its TypeScript text DID move in this same window (+1 513 chars — the
`actOn` lineage-gate rules and the `ownerThreadId` absence rule, the same thread-runtime wave that
rewrote `threadSend` and `threadDelete`), so it was re-mirrored along with the six. Its
`parameters_json` did not move and is untouched.

**Nothing else moved, and the pins held.** `ENTRIES` stays `[Entry; 36]` (`catalogue.rs:115`),
`UNLISTED` stays `[&str; 4]` (`:575`), `MISSING_CAPABILITY` stays `[(&str, &str); 15]`
(`src/tools/mod.rs:78`), and the gateway still sees 32 LISTED rows and the same four withheld names.
No test pins a catalogue DESCRIPTION — `tests/tools.rs:437-438` and `:1702` compare a row's description
with the descriptor that was built FROM that row, so they follow any wording change automatically —
and no fixture was touched: the two files that contain fork/delegation prose
(`tests/fixtures/journal-cases/ts-reader-observations.json`,
`tests/fixtures/lane-compaction/durable/state.json`) are RECORDED TypeScript documents the journal
and restore tests compare byte-for-byte, and rewriting them would falsify the record. Unlike the
2026-11-15 note, `cargo` WAS run here, from `packages/typecrate/harness`, after the last
edit: `cargo fmt -- --check` (clean), `cargo check --all-targets` (0 warnings),
`cargo clippy --all-targets -- -D warnings` (clean) and `cargo test --no-fail-fast` —
**561 passed / 0 failed across 23 targets**, `tests/tools.rs` among them (25 tests, the catalogue
order/visibility/tag/withheld-name pins) — plus
`cargo test --manifest-path ../services/Cargo.toml --test harness_gateway`, 8 passed / 0 failed,
which is the cross-package half of the pin (32 LISTED rows, the four withheld names). The wording
mirror is also recorded in `README.md`'s "Tool catalogue" parity row and in `docs/parity.md`'s
"Not ported, and not claimed" table.

**The standing caveat is unchanged.** These rows describe the TypeScript contract; this runtime still
refuses all seven of them with the `MISSING_CAPABILITY` sentence, so closing the gap remains a
behaviour port (the branch runtime, the thread runtime, the delegation runtime and the result ring),
not another wording change. The one behavioural *surface* the mirror does move is advertised metadata:
`GET /tools/{threadFork}` and `/agentResult` now publish the two new arguments, which is exactly what
the reference's model is offered.

**Follow-up this wave deliberately did not do:** the pre-split line numbers still sit in
`src/ports.rs:153`, `src/tools/mod.rs:394, 408, 942-943, 1070` and `tests/tools.rs:202-212`
(`tool-manifest.ts:1446, 2219, 2265, 2379, 2410` → `1875, 2650, 2696, 2810, 2841`), and this crate has
no row at all for the manifest's two newest names, `knowledge` and `sleep`.

### Dated 2026-11-27, second pass: the correction wave re-touched two rows and `threadRead` joined

The TypeScript working copy moved AGAIN after the first pass, in three places, and the live state of
this table now measures EIGHT mirrored rows rather than seven:

- **`agentManage`** `description:` +339 chars (2 510 → 2 849). A completed row now advertises
  `answerMessageIndex` beside its preview — the position, in that run's own transcript, of the message
  the preview came from, which `threadRead` takes as its `message` argument — while the candidate list
  itself stays an `agentResult` fact. Measured side effect, because it is the upstream watch item:
  that sentence put the FIRST occurrences of the substring `thread` in this SEARCHABLE description
  (offsets 793 and 849; the pre-correction text carried none at all). Nothing here changes observably
  as a result — `toolRequest` selects on names and tags, never on description substrings, and the row
  is one of the 15 `MISSING_CAPABILITY` refusals anyway.
- **`threadSend`** `parameters_json:` +2 chars (1 526 → 1 528): the `thread` argument's stopped-row
  sentence regained its separator — "a turn-cap, a timeout, a parent that closed **-** answers
  `started`". The row's `description:` was already byte-identical, so only the schema line moved. For
  the record: the restored character is an ASCII hyphen inside that schema string, not an em dash —
  the prose elsewhere in the same row does use em dashes, which is why the two are easy to confuse.
- **`threadRead`** joined the mirrored set: another lane re-mirrored it between the two passes, and the
  TypeScript side moved again across that same interval (description +249 to 3 879 chars,
  `parameters_json` +127 to 3 845). This pass re-derived that from the manifest rather than trusting
  it, and the row measures byte-exact on both fields.

The eight mirrored rows, measured against the current TypeScript working copy (decoded chars,
`description` then `parameters_json`, Rust side / TypeScript side):

| Row | description | `parameters_json` |
| --- | --- | --- |
| `agentManage` | 2 849 / 2 849 | 62 / 62 |
| `agentResult` | 5 356 / 5 356 | 1 540 / 1 540 |
| `delegate` | 3 131 / 3 131 | 3 767 / 3 767 |
| `threadFork` | 2 890 / 2 890 | 2 393 / 2 393 |
| `toolCancel` | 1 535 / 1 535 | 380 / 380 |
| `threadSend` | 4 466 / 4 466 | 1 528 / 1 528 |
| `threadRead` | 3 879 / 3 879 | 3 845 / 3 845 |
| `threadList` | 4 736 / 4 736 | 62 / 62 |

`agentResult`, `delegate`, `threadFork`, `toolCancel` and `threadList` did not move under the
correction wave and are unchanged at their first-pass values.

**The whole table, measured the same way (31 rows with a manifest row to compare against):** SIXTEEN
match the manifest on `description`, `parameters_json` and `tags` — the eight above plus `toolRegistry`,
`actionRequest`, `syntax`, `shell`, `gitDiff`, `download`, `search`, `fetch` — and FIFTEEN still lag on
text, all of them pre-existing drift no lane in this wave touched: `toolRequest`, `toolList`,
`toolManage`, `toolCreate`, `records`, `tasks`, `profiles`, `chapters`, `locations`, `read`, `write`,
`edit`, `files`, `glob`, `grep`. The five app rows (`timeNow`, `textCount`, `diceRoll`, `noteSearch`,
`textSummarize`) have no manifest row to compare — they come from the `server/tools/shared` `metadata`
literals. The honest breakdown: `search` and `fetch` sit in the SIXTEEN on those three fields only, and
a checker that also compares `sessionBound` literally reports 14/17 — the two extra rows are exactly
those two, and their difference is the documented reading of the TS SERVER (their rows are not
session-bound on the server, `catalogue.rs`'s DEVIATIONS header), not drift and not something a mirror
pass should silently "fix".

**Method and verification, this pass.** The mirror is still done and proved by DECODE-BACK: the TS row
is parsed out of the manifest, re-embedded with the file's own escaping (`".."` with `\\` and `\"`
only; `r#"…"#,` verbatim JSON, and the tool refuses a payload containing the `"#` terminator), then the
Rust file is parsed back and every field compared to the manifest (scratch tooling in
`Temp/typecrate-harness/f3/`: `extract_ts.py`, `verify.py`, `apply_r2.py`). Two lines changed, nothing
else. `ENTRIES` stays `[Entry; 36]`, `UNLISTED` stays `[&str; 4]`, `MISSING_CAPABILITY` stays
`[(&str, &str); 15]`, and the gateway pin still measures 32 LISTED rows and the same four withheld
names. From `packages/typecrate/harness` after the last edit: `cargo fmt -- --check` exits 0 with no
reformat needed, `cargo clippy --all-targets -- -D warnings` is clean, `cargo test --no-fail-fast` is
**561 passed / 0 failed across the 23 targets** (`tests/tools.rs` among them, 25 passed — the catalogue
order/visibility/tag/withheld-name pins, including the self-referential description comparisons), and
`cargo test --manifest-path ../services/Cargo.toml --test harness_gateway` is 8 passed / 0 failed, which
is the cross-package half of the pin (32 LISTED rows, the four withheld names).

**The caveat is now the crate's standing one, and it is not softer than before.** These rows describe
the TypeScript contract. All eight of them remain `MISSING_CAPABILITY` refusals in this runtime: the
branch runtime, the thread runtime, the delegation runtime and the agent-result ring are unported, so
closing the gap is a behaviour port, not another wording change. What the mirror does move is
advertised metadata — the schemas `GET /tools` and `GET /tools/{name}` publish are the ones the
reference's model is offered, which is the point of keeping them byte-exact.

**One follow-up this pass measured and deliberately did NOT chase.** The prose cites `catalogue.rs` line
numbers that another lane's Rust edits have already moved: `ENTRIES` is at `src/tools/catalogue.rs:119`
(cited as `:115` in `README.md`'s tool-catalogue row and at `knowledge.md:825`), `UNLISTED` is at
`src/tools/catalogue.rs:579` (cited as `:575` in the same row and at `knowledge.md:711`), and
`MISSING_CAPABILITY` is at `src/tools/mod.rs:78` (cited as `:103` in `README.md`'s `delegate` row). They
were left alone on purpose: with several lanes editing this crate at once, a number corrected now moves
again before the pass ends, whereas the ARRAYS are pinned by size (`[Entry; 36]`, `[&str; 4]`,
`[(&str, &str); 15]`) and by `tests/tools.rs`, so the counts above are the load-bearing claim and the
offsets are decoration. The pre-split `tool-manifest.ts:` references listed in the first pass's follow-up
belong to the same sweep.

### Executable here, catalogued only

22 of the 36 rows run: the six file tools, `shell`, `gitDiff`, `syntax`, `toolList`, `toolRequest`,
`toolManage` (its four READ operations; its three mutations refuse - see the T13 section at the end
of this file), `fetch`, `search`, `download`, `tasks` (through the session's task host),
`actionRequest` (through the action host), and the five app tools. The other 14 are the
runtime-compiler, record-store and thread family
(`toolRegistry`, `toolCreate`, `records`, `profiles`, `chapters`, `locations`,
`agentManage`, `agentResult`, `delegate`, `threadFork`, `toolCancel`, `threadSend`, `threadRead`,
`threadList`): each one mutates or reads live per-session state that the `ToolRuntime` seam does not
reach. They answer `Tool "{name}" failed: this server does not support {capability}, so "{name}"
cannot run here. The capability is on the port list; use the tools that are executable to make
progress.` - a well-formed FAILED outcome with a measured span, never a panic and never a fake
success. `MISSING_CAPABILITY` (`mod.rs:78`) is the list and the capability text in one table.

### Fixed while verifying (production, not test-only)

The integration tests were written against the TS tool bodies (`src/tools/**/*.tool.ts`), not against
the Rust output, and that found eight real divergences. All are fixed; the list is here because each
one is a rule a later stage might otherwise re-break:

* `turn.rs` seeded its request history from `Vec::new()`, so every turn answered as if it were the
  first and the transcript it returned dropped the conversation the store had handed in. `TurnInput`
  IS the conversation; the prompt is appended to it (`run_turn`, and `tests/turn.rs::a_recorded_transcript_continues_the_conversation`).
* `projector.rs` and `turn.rs` each re-derived `add_usage` with a two-arm `cached` match, which
  silently dropped a first frame's cached figure forever. Both now call the store's canonical
  `store::turns::add_usage`, whose `(None, next)` arm keeps it.
* `projector.rs` routed a conversation-root thread (and a threadless start) to a `subagent` row,
  because only a `ROOT_KEY` section is the primary flow (`turn-display.ts:896`). A thread record with
  no parent/call/kind/branch, and the first flow any fold sees, now mint the root row.
* `transport.rs` appended custom headers instead of replacing the generated ones; TS composes
  `{...generated, ...custom}`, so an `authorization` override was being sent twice. The merge now
  runs through a map and writes each name once.
* `fileList` echoed `limit` without slicing the page, ignored the `paths` property's rules, accepted
  an explicit `[]` (which reads as "the directory is empty"), and prefixed entries with the raw root
  so `./src` produced `./src/a.ts` and `src/` produced `src//a.ts`. TS `join()`s, which collapses
  both. Unknown keys are now refused, because `{paths: [...], offest: 200}` would otherwise return
  page 1 forever while the caller believed it was paging.
* `write` accepted the same target twice in one batch - the second write silently winning - and
  skipped the NUL rules (`write.tool.ts:136-168`).
* `glob`/`grep` presented a FILE root as `long.txt/long.txt` and skipped the root-error sentences:
  a typo'd root now answers `glob path "x" does not exist. Roots are resolved against the working
  directory (...)` instead of reporting an empty listing, and an empty `paths`/`patterns` array is
  refused rather than defaulted (`search.ts:532-568`). The flag vocabulary is JS's `dgimsuyv` with
  TS's own sentence.
* `edit` reported opencode's wordings instead of this package's, named the RAW path instead of the
  resolved one, omitted the match line numbers from the ambiguity error, and had no line-ending
  awareness at all: it now matches against the LF view (so the documented habit of writing
  `oldString` with `\n` in a CRLF file works), re-joins the replacement with the matched region's
  endings, applies the endings-only special case verbatim, and refuses a no-op replacement.
* `toolRequest` ranked matches in catalogue order; TS ranks by each row's strongest criterion -
  exact names in the CALLER's order, then a name regex, then tag-only - and a row the run already
  has never consumes a slot in the page (`discovery.ts:373-378`).

### Deliberate simplifications (stated, not hidden)

* `edit` ports TS's FIRST matching tier only (the LF view). The typographic-quote tier and the
  trailing-whitespace tier of `edit.tool.ts:20-33` are absent, so the optional `match` field never
  appears and a near-miss is a refusal the model can re-copy. TS also aligns replacement lines to
  region lines with a longest-common-subsequence pass (`alignLines`); this port joins every
  replacement line with the region's dominant ending, which differs only inside a hunk that mixes
  CRLF and LF.
* `glob`/`grep` read no `.gitignore` (`files/gitignore.ts`) and dedupe displayed paths rather than
  `realpath` file identity (`files/identity.ts`). The counters that would carry an ignore result are
  reported as honest zeros with `ignoreFilesParsed: 0`.
* `grep` compiles with the `regex` crate. JS-only constructs (lookaround, backreferences) REFUSE with
  the regex crate's message rather than matching; Rust-only inline flags (`(?i)`) therefore MATCH
  where JS reports "Invalid group"; and the invalid-pattern sentence is
  `grep could not compile pattern "{src}": {regex crate message}` rather than V8's
  `Invalid regular expression: /{src}/: Invalid group`.
* `textSummarize` always takes the documented local condense fallback: there is no agent-runner seam
  in the `ToolRuntime` contract yet, so the `Options` field that would carry one is present and
  unused (`Options`, `tools/mod.rs:127-133`).
* Tool calls in one message run SEQUENTIALLY, in the order the model asked. TS launches a message's
  calls through its scheduler concurrently; sequential execution keeps file side effects in the
  requested order and keeps the event order deterministic for the projector.
* The reference's reserved per-call `async` argument (`{"async":true}` asks for a BACKGROUND launch,
  `false` a sync one, absence the tool's own default; a LONE `delegate` call now defaults to SYNC)
  asks for exactly the scheduler this crate does not have, so `async: true` has no effect here: every
  call still runs inline and awaited, and `tool_result` always settles with `pending: []`
  (`turn.rs:708`), the same reason no `pending:set` is ever minted (see "The projector seam's limits").
  `HarnessPendingTool` is the wire type for a pending call and is never minted (`contract.rs:891-896`).
* That acceptance has TWO SHAPES, and they must not be conflated. The two MANAGEMENT entries
  (`toolList`/`toolManage`) enforce their declared schemas through `src/tools/validate.rs` (T15-F4):
  top-level `type`/`required`/`properties`/`additionalProperties`, each property's `type`, `enum`,
  `minimum`/`maximum`, lengths/items, and nested `items` objects. That gate ALSO applies the
  reference's reserved-`async` strip first (T21-A1): `{"async":true}` is removed before
  `additionalProperties:false` sees it, a non-boolean value is the readable type refusal, and a tool
  whose OWN schema declares `async` keeps it (`toolOwnsAsyncParameter`). Every OTHER entry keeps the
  old dispatch rule - only the documented `required` properties
  (`tools/mod.rs:missing_required`) - so a stray/`async` key there is accepted and ignored, with no
  error text. This is a NARROW management gate, not a crate-wide JSON-Schema validator; there is no
  dependency that implements one. The declarations still advertise the closed schema verbatim
  (`transport::wire_tool`), because the crate cannot honour a background launch (`turn.rs:708` always
  settles `pending: []`). The raw `arguments` string is likewise kept verbatim and echoed (events
  `turn.rs:612-618`, the block route's `args` `api/turns.rs:499-500`, `argsPreview`
  `projector.rs:1419-1427`, provider replay `transport.rs:1145`), and that is parity rather than a
  delta: the reference strips the key before validation and `execute` but does NOT rewrite the stored
  raw string either (`src/engine/types/index.ts:100-123`).
* `transport` emits at most one `usage` event per REQUEST (from the response the request settled
  with), matching `harness.ts:6656`, because the store folds every event it sees. The per-chunk
  `StreamEvent::Usage` exists for callers that want it and is deliberately not forwarded by `turn`.

### The projector seam's limits (T5 must merge these)

`ProjectorFactory::create()` receives NO turn record, so the fold states only what the events prove.
Every op therefore carries `turnId: ""`, sections are `s{ordinal}` (never the store's section ids),
`summary()` states `id: ""`, `index: 0` and `prompt: ""`, there are no `context:*` ops (`blocks: []`),
no `pending:set` (this build has no background scheduler), and `settle()` MINTS no ops because the
seam returns `()` - the store re-reads `summary()`/`display()` immediately after, which is how the
same state becomes observable. `TurnInput` carries no agent name either, so a Rust turn reports the
agent `primary` (`turn.rs:62` `PRIMARY_AGENT`) and the exhaustion sentence names it. T5's job at the
read-model boundary is the merge the TS projector did with its record in hand: rename `prompt` to
`promptPreview`/`promptChars`, stamp `id`/`index`/`sectionCount` from `SessionTurn`, and attach the
labels the invocation join provides.

### Facts the HTTP stage (T5) must not rediscover

* The public surface is `tools::ToolRegistry::{new, with_options}`, `transport::OpenAiClient`,
  `turn::AgentExecutor::new` and `projector::TurnProjectorFactory::new` - each returns the `Arc` the
  store's `Store::open` expects, and each is `Send + Sync`.
* A `ToolRegistry` resolves availability WHEN BUILT (`Options::default()` reads the environment), so
  a host that loads `.env` later must build the registry afterwards, or it advertises the wrong state.
  The credential VALUES never reach a wire field: `/tools` names environment variables only
  (`tests/tools.rs::a_keyless_host_reports_search_unconfigured_and_never_leaks_a_credential`).
* `ToolExecCtx::cwd` is the run's working directory, and the file tools are UNSANDBOXED: relative
  paths resolve against it, absolute paths are used as given. Results are posix-styled; an absolute
  path is echoed the way the platform spells it, exactly like `path.resolve()`.
* The three outcome classes are distinguishable and the difference is the contract: a REJECTED call
  (bad arguments, unknown tool) reports `duration_ms: 0` because it never executed, a FAILED call
  reports the measured span and puts the same sentence in `content` and `error`, and a COMPLETED call
  puts the budgeted result in `content` with `panels`/`media` peeled off their brands
  (`result.rs`'s `completed_outcome` `:704` and `failed_outcome` `:738`, `harness.ts:5031-5107`).
* An over-budget tool result becomes the named envelope `{truncated, originalBytes, budgetBytes,
  content}` - the FIRST geometric fit, byte-exact - and that envelope is what the model reads
  (`result::bound_tool_result`; `tests/tools.rs::an_oversized_result_becomes_the_named_budget_envelope`).
* `TurnInput::transcript` is the conversation and `system_instruction` is projected on EVERY request
  and never stored; a transcript that already leads with a system entry is left alone
  (`turn::Run::request_messages`). `max_iterations: 0` means "use the library default"
  (`u64::MAX` — no limit, since the count guard is an optional safeguard), the
  steering receiver must be drained to empty when the run settles, and a run that does not succeed
  returns the ORIGINAL transcript because the store REPLACES the conversation with the result.
* The projector must be folded exactly once per recorded event, in order, and settled once at the
  terminal status; a restored turn rebuilds by folding every event, which is what makes
  live == replay an assertion rather than a hope (`tests/projector.rs::live_folding_equals_a_cold_replay_of_the_same_events`).

### Tests

`tests/tools.rs` - 24 tests: the `/tools` document (row count, group order, visibility table, tags,
the session hint, the identified read's schema and `{scope, manual}` gate, the credential-name-only
availability rule), every executable tool's happy path and refusal sentences against real fixture
files, the three outcome classes, the result budget end to end, `shell`/`gitDiff` against a nested
`git init` fixture, the discovery pair including TS's ranking, the task/action pass-throughs, and the
catalogued-only refusal for all 14. `tests/transport.rs` - 23 tests over a local axum listener: the
request document and headers, the streamed fold (arrival order, tool-call merge by `index`, usage
normalisation and clamping, `[DONE]`), every failure sentence (`HTTP {status}: {body}`, empty error
body, `Malformed stream frame: {200 chars}`, a gateway error on a 200, `Truncated`, an aborted
request, an unreachable host), and the wire transcript (part order around markers, the two
cannot-represent-it sentences, the audio formats, tool-media provenance, the 4+1 grouping with
`(part N of M)`, marker defanging, id re-suffixing). `tests/turn.rs` - 13 tests over the same local
listener plus a scripted `ToolRuntime`: the exact frame sequence for a text answer, a tool round, a
retry (`attempt`, `maxAttempts: 11`, `delayMs: 1_000`), an exhausted tool loop, a cancelled run, a
steer queued before and during a run, a malformed argument string, a failing tool, request-identity
across rounds, and the minted invocation uuid. `tests/projector.rs` - 15 tests: the state
vocabularies, the markdown flattening and the head/tail preview rules (including the UTF-16 counting
that keeps a surrogate pair whole), the queued-row baseline, the root flow's insert/append stream,
the retry's discard, one step row per call, the abandoned-call rows `settle` writes, the usage
two-line publish, the error notice that never takes the tail, and live == replay. Fixtures live under
`Temp/typecrate-harness/t4/<pid>-<test>/` and are removed on `Drop`; no test in this stage touches a
real provider or the network.

## T5a - the HTTP surface (`runtime`, `api/**`, `server`, `bin/server`)

### What landed

* `src/runtime.rs` (565 lines) - `HarnessRuntime` and the per-root cache. The key is the
  CANONICAL root (`std::fs::canonicalize`, lexical fallback) with the `\\?\\` prefix stripped by
  `cache_key`, so `./x`, `x`, and `C:\\abs\\x` reach one runtime - the rule
  `src/server/runtime.ts:299-308` states. The cache lock is held ACROSS the build, which is what
  stops two concurrent first requests from constructing two registries for one root. A runtime
  holds the AUTHORITATIVE `Arc<RwLock<..>>` registry / agents / settings copies; `StoreInner` owns
  the live host view they feed (`host_registry` / `host_agents` / `host_config` at
  `store/mod.rs:735`, `:739`, `:743`, seeded by `build_runtime` at `runtime.rs:603`).
  `Store::database_of` (`store/mod.rs:1643`) is the canonical whole-document builder: one `StoreInner`
  view supplies the session rows and host members (`registry`, `deleted`, `globalSettings`,
  `pluginSettings`), and the live per-root `toolSettings` table supplies that member. `runtime.save`
  (`runtime.rs:689`) hands its host snapshot to `Store::commit_host_view` (`store/mod.rs:1712`), which
  assigns it and calls `Store::save` (`:1597`) under the same store guard; a failed write restores the
  complete previous host view before the guard is released. The writer remains TS's two-file unit
  (`sessions.ts:2675-2691`: `state.json` first, then the `agents.json` overlay).
* `src/api/mod.rs` - the one composition every handler shares: `Ctx` (runtime + method + pathname +
  parsed query + captured params + headers + a `BodyReader`), `ApiResponse` / `ApiResult`,
  (`body_limit_for` was removed 2026-12-11), `requested_mount`, `mount_segments`, `match_route`,
  `ROUTES`, `Operation`,
  `dispatch_operation`, `handle_request`, `handle_stream`, `write_response` / `write_error`.
* `src/api/{root,config,harnesses,agents,tools,models}.rs` - every host route in
  `api.ts:1292-1950`: the boot document, health, `GET/PATCH /config` with the credential channels,
  the definition catalogue (list + `q`, card, instructions index and text), harness CRUD with the
  name pattern and the primary-reference refusal, the agent catalogue with the global overlay,
  the tool catalogue with both filters and the manual gate, and model discovery with the retry
  policy and the scoped credential.
* `src/server.rs` + `src/bin/server.rs` - `router(database_root)` (the mount, the stream path, the
  `{*rest}` half, and a fallback that hands a non-mount path to the SAME dispatcher so the answer
  is the contract's mount sentence), `serve` / `serve_on` with graceful shutdown, and `flush`
  which writes the final durable document on the way out (`start.ts:328-340`'s dispose step). The
  executable takes `--host` / `--port` / `--database-root` / `--help`, defaults to
  `127.0.0.1:5181`, exits 2 on a usage error, and stops on SIGINT/SIGTERM.

### The dispatcher order is the contract

`api.ts:3980-4064` + `service.ts:553-556`, and each step exists on purpose: per-root runtime ->
mount guard -> route match -> verb -> handler, where the body is read ONLY if the handler asks for
it. A wrong verb and an unknown id therefore never parse a body (`api.ts:4009`, `:4022-4024`).
(The origin gate that used to run before any runtime work was REMOVED on 2026-12-11 by the
unrestricted-admission wave; see "Unrestricted admission - 2026-12-11" below.)

SUPERSEDED 2026-11-27 on the figures: `pub static ROUTES: [Route; 52]` at `src/api/mod.rs:704`, and the
pin now asserts 52 templates, 74 operations, and GET 42 / POST 14 / PATCH 11 / DELETE 6 / PUT 1
(`tests/routes.rs::the_table_declares_seventy_four_operations_with_the_contracts_verb_split`). The
reference table is 52 keys at `src/engine/shared/harness-api.ts:54-107`, not `:54-100`. The paragraph
below is what T5a pinned, kept as the record of that wave.

The route table is `pub static ROUTES: [Route; 45]` - one id, the verbatim TS template, and the
operations in TS declaration order - paired with an `Operation` enum and ONE match in
`dispatch_operation`. It maps to operations rather than fn pointers because an async fn's future
cannot live in a `static`; the table stays data and the dispatcher stays the only place a handler
is named. `tests/routes.rs` is the pin: the 45 `(id, template)` pairs in table order copied from
`shared/harness-api.ts:54-100`, the 64 operations, the verb split (GET 37, POST 13, PATCH 7,
DELETE 6, PUT 1), one reachable mount per operation, and the parameter-grammar/mount-prefix rules
`mount_segments` + `match_route` rely on.

### Deliberate deviations (stated, not hidden)

1. **415 for a non-JSON media type.** TS's adapters never inspect the request `content-type` -
   node hands the handler an already-parsed body and the gateway parses before dispatch - so there
   is no TS sentence to copy. The contract documents 415 for a request body, and this port enforces
   it in the same voice as its neighbours: `A request body must be application/json (content-type
   "..." is not supported).` An EMPTY body is `{}` whatever the header says, which keeps TS's
   empty-chunks arm (`handler.ts:120-123`) unchanged.
2. **`X-Harness-Epoch` on every JSON response, errors included.** TS stamps the contract headers
   in `json()` and returns a bare result from its catch arm, so an error leaves without one. The
   value is the process epoch either way (`EventHub::new()` takes `events::process_epoch()`), so
   stamping it cannot make a client believe anything a success would not.
3. **The body drain grace.** `BODY_DRAIN_GRACE_BYTES = 32 MiB` (`api/mod.rs:335`). Hyper ends the
   connection the moment a handler answers with the request body still arriving, and a client
   mid-write reads `ConnectionReset` instead of the envelope. TypeScript cancels the reader and lets
   node absorb it (`service.ts:378-381`, "stop the transfer rather than drain a body nobody will
   read"). The equivalent here is to keep reading and throw the bytes away, bounded: every body the
   contract ALLOWS fits inside the grace, so a compliant client always receives its 413 / 415 / 400
   / 405, and only an unbounded upload is dropped - which is what TS's cancel does to it.
4. **`chars` is a UTF-16 length in the files this stage owns.** `String.length` in TS counts UTF-16
   code units; `projector.rs:98` already counts that way. `api/harnesses.rs:410-413` now matches.
   FOLLOW-UP for the owners of the other two producers: `registry/mod.rs:803-823`
   (`instruction_summary_of`) and `store/agents.rs:126` still use `chars().count()`. The two
   spellings differ only for astral text, and the difference is invisible in every shipped
   instruction, but one shared helper is the right end state. CLOSED by T5b: both sites now call
   `projector::display_chars`, and the astral case is pinned through the instruction ladder in
   `tests/http_sessions.rs`.
5. **The provider display URL is `URL.origin + URL.pathname`** (`transport/models.ts:97`), including
   WHATWG's literal `"null"` origin for `file:` - so a `file:///tmp/provider` base URL answers
   `"null/tmp/provider" must use http or https to list models.`, and the request-failure sentence
   quotes the RESOLVED `{base}/models` endpoint (`:189`, `:211`), not the caller's base.
   `origin::parse_url` is the shared URL reader (it was the origin gate's reader before the
   2026-12-11 removal) and it requires a host to compare, so
   `api/models.rs::originless_url` recognises the empty-authority shape locally rather than widening
   a T1 file.
6. **A failed runtime creation is not cached.** `src/server/runtime.ts:300` keeps the rejected
   promise, so TS replays one failure forever; this port retries. A transient open failure (a lock,
   a half-written document) should not poison a root for the life of the process.
7. **No `axum-test` dev-dependency.** 4.x needs `tokio ^1.44` and `hyper-util`, and this repo pins
   both `tokio` and `hyper` to workspace mirrors. The suites bind a real `axum::serve` listener
   instead, which is what makes `tests/http_host.rs` evidence about the executable's own accept
   path.

### Fixed while verifying (production, not test-only)

* `api/tools.rs` - the availability filter compared with `is_none_or`, which let a row with NO
  availability block match BOTH filters, so `?availability=unconfigured` returned rows that report
  no state at all. TS's rule is `entry?.availability?.state ?? 'available'` (`api.ts:1826`): the
  `??` half is what `availability_of_row` now implements, and such a row belongs on the `available`
  page only.
* `api/tools.rs` - the session refusal keyed on the projected `execution.scope` instead of the
  entry flag TS reads (`api.ts:1871`, `entry.sessionBound === true`). They agree for all 36 rows
  because `toolDetailOf` derives the scope from that flag (`api-reads.ts:1211`), but the flag is
  the contract, so the gate reads the flag.
* `api/agents.rs` - serde maps a JSON `null` and an ABSENT key to the same outer `None` on an
  `Option<Option<T>>` (probed against this exact shape), which made TS's
  `hasOwnProperty ? value ?? null : ...` restore arm unreachable: `{"instruction": null}` answered
  `A patch must change at least one field.` Presence now comes from the body's own keys and
  `restores()` re-attaches the `Some(None)` arm AFTER the decode, so the type validation and its
  error wording are untouched.
* `api/sessions.rs` and the eight sibling session stubs - a stub that answers without touching the
  stream leaves the client's upload half-written, so the 500 arrived as a reset. Each stub now
  consumes the body its verb documents (`require_empty_body` / `body_object` / `body_value`), which
  keeps the media-type rule live on those routes. (`POST {root}/sessions/{id}/tasks` had a 16 MiB
  boundary proof here until the 2026-12-11 unrestricted-admission wave removed every body cap, and
  `api/mod.rs` drains on the 405 arm for the same transport reason.)
* `api/models.rs` - the resolved provider URL DROPPED the base URL's query. `modelsUrl` assigns the
  pathname only (`transport/models.ts:129-131`), so the search survives into `url.href`; a base URL
  addressed as `{base}/v1?tag=live` lost its selector here. `models_url` now appends `url.search`,
  and the mock provider records each request target so the rule is asserted from the provider's side
  (`tests/http_host.rs::model_discovery_reads_and_filters_the_provider_list`).
* `store/mod.rs` (T2's file, touched deliberately and reported) - the shared vendor-registry open
  budget was 24 attempts at 5-25 ms, roughly 0.6 s, and the new suites' parallel `Store::open` load
  exceeded it: `Store open failed: the shared vendor registry is not yet available (transient)`.
  The budget is now 40 attempts at 20-60 ms. The error contract is unchanged; the wait is longer.
  If a later stage wants a principled fix, the registry should be opened once per process and
  shared, rather than retried per test.

### Facts the session-domain and stream stages must not rediscover

* **Host-kind counters collapse.** `events.rs:42` `HOST_RESOURCE_KINDS = [harnesses, agents,
  tools, config]` and `normalize_id` drops the id for them (`api-events.ts:99-105`), so
  `bump(kind)` + `bump(kind, id)` in ONE write move a single counter by two, and the header quotes
  the second value. The agent test therefore sees 2, then 4, then 6 - and TS's `api.ts:1763-1764`
  produces the same three numbers for the same reason.
* **Credential state is three channels, not one** (`api.ts:795-838`, `:1368-1374`, `:1424-1446`):
  the boot pair, the live key + its claimed pair, and the provider the live key belongs to.
  `advertised_has_api_key()` is `!api_key.is_empty() || (has_key && !declares_credential)`, and a
  PATCH that nulls a field falls back to the BOOT arm, not the live one.
  `api/models.rs::scoped_provider_settings` implements TS's third `credential` argument as two
  `merge_settings` passes, because `config::merge_settings` takes only defaults + input.
* **The route table is final data.** A new operation is one `Operation` variant plus one
  `dispatch_operation` arm; nothing else in `api/mod.rs` changes. Session handlers swap by editing
  their own module.
* `runtime::evict_runtime(root)` is the per-root reset (the restart tests use it);
  `clear_runtime_cache()` resets EVERY root and therefore every hub's counters, which is why a test
  that needs a fresh instance for one root must not call it.
* `handle_stream` answers the TS `api.ts:3911` sentence for a non-upgrade GET -
  `GET /stream expects a WebSocket upgrade (Sec-WebSocket-Key/Version) for the harness.v1 subprotocol.` -
  which is what `queue.test.ts:1090` and `view.test.ts:779` pin. The origin gate this note used to
  point at (`check_stream_origin`, including `https://*.github.io`) was REMOVED on 2026-12-11:
  every origin upgrades now.

### Tests

`tests/http_host.rs` - 17 tests over a real `axum::serve` listener on `127.0.0.1:0` with pooling
disabled, one fresh database root per test under `Temp/typecrate-harness/http-host/<pid>-<test>/`:
the boot document's full capability surface, health and the live session count, the legacy-prefix
404 that names `/v1/harness`, the unknown-route 404 plus the stream's 400, the config document and
PATCH (every writable field, the null-restores-boot rule, all 18 refusal arms, the credential
channels, and a restart that proves the pair is durable), the definition catalogue (`q` matching
lowercased `name title description`, the alias-resolved read, the instructions index and member
text), harness CRUD (the name pattern, the duplicate refusal, the primary-reference 422, `harden`,
and a restart that shows an in-memory-only session is gone while the registry rows are not), the
agent surface (catalogue rows, the `referenced_by` field, patch/restore/retire with the collapsed
counter sequence, and `agents.json` holding ONLY the operator's decisions), the tool catalogue
(36 rows in catalogue order, both filters, the identified read's `{scope, manual}` gate, the manual
execution pair including the `ToolCallResult` discriminant), model discovery against a local mock
provider (parse and dedupe, the credential scoping rules, the ten-attempt retry budget, every
failure class verbatim, and the body policy), the body policy itself (the retired 1 MB / 16 MiB caps
are now proved GONE: a 2 MB patch and a >16 MiB submit are admitted, the 415 and malformed-JSON 400
remain, and the two laziness proofs remain), unrestricted origins and the wildcard CORS/preflight
answer, and strict paging (`limit` refusals, the four cursor refusals, and the exact `limit` echo of
a short page).

## T5b - the session domain (`api/{sessions,actions,queue,usage,threads,transcript,turns,session_agents,session_tools}`)

### What landed

* The nine session files, all 64 declared operations, no stub body left: session CRUD + the
  definition / usage / commands / queue / tasks / reset / cancel rail, the owner-question pair, the
  conversation roster with its transcript trio, the turn surface (page, identified read, display tree,
  event page, step, block, attachment), the session agent roster with the instruction subresource, and
  the session toolbox (page, create, detail, source, patch, delete, manual call).
* `api/sessions.rs` also carries the helpers every sibling uses, because the same three problems recur
  on every session route: `session_of` / `require_session` / `require_thread` / `require_turn` (the
  contract's ownership sentences - the store's own 404s name only the id, so the route wraps them with
  `api::missing_in` to print `Unknown thread "t" in session "s".`), `thread_key` (the hub addresses a
  conversation as `session:thread`), `number_of` / `page_revision` (read the figure the BODY reports
  and stamp the header with it, which is the only race-free way to satisfy "one counter per
  comparison"), `stamped` / `plain` (a response with a revision header and one without), and
  `empty_patch` (TS's `bodyObject` plus the "must change at least one field" arm).
* `store/read.rs` - the projector / record merge, at the narrowest point that touches neither the
  projector nor the turn record: `TurnState::row()` and `TurnState::display()` now stamp the record's
  identity and bounded text onto the fold (`id`, `index`, `threadId`, `threadLabel`, `startedAt`,
  `promptPreview` + `promptChars`, `attachments`, `references`, `steers`), stamp `turnId` on every
  display node, and rename the projector's per-turn section ordinals (`s0`) to the wire ids the
  contract prints (`{turnId}:0`), rewriting `parentSectionId` and each step's `sectionId` to match.
  `promptChars` / `content_chars` count UTF-16 units through `projector::display_chars`, and the two
  `chars()` sites T5a listed as follow-ups (`registry/mod.rs:803`, `store/agents.rs:126`) now use the
  same helper, so the "one shared helper" end state T5a asked for exists.
* `api/mod.rs` - three seam edits, each reported: (1) the body is drained AFTER the handler answers, so
  a handler that refuses early cannot leave an upload half-read; (2) [SUPERSEDED 2026-12-11: the
  declared-length 413 and `body_limit_for` were REMOVED by the unrestricted-admission wave, so request
  bodies are never refused for size] the declared-length 413 used to run BEFORE the handler - and
  (3) `assert_dispatch_future_is_send` documents the `Ctx` rule below as a compile-time probe.

### The wire contract, not the TypeScript response object

`src/contract.rs` (generated from `shared/harness-api.ts`) is what this port serialises, and it is
NARROWER than what `src/server/api.ts` builds in the TypeScript rail. The five differences a session
stage must not re-derive:

1. **The mounted surface is 45 templates / 64 operations.** *(SUPERSEDED 2026-11-27: 52 templates / 74
   operations, nothing held back - `api::ROUTES` at `src/api/mod.rs:704`,
   `tests/routes.rs::this_build_mounts_every_contract_operation_with_nothing_held_back`. The rest of
   this item is about `api.ts` extras and is unchanged.)* `api.ts` also answers a bare
   `{root}/session`, a `{root}/sessions/{id}/toolbox`, and the instruction ladder reads
   (`/agents/{a}/instructions`, `/agents/{a}/prompt`); `POST {root}/sessions/{id}/actions` and
   `DELETE /agents/{a}/instruction` are not contract operations either. The generated table wins, and
   `tests/http_sessions.rs` pins the `Unknown API route: GET ...` / `Use GET, PATCH for ...` sentences
   so nobody later mistakes them for a handler that was never written.
2. **`SessionResource` is a `SessionSummary` plus eight members.** No `recentTurns`, no `threads`, no
   `projection`, no `settings` block. Its `endpoint` member is `ProviderDefaults` - the DEPLOYMENT's
   key-free defaults - not the session's own `settings`, which is why the create response does not echo
   the base URL it was given while the run still uses it.
3. **Two spellings in one API.** A turn PAGE answers camelCase display rows (`threadLabel`,
   `promptPreview`, `sectionCount`, `stepCount`, `activeAgents`, `latestInput`, `detail`) and the
   identified turn read answers the snake_case `SessionTurnDetail` (`event_count`, `attachment_count`,
   `steer_count`). `TaskReceipt`, `QueuedTask` and `SessionAgentBinding` are snake_case;
   `TurnSummary`, `TurnDisplay*` and the step detail are camelCase. Both are pinned per route.
4. **Usage is a fold summary** (`{session_id, turn_count, reported_turns, usage?, by_thread, truncated,
   revision}`) and there is no per-record `records` member on this route. `usage` is ABSENT (not zeroed)
   for a session nothing was billed for, and `by_thread` is keyed by the conversation that ran.
5. **Transcript metadata is size and role counts only** - no `turns` array; the messages page reports
   `total` for the WHOLE transcript regardless of the `role` filter; the document response has no
   `links` member. `GET /transcript` is metadata, `/transcript/messages` is the page, and
   `/transcript/document` is the raw text - three reads, three different revisions-figures (T3's list).

### Counters: what actually moves

* A mutation that lists its own bump targets AND builds its hub event from the same list bumps TWICE:
  `CommitOutcome::with_event` pushes every event target into `bumps` (`store/mod.rs:274-278`) and
  `Store::commit` then bumps each entry once (`store/mod.rs:1402`). That is why one declared session
  patch moves `session` by two (1 -> 3 -> 5) and a thread create moves `threads` by two, while a roster
  write (which does not double-list) moves `session_agents` by exactly one. `api.ts:2079-2082` bumps two
  DIFFERENT kinds where this store bumps one key twice; what the contract pins - and what both suites
  assert - is that the header and the body's `revision` member are the same number.
* `submit_queued` publishes without bumping, so `TaskReceipt.session_revision` is the un-bumped figure
  and the 202 header equals it.
* The roster list, the instruction read, the instruction PATCH and the tool source read stamp NO header
  at all (`plain`), because their bodies already state the figure or the contract declares none.

### Behaviour the store owns and the route reports

* A lane's FIRST submit answers `status: queued` with `queue_position: 1` (`tests/store.rs::a_queued_submit_runs_the_turn_and_the_record_keeps_every_event`, the assertion at `:1185`); a
  TEXT submit addressed at a RUNNING conversation STEERS (`steered: true`, the live `turn_id`, no
  ordinal, no new row); only a submit carrying attachments or references falls through to the lane
  backlog (`store/turns.rs:155-179`, the steer guard whose fall-through builds the queued turn at `:201`
  and persists the accepted backlog at `:233`), which is the only way an ordinal above 1 is observable over HTTP.
* An accepted cancel lands the session `error`: `SessionStatus` is `idle | running | error`
  (`contract.rs:790`), so "interrupted" has no other spelling. A run parked on an owner question is
  still steerable, and steering does not un-park it.
* A slash command is a TERMINAL turn: `202 status: done`, `thread_id: ""` with `links.thread` falling
  back to `/turns` (`api.ts:2259-2263`), and events `[start, tool_call, tool_result]` under the agent
  name. A model flow labels its display section `primary`, a command flow labels it with the roster id -
  the projector's choice, mirrored in the event rows. An unmatched leading slash is a failed `command`
  call (`isError: true`, `outcome: "failed"`), still a 202 with an `error` turn, not a 4xx.
* An answered owner question records `[start, usage, tool_call, action_answer, tool_result,
  attempt_commit, text, usage, done]`. There is no `action_request` event in this build's record even
  though `HarnessEvent::ActionRequest` exists and the projector handles it (`projector.rs:1788`): the
  RUNTIME never emits it, so the pending list is the only place the question itself is visible. OWNER
  gap for the stage that wires `actionRequest` end to end.
* A tool CREATED by this session has a declaration, an installed source revision, budget slot and check
  list, but NO callable body: `POST .../tools/{name}/executions` answers `200 ok:false` with the
  kernel's "not registered" sentence. The module host that turns installed source into a registration is
  T6. `POST .../tools` honours `replace: true` (api.ts answers a 403 capability refusal that contradicts
  this kernel's own `replace` field), and a name that fails the created-name grammar is refused BEFORE
  any "already installed" conflict, so `timeNow` is a 400 and `toolRegistry` is the 409.
* An instruction override reports `source: "session"`; api.ts's preset answers `'harness'` for the same
  write. `{"instruction": null}` restores the catalogue text through the `""`-forwarding arm in
  `api/session_agents.rs` (serde maps JSON null to absence on `Option<Option<String>>`, and the store
  filters `""` back to "no override"). The bind path requires a trusted catalogue profile whose `name`
  equals its `profile`; there is no session-invented (R7) member here, and an already-bound name is the
  store's 409.
* The transcript write receipt's links are REBUILT by the handler (`api/transcript.rs:142-160`):
  `store/transcript.rs:397` still emits the pre-R5 pair (`{root}/sessions/{id}/transcript/{thread}`),
  which this router does not mount and which duplicates `transcript` into `messages`. TS builds the
  three from the mount it is served under (`api.ts:3705-3715`), and the handler is the layer this stage
  owns.
* Step ids are the recorded EVENT INDEX of the step's opening event, not the projector's `s{n}` label; a
  step whose call has not answered has no `result` member at all (`sessions.ts:3955-3963`). Block ids
  are the display tree's context-segment ids, and this projector emits no `context:*` ops, so every
  block read is the honest `Unknown context block "..." in turn "..."` 404 until the context bar lands.
* `PATCH` bodies refuse an UNKNOWN FIELD before the session lookup (`api.ts:2055-2058`), so a typo
  against an unknown session is a 400, and an empty `{}` against one is the 404.

### Tests

`tests/http_sessions.rs` - 14 tests over the library router on a real `axum::serve` listener, each with
its own database root under `Temp/typecrate-harness/http-sessions/<pid>-<test>/` and a local
OpenAI-compatible provider that speaks SSE (scripted answers, scripted 500s, and a HELD-BACK answer for
every assertion that needs a live run). Pinned: the lifecycle with the 404/409/field-order refusals and
the header-equals-body rule on every write; a submitted task and every read that describes it (receipt,
detail, camelCase page row, display tree with the minted section ids, event page with the ordinal filter
and the cursor, step pair by recorded index, block 404, document, messages page, usage fold); the queue
ordinal behind a clipped submit; the steer path; reset both busy and idle plus cancel; the transcript
write, its optimistic lock, the raw-acceptance path and the three reads; conversation CRUD with the
descendant cascade and the thread cancel; the roster with the instruction ladder, the UTF-16 `chars`
discriminator, the unbind/rebind pair and every bind refusal; the toolbox page, budget, create, source,
patch, delete, the protected/inherited policy refusals and the replace path; the manual call of a real
tool and of a created one; paging and the route-level refusals (405 wording, 415, the body-less routes,
the malformed-JSON 400); a slash command end to end; and the owner-question round trip including the
parked turn's `partial: true`, the result-less step, the answer event and the custom-choice twin.

Two pre-existing assertions moved, both forced by deleting a stub rather than by weakening a check:
`tests/http_host.rs`'s submit-cap boundary now expects the real `404 Unknown session "session-1".`
instead of the stub's `500 not implemented` (that test later became the proof the 1 MB / 16 MiB caps
are GONE as of 2026-12-11), and `tests/store.rs::a_queued_submit_runs_the_turn_and_the_record_keeps_every_event`'s display-row block (the `promptPreview` assertion at `:1261`) now expects the merged
`promptPreview` / `promptChars` pair plus the `id` / `index` / `threadId` stamps T5b added, replacing the
empty-pair expectation T4 recorded while the projector was the only source.

### Facts the stream and runtime stages must not rediscover

* `Ctx` is `Send` but NOT `Sync`: an `async fn` that takes `&Ctx` holds a non-`Sync` reference across an
  await, which breaks axum's `Handler` bound at the `router()` call site with "future cannot be sent
  between threads safely". Route handlers take `&mut Ctx`; anything called from inside one with `&Ctx`
  must be synchronous (e.g. `assert_idle_for_tool_mutation`).
* A handler that refuses BEFORE reading the body still has to let the dispatcher drain it
  (`api/mod.rs`, the post-dispatch drain), or a large upload turns the refusal into a reset. This is how
  `POST /sessions/{id}/turns` with a body answers 400 and how an over-budget submit to an unknown
  session answers 413.
* The display tree a listener reads and the `display.ops` a stream publishes are the SAME fold
  (`turn_display`), so the ids the section-rename mints here are the ids the stream must reuse.
* The usage route's `by_thread` shares the turn page's conversation labels; the queue page's `position`
  is the 0-based slot while the receipt's ordinal is 1-based (`store/read.rs:1335-1337`, the `position`
  mapping at `:1345-1352`) - both figures appear
  in one test on purpose.

## T5c - the update stream (`stream/{mod,protocol,broker,connection}`)

### What landed

* `stream/protocol.rs` - `protocol.ts`: the twelve close codes, the per-scope `publishes` /
  `ids_required` / `ids_forbidden` / `optional_filters` / baseline tables, `kind_resources`,
  `stream_resource_id_for`, `default_stream_link`, the `base64url(epoch:sequence)` codec (split on the
  LAST colon), `chunk_stream_payload`, `resolve_stream_limits` with the six tunable bounds, the frame
  builders for all seven server frames, and `parse_client_frame` with TS's exact precedence and
  sentences. The 18 limit numbers come from `contract::ws_stream_limits()` - the module restates none.
* `stream/broker.rs` - `broker.ts`: subscriptions, per-subscription monotonic sequences and cursors,
  the 512-frame / 60 s retained window, the parked windows a reconnect resumes from, the three
  `resync_required` reasons, the subscribe validation ladder, `matches`/`narrow`, the
  `display.ops`(32) / `run.event`(16) / ids(64) chunking, `pace:"ack"` stop-and-wait with its 5 s
  deadline, and `close_all`.
* `stream/connection.rs` - `connection.ts`: `welcome` first, the read loop, `hello` (first-only, no
  reply), subscribe -> `subscription_state` + replay, ping/pong, `bye` -> 1000, the 15 s heartbeat with
  the 3-interval 4408 timeout, the 32/s budget -> `rate_limited` + 4429, three consecutive union
  failures -> 1007, the drop-oldest-droppable send queue -> one `frames_dropped` per subscription, the
  10 s stalled-write 1013, and `broker.detach` on the way out (a run is never cancelled).
* `stream/mod.rs` - the handshake gates + `is_websocket_upgrade` + `pathname_of`, in `transport.ts`'s
  order, and the upgrade itself (`protocols(["harness.v1"])`, `X-Harness-Epoch` on the 101).
* `runtime.rs` - `HarnessRuntime::stream_broker`, built with `store.clone()` as
  `ports::StreamExists` and `StreamBroker::with_hub_listener`, so every `hub.publish` fans out to the
  live streams without `api/**` importing the stream module at all.
* `api::handle_stream` - one delegation to `stream::upgrade`. `api::root::stream_route` stays as the
  capability refusal for a request that arrives through the JSON dispatcher instead of the mount.
* `tests/stream.rs` - 19 real-socket tests; `tokio-tungstenite = "0.29"` added as a dev-dependency (the
  version axum's `ws` feature already resolves, so the lock gains one dev edge and no new crate).

### The counters are the hub's, not the broker's

TS's broker owns a counter `Map` and moves it inside `publish`. This crate cannot: a stream revision
must equal the `X-Harness-Revision` a REST read carries, and `events.rs` is explicit that `publish` is
REPORT-ONLY because the PUBLISHER owns the bump (`api-events.ts:302-306`, `knowledge.md` "T5b"). So
`StreamBroker::publish` takes the `HubEvent` the hub already settled and never bumps; the baseline and
the resync links are counter READS against the same hub. Consequences a later stage must not re-derive:

* A child-scoped counter is keyed `session:child` (`events::ResourceRef::normalized`, the composite the
  REST write stamped). `StreamScopeIds::hub_resource_id` builds that key for the frames;
  `protocol::stream_resource_id_for` keeps TS's PLAIN id spelling and is exported for callers that want
  the contract table verbatim. They differ for `turn*`/`thread`/`transcript*` only.
* `protocol::default_stream_link` is the contract's table and quotes `?limit=25` on `turns`,
  `display`, `events`, `threads`, `actions`, `agents`, `tools`, `commands` and `messages`;
  `events::baseline_link` is the hub's own table and prints `/display` and `/agents` WITHOUT a limit.
  `resync_required.resources` uses the contract's (so a resync's links match swagger), and the two
  tables are therefore NOT interchangeable - do not "unify" them without checking swagger lines
  2197-2245.
* Because `ack`/`ping`/`subscribe` all read the store or the hub, the lock order is
  **store -> broker -> hub counters**. A REST mutation publishes while it still holds the store lock
  (`Store::commit` -> `hub.publish` -> `fan_out` -> `StreamBroker::publish`), which is why
  `StreamBroker::unknown_resource` (a store read) runs BEFORE the broker lock is taken. The cost is one
  reordered pair: a `subscribe` that is both a duplicate id and an unknown resource reports
  `unknown_resource` here where TS reports `invalid_payload`.

### Deliberate deviations (stated, not hidden)

* **Frames are `serde_json::Value`, not serde models.** The union is discriminated twice (`type`, then
  `scope`/`kind`) and `payload` is whatever the mutation published, so a typed model would either lose
  the payload's shape or re-serialize it. Field names are pinned by the builders and by the tests.
* **No transport module.** hyper + tokio-tungstenite own the codec, masking, fragmentation and the close
  handshake, so `transport.ts`'s 677 lines collapse into `stream/mod.rs`'s gates and one sentence:
  `This conversation carries JSON text frames only` (close 1003, sent for a binary frame, with no error
  frame - it is below the JSON layer).
* **The client-frame byte cap is enforced in the parser, not on the wire.** tungstenite's default
  message cap is left alone, so an oversize text message reaches `parse_client_frame` and the client
  reads `error{frame_too_large, close_code:1009}` BEFORE the close. TS's transport closes 1009 without
  the frame; this is the same outcome plus the reason.
* **Parked windows carry a deadline instead of a timer**, pruned at the next lookup; a refused resume
  (`cursor_expired` / `epoch_mismatch`) leaves the window in place, which is TS's behaviour too
  (`dropParked` sits inside the resume arm only).
* **The ack deadline is a tokio task** guarded by a per-subscription token, so an `ack` that arrives
  first makes the timer a no-op. Outside a runtime (`Handle::try_current` fails) there is no clock and
  the hold simply waits - the equivalent of TS's `unref()`'d timer in a process on its way out.
* **Two hub-shape adaptations at the payload level**: `display.ops` folds `HubEvent::ops` into the
  contract's `ops` field, and `run.event` wraps the ONE recorded row (`store/turns.rs:1424-1429`) into
  `{turn_id, events:[row]}` because `WsUpdateRunEvent` forbids any other top-level field.
* **Replayed frames are re-sent exactly as minted** (`broker.ts:774` maps the retained frames
  themselves), so a replayed `update` still names the `subscription_id` that first received it. Only
  `subscription_state` identifies the new subscription. A test that asserts the new id here is wrong.
* **`resolve_stream_limits` takes an override map, not `Partial<WsStreamLimits>`**, and nothing in this
  crate overrides anything yet: the deployment knob is `welcome`'s contract, not a config file.

### Facts the runtime and T6 stages must not rediscover

* A `session.updated` payload's `session.revision` is the PRE-write counter for a PATCH
  (`store/session.rs:339-354` builds the patch before `Store::commit` moves the bumps, and the patch
  lists its own bump targets, so `session` moves twice: 1 -> 3), while the CREATE payload is settled
  (`built_session_payload` bumps first). The freshness rule to assert is therefore
  `subscription_state.revisions` vs `X-Harness-Revision` (equal), not the payload's own `revision`
  (`tests/stream.rs` pins both facts).
* `stream::upgrade`'s two 400 sentences are different conditions: a GET with NEITHER upgrade token is
  the JSON dispatcher's case and answers TypeScript's own
  `GET /stream expects a WebSocket upgrade (Sec-WebSocket-Key/Version) for the harness.v1 subprotocol.`
  (the sentence `api.ts:3911`, `queue.test.ts:1090`, `view.test.ts:779` and `tests/http_host.rs::an_unknown_route_names_the_request_and_the_stream_answers_400`
  pin); tokens present but wrong answers `The request is not a WebSocket upgrade.` (`transport.ts:623`).
  The capability refusal runs before both, and the exact-path gate runs after the version gate - it is
  only observable by calling `stream::upgrade` directly, because `server::router` mounts exactly one
  path at the stream and sends everything else to the REST dispatcher.
* The handshake carries NO resume state, so a query string on the stream path is ignored (not an error)
  and `hello` is the only resume input: a `hello` after the first `subscribe` is `late_hello` and changes
  nothing, and a repeat `hello` is silently ignored rather than an invented error.
* An `error` frame with `close_code` closes the connection immediately AFTER the frame is on the wire.
  That is how 4401, 4429, 1009, 1003 and the host's 1001/1012 reach a client with their reason.
* The subscription budget (64) is per CONNECTION, and the same `scope`+ids pair may be subscribed twice
  with different ids. 65 subscribe frames cannot be sent in one second: the 32/s message budget refuses
  at 4429 long before the budget refuses at 4401, which is why the budget probe paces itself.
* The stream's epoch is the process epoch (`events::process_epoch`), shared by every hub in the process.
  A test that wants two epochs needs two cursor strings, not two hubs.

### T6's seam

`runtime::cached_runtime(root).stream_broker()` is the only way in. A service route that wants the
stream mounts `stream::upgrade(root, request)` on its own upgrade path (it already has the epoch gate and
the runtime cache), and calls `broker.close_all(1012)` on an epoch change or `close_all(1001)` on host
shutdown. T7a CLOSED the second half: `server::begin_shutdown` / `begin_shutdown_all` and
`runtime::close_streams` are the production callers (`server.rs:118-138`), and `serve_on`'s shutdown arm
runs the stream half before the listener drains.

### Tests

`cargo test` is 247 (was 209): 19 unit tests in `stream/protocol.rs` (the cursor codec including a colon
inside the epoch, every refusal sentence, the scope tables, the tunable bounds, the chunker, the frame
builders) and 19 in `tests/stream.rs` (handshake + subprotocol + epoch header; the exact 18-number
`welcome`; `hello` silence and `pong`; `subscription_state` with the baseline records equal to the REST
counters; a REST patch arriving as an `update`; cursor replay with `replayed_frames`;
`epoch_mismatch`; ack-ordered silence vs `unknown_subscription`; ack-paced hold-then-release; 1007 /
1009 / 1003 closes; `bye` 1000; the five HTTP gates plus the path gate; `unknown_resource`, duplicate
id, `unsupported_filter`, `late_hello`; 4401 at 65 subscriptions; 4429 at 33 messages; and
`close_all(1012)`).

## T6 - the `typecrate-services` gateway bridge (`endpoint/harness/harness-route.rs`)

### What landed

`packages/typecrate/services` now serves `/v1/harness`, and it serves it THROUGH its own build-time
route discovery rather than through a special case: one new file in this package,

```text
packages/typecrate/harness/endpoint/harness/harness-route.rs
```

is discovered by the services `build.rs` scanner (suffix rule `<stem>-route.rs` + a directory named
`endpoint`/`endpoints`, scanned from the REPOSITORY root - `services/build_support/mod.rs`), compiled
into the services crate as `<identifier>::register` + `<identifier>::ENDPOINTS`, and mounted on the
same `Router` that `typecrate-services-server` serves. The file is three handlers and one
`crate::service_routes!` block, and nothing else — path first, one verb group per path, no
`, port:` trailer, so every harness mount belongs to the DEFAULT listener (the same listener
`app()` and therefore `app_for(None, ..)` builds):

```rust
crate::service_routes! {
    "/v1/harness" => {
        ANY: harness_root, "Underload harness service document";
    };

    "/v1/harness/stream" => {
        ANY: harness_stream, "Underload harness realtime stream (harness.v1 WebSocket)";
    };

    "/v1/harness/{*rest}" => {
        ANY: harness_api, "Underload harness API resources";
    };
}
```

The three handlers map to the dispatcher as before: `harness_root` and `harness_api` call
`api::handle_request`, `harness_stream` calls `api::handle_stream`.

`State(crate::server::AppState).database_root` is handed to the dispatcher as the harness runtime root,
which is the SAME value the standalone `--database-root` takes, so the store, the registry, the epoch
and the durable document are per-root in both hosts and no path is re-derived from `cwd`.

### The two facts a future stage must not re-derive

* **`server::router(root)` and this bridge are alternative mounts of one dispatcher, not two
  implementations.** `src/server.rs` still owns the standalone surface (including its `fallback` for
  paths outside the mount, which the services router does NOT need: services answers those with axum's
  own 404, and the harness's "this server serves /v1/harness" sentence still comes from the dispatcher
  for anything UNDER the mount). A route file must never re-implement a harness answer.
* **`axum::extract::Request` must reach `api::handle_request` whole.** The dispatcher reads headers,
  the query, and the body itself (`api::mod.rs::BodyReader`), so a gateway that pre-extracts (`Json`,
  `Bytes`, a `FromRequest` guard, or a body-limit middleware that actually wraps the body) changes the
  contract: the 413/415/400 sentences, the laziness rule (`api.ts:4009`, `:4022-4024`) and the drain
  behaviour all live below the router. Services' `DefaultBodyLimit` is safe here for exactly one
  reason: that layer only governs extractors that ask for it, not a handler that reads `Request`
  (`axum-core-0.5.6/src/extract/default_body_limit.rs`), so the gateway's 1 MiB never becomes the
  harness's cap. [SUPERSEDED 2026-12-11: the harness's own `body_limit_for` caps are GONE - a body of
  any size is read by the dispatcher - and the standalone router calls `DefaultBodyLimit::disable()`.
  The services bridge still owns its own outer 1 MiB extractor layer, which is a separate worker's
  scope; the harness route itself answers domain responses for any body size.] The original
  three-way pin lived in
  `services/tests/harness_gateway.rs::the_gateway_body_cap_governs_extractors_not_the_harness_route`.

### Why `ANY`, and what the router must not decide

The bridge registers `ANY`, matching `src/server.rs:53-62`, and the services macro had to grow an `ANY`
arm for it: axum 0.8.9 has no `MethodFilter::Any` constant, so the verb resolves to
`axum::routing::any(handler)` while every real verb keeps `MethodFilter`. A verb-agnostic mount is what
keeps the contract's own answers on the wire: the 405 names the allowed verbs of the route the
DISPATCHER matched (`api.ts:4006-4013`), and the stream answers a `GET` with no upgrade headers with the
TypeScript sentence. A per-verb router registration would replace both with axum's generic 405.

Two properties of the services table are pinned over a socket in `services/tests/`:

* matchit prefers the STATIC `/v1/harness/stream` to the `/v1/harness/{*rest}` catch-all. The proof is a
  pair of sentences, not a status code: `DELETE /v1/harness/stream` must be
  `The stream upgrade is a GET.` (`stream::upgrade`'s method gate) while
  `DELETE /v1/harness/stream/anything` must be the dispatcher's
  `Unknown API route: DELETE /v1/harness/stream/anything`. A precedence inversion would keep the status
  (405/404) and lose the WebSocket.
* the harness rows are the FIRST rows of `GET /v1/services/routes`, because
  `packages/typecrate/harness/...` sorts before `packages/typecrate/services/examples/...` in the
  scanner's byte-wise order, and they are listed as `ANY`.

### Deviations from the TS host (stated)

* The TS harness reaches the world through `@underload/service`'s Hono gateway, which forks worker
  processes and answers a cross-origin hop with `307`. The Rust gateway reproduces neither the fork nor
  the redirect tier: it is **one process** that may hold **several listeners** — the default one plus
  one per port a route group declares with `, port:` (`services/src/server/mod.rs::app_for`, bound by
  `src/bin/server.rs` from `server::declared_ports()`) — and no listener ever forwards or redirects to
  another. That does not move the harness: `endpoint/harness/harness-route.rs` declares no port, so all
  three mounts are default-listener routes and `tests/harness_gateway.rs` pins that their listing rows
  carry no `port` key (while `services/tests/server_http.rs::a_port_listener_serves_only_the_groups_that_declare_it`
  pins that the `8010` listener answers `/v1/harness` with a plain 404 and no `allow`). The CORS/`Access-Control-Allow-Private-Network` header set and the preflight `204` ARE
  reproduced (`services/src/server/mod.rs::gateway`, mirroring
  `packages/underload/service/src/server/start.ts:415-444`), including hono's condition that a preflight
  is an `OPTIONS` **that carries `Access-Control-Request-Method`** - a bare `OPTIONS` stays routable, so
  `OPTIONS /v1/harness` still reaches the dispatcher and still answers `Use GET for /v1/harness.`
* The stream's `close_all(1001)` on host shutdown (the seam above) has an API since T7a -
  `server::begin_shutdown_all()` stops every runtime this process cached - but the services EXECUTABLE
  still has to call it: `AppState` owns no runtime handle, because the runtime is per database root and
  lazily created, so closing it stays a host-lifecycle step in `packages/typecrate/services`, not a
  routing one in this package's route file.

### Tests

`cargo test` in this package is unchanged at 247 (the bridge adds no code to this crate's module graph:
`endpoint/**` is not a cargo target, it is compiled by the CONSUMER's generated table). What moved is
the consumer: `packages/typecrate/services` went from 84 to 96 tests, adding
`tests/harness_gateway.rs` (8: service document + epoch header + `api_root`; `health` and an exact empty
page; a created session listed and persisted at `<root>/harness/state.json`; the 35-row tool catalogue
with `timeNow`; the `harness.v1` 101 through the gateway layer with `welcome` + `subscription_state` on
the REST epoch; the non-upgrade 400; the static-vs-catch-all sentences; preflight `204` vs routed
`OPTIONS`; the body-cap triangle), one repo-root discovery test, one `ANY` macro test, two gateway-layer
unit tests, and the 18-row pin of `GET /v1/services/routes` inside
`tests/server_http.rs` (whose dispatch plan now sends the literal `ANY` verb to the three harness
rows; that pin is 23 rows and five `port` keys ever since the route grammar grew the optional
`, port:` trailer, which is when the `health` sample started contributing two rows; four of those
`port` keys are the `8800` rows of the provider bridge
(`packages/typecrate/provider/endpoint/provider/provider-route.rs`), added when the services scan
picked up that second foreign route tree).
`cargo check --target
wasm32-unknown-unknown` still passes: `cargo tree --target wasm32-unknown-unknown` lists `wasm-bindgen`
and nothing else, which is the proof that the non-wasm path dependency did not leak.

## T7a - the audit remediation (`store/**`, `projector`, `runtime`, `server`, `transport`, `turn`)

An independent audit of T2-T6 against the TypeScript spec produced ten defects. All ten are closed here,
in the audit's priority order, and every fix is a SPEC alignment - nothing was redesigned. Three facts
stated in earlier sections changed, and those sections were corrected in place: T3's "the durable queue is
the LEGACY array" bullet, T5c's "T6's seam" sentence, and T6's shutdown deviation.

### The ten fixes, and where each one lives

1. **A host write is live state, not boot state** (`runtime.rs:460-468`, `:589`, `:599`, and the host view itself: `StoreInner::host_registry` / `host_agents` / `host_config` at `store/mod.rs:735`, `:739`, `:743`).
   `POST /harnesses`, `PATCH /config` and the agent routes mutate the runtime's OWN
   `RwLock<HarnessRegistry>` / `RwLock<AgentCatalogue>` / `RwLock<ServerConfig>`, while `create_session`
   resolved the harness, the provider trio and the instruction layers from the copies the store was
   `open`ed with. TS has no such split: `api.ts:1974` / `sessions.ts:1827` read `getLoadedConfig()` and
   `getAgentCatalogue()` fresh. The store now owns a HOST VIEW - `StoreInner::host_registry`,
   `host_agents`, `host_config` (`store/mod.rs:739`, `:743`) with `registry()` / `agents()` / `settings()`
   accessors on the guard (`:762`, `:768`, `:775`) - and the runtime PUSHES a copy of its own three
   values into it at creation (`Store::set_host_view` called from `build_runtime`, `runtime.rs:603`).
   The durable publication path is `runtime.save` -> `Store::commit_host_view` -> `Store::save`
   (`runtime.rs:689-741`, `store/mod.rs:1712`, `:1597`), serialized by the `save_gate` plus the store
   guard. `sync_store` (`runtime.rs:747`) is no longer the persist path; it and `sync_store_locked`
   remain only for the non-persist `save` arm (`:700-704`), `save_agents` (`:836`) and the route
   rollbacks (`:862`, `:877`). That serialization is stress/error-path evidence, not a claim of formal
   race freedom.
2. **The session's endpoint is the session's own provider view** (`store/read.rs:467-478`,
   `api-reads.ts:225` `providerDefaultsOf(record.settings)`). `session_endpoint_of` joins the SESSION's
   base URL / model / key-name with the deployment credential, so a session created against
   `https://deep.example` no longer reports the deployment's URL. `Store::provider_of` and
   `Store::session_resource` now take `(inner, state)` (`store/session.rs:887`) because the host view
   they consult is a field of the same guard.
3. **The question channel reaches the wire** (`store/actions.rs`, `StoreActionHost::request`). The
   entry and the `actions` bump happen under the store guard; the publish happens AFTER the guard is
   dropped (D16), so a listener that re-enters the store cannot deadlock, while the payload is still
   the just-inserted row projected through `read::pending_action_row_of` and the bump still precedes
   the frame. `action.opened` is addressed at `("actions", session_id)` with payload field `action`;
   a question that vanished between the push and the read answers `action.closed{reason:"ended"}`
   instead of an empty `action.opened` (`api.ts:1105-1125`).
4. **Live display ops carry the snapshot's section ids** (`projector.rs:2070` `section_wire_id`,
   `:2090` `stamp_turn_identity`, `:2127` `stamp_display_ops`; called from `store/mod.rs` `record_event`
   and from `store/read.rs:739-743`). The projector mints per-turn-local ids (`s1`); the REST display doc
   prints them qualified (`<turnId>:1`). TS stamps once, in the projector, so both reads see the same
   string (`server/turn-display.ts` `qualifySectionId`). The rule is now ONE string function used by both
   paths, and the turn-level `usage` frame's `sectionId: "turn"` sentinel passes through unchanged
   because it is not an id the snapshot mints.
5. **A cancel-all reports the stops it made** (`store/session.rs:636-770`, `sessions.ts:7765-7788`,
   `api.ts:2334-2358`). TS's answer is not "a run was aborted": it counts the host conversations
   `stopThread` ACTUALLY transitioned (`if (stopped > 0) cancelled = true`), so an idle session with a
   live HOST conversation is still a real cancellation - while an internal `agent:<name>` conversation is
   plumbing and stays out of it, and a second stop-all over already-stopped conversations is the
   `cancelled: false` no-op. The response also names the running turn, falling back to the newest row
   while `record.busy` is set, and drops BOTH queues (legacy and every lane).
6. **The lane backlog is durable** (`write_core_into` at `store/mod.rs:1874`, whose `record.queue = backlog` fold at `:1942-1954` is the write; `restore_session` at `:2862` is the per-lane restore).
   `record.queue` is the union of the legacy array and every lane queue, sorted by the turn `index`
   minted at enqueue, and `restore_session` re-homes each id into its own lane exactly as TS's F1
   distribution does (`sessions.ts:3202-3228`, `:5947-5953`). A lane's ACTIVE turn is already out of its
   queue (`claim_next_turn` peeks), so no id appears twice. This removes the ordering hole the T3 stage
   note admitted: before, a restart dropped a lane's backlog and a fresh submit overtook it.
7. **The session resource reports live execution** (`store/read.rs:480-493`): `runtime_execution` is
   `api-reads.ts:226` `context.runtime.threadExecution`, i.e. the host view's CURRENT `thread_execution`,
   not the built-in default substituted at open time. `session_resource_of` therefore lost its `settings`
   parameter - the runtime it already took IS the deployment view.
8. **A graceful host says goodbye** (`server.rs:100-138`, `runtime.rs:594-653`, `Store::begin_shutdown` at `store/mod.rs:1201`).
   `serve_on`'s shutdown arm calls `begin_shutdown(root)` BEFORE the listener finishes draining:
   `Store::begin_shutdown` sets the `shutting_down` flag TS's `dispose()` sets (`sessions.ts:8638`, so no
   pump claims queued work behind the checkpoint) and `runtime::close_streams(STREAM_SHUTDOWN_CODE)` fans
   the contract's `error{close_code:1001}` frame plus the close to every live connection. `flush` keeps
   calling `runtime::shutdown` (flag, sockets, then the durable document - the order
   `start.ts:319-340` states), and both steps are idempotent. The same item closed the settlement half
   of the action contract: `action_closed_reason` (`store/actions.rs:792-802`) reproduces TS's
   `actionClosedReason` phrase test (`sessions.ts:361-370` - `cancel` -> `cancelled`, `ended` -> `ended`,
   else `expired`), `SessionState::expire_actions` returns the ids it settled, and
   `Store::publish_actions_closed` (`store/actions.rs:812-830`) fans one `action.closed` per settlement,
   bumping `actions` once before each frame. Every terminal path routes through it: an owner answer
   (`store/actions.rs:1129-1146`), a stop and a cancel-all (`store/session.rs:416`, `:748`), a run that
   ended (`store/turns.rs:1359-1364`), a reset and a delete.
9. **Sampling reaches the provider request** (`transport.rs:271-300`, `:922`, `:937`;
   `store/read.rs:1762-1817`). `ProviderConfig` gained `sampling: Option<Value>` (`contract.rs:2935`),
   `read::default_sampling()` reproduces the toolbox default (`server/harnesses/toolbox.ts:242-246`:
   `temperature: 0.3`), `read::effective_provider` attaches it to the session's provider view, and
   `transport::sampling_body` merges ONLY the five numeric `HarnessSampling` keys
   (`SAMPLING_KEYS`) into the body - a server-side knob a client can never supply
   (`transport/openai.ts:126-140`).
10. **Steering a failed run never consumed goes back to the conversation**
    (`src/turn.rs:253`, `:275`, `contract.rs:2913`, `store/turns.rs:1263-1289`). `Run` tracks
    `delivered`, the mailbox drain hands those texts to the outcome as `TurnOutcome::Failed::unused_steering`,
    and `settle_turn` re-queues them into the conversation's steer mailbox and puts `steer_active` back,
    so the next run reads guidance the user already typed (`sessions.ts:6461-6495`, which re-queues on a
    failed turn rather than dropping it).

### Why the host view is a store field and not a second runtime lock

The alternative was for `create_session` to reach the runtime for the live registry. It cannot: the
documented lock order is **host lock -> store lock**, because `Store::commit` publishes while it still
holds the store mutex and the hub's listener is the stream broker
(see T5c's "the lock order is store -> broker -> hub counters"). A store-side read of a runtime
`RwLock` would invert that and deadlock the first `PATCH /config` that raced a submit. So the value moves
INTO the store (one push, no read back), and the rule is now:

* `Store::registry()` / `agents()` / `settings()` (`store/mod.rs:1176`, `:1182`, `:1192`) TAKE the store
  lock and return owned clones. **Never call one while holding a store guard** - use the guard's own
  `inner.registry()` / `inner.agents()` / `inner.settings()`, which borrow. This is the one trap the
  change created, and it is a runtime deadlock, not a compile error.
* A runtime method that wants the view calls `sync_store()` (`runtime.rs:718-747`) - which clones each value
  out of its own lock and releases all three before touching the store - and nothing in the store ever
  calls back into the runtime.

### Facts a later stage must not re-derive

* `record.queue` is the WHOLE pending set, in turn-index order. A writer that pushes only `self.queue`
  silently makes a lane's backlog memory-only again, and the restore split (`restore_session`, `store/mod.rs:2862`)
  will re-home nothing.
* The `actions` counter is the resource `action.opened` / `action.closed` are addressed at. Publishing
  those frames without bumping `actions` leaves a client that re-reads `GET /sessions/:id/actions` with a
  stale figure, and bumping without publishing leaves the baseline a reconnect reconciles against one
  ahead of the frames.
* Section ids are a STRING rule in one place (`projector::section_wire_id`). A second formatter that
  derives the qualified id from the ordinal alone is fine for this projector (the positional and ordinal
  mappings are identical because the projector emits sections in increasing ordinal order) and wrong for
  any projector that reuses an ordinal.
* `ProviderConfig` is no longer `Eq` (it carries a `Value`), and its `sampling` is server-side state:
  a route must not accept sampling fields from a request body.
* The frame key order this crate emits is the union's DECLARED order (`type, subscription_id, sequence,
  cursor, kind, at, <payload>`), because `serde_json` here runs with `preserve_order`. Tests that pin
  `frame.keys()` must state the declaration, not a sorted copy.

### Tests

`cargo test` is 256 (was 247), and `cargo clippy --all-targets -- -D warnings` plus `cargo fmt --check`
are clean. The ten tests below - nine new, one rewritten - pin one observable behaviour per audit item:

| Test | Pins |
| --- | --- |
| `tests/http_sessions.rs::a_host_write_is_visible_to_the_next_session_without_a_restart` | fix 1 (a saved harness, model and instruction reach the NEXT session over HTTP) |
| `tests/store.rs::the_session_endpoint_is_the_sessions_own_provider_view` | fix 2 |
| `tests/stream.rs::the_action_channel_publishes_the_opened_and_closed_frames` | fixes 3 + 8 (both frame kinds, the row shape, the reason vocabulary, the per-subscription fan, and the counter the baseline reports) |
| `tests/store.rs::the_live_display_ops_carry_the_snapshot_section_ids` | fix 4 (a real `TurnProjectorFactory`, live ops equal to the snapshot's ids) |
| `tests/store.rs::cancel_all_reports_a_stop_of_host_threads_on_an_idle_session` | fix 5 |
| `tests/store_restore.rs::a_durable_backlog_survives_a_restart_and_runs_in_order` | fix 6 (rewritten: a per-lane backlog, restarted in order) |
| `tests/store.rs::the_session_resource_reports_the_live_thread_execution` | fix 7 |
| `tests/stream.rs::the_host_shutdown_closes_a_live_stream_with_the_1001_frame` | fix 8 (the `error` frame plus close 1001, and the store's flag) |
| `tests/transport.rs::sampling_fields_merge_into_the_request_body` | fix 9 |
| `tests/store.rs::a_failed_run_hands_its_drained_steering_back_to_the_conversation` | fix 10 |

Three existing assertions encoded the OLD behaviour and were corrected to the spec, not to the code: the
session resource's `endpoint` in `tests/http_sessions.rs` (it now names the session's own base URL),
`the_provider_credential_is_never_persisted` in the same file (the credential rides the endpoint
read-model, the document still never carries it), and `a_durable_backlog_survives_a_restart_and_runs_in_order`
(which used to assert that a lane backlog came back UNCLAIMED).

**The one flake this stage removed (test-side, not one of the ten):**
`tests/stream.rs::the_per_second_message_budget_answers_rate_limited_and_closes_4429` failed on Windows
about one run in three - in isolation as well as under load - with
`Io(Os { code: 10054, kind: ConnectionReset })` (it failed the same way, at the same read, in the FIRST
baseline run before any T7a edit: `Temp/typecrate-harness/t7a/baseline-harness.txt`). The burst sent 40
frames past a 32-frame budget, so the server closed with seven of them still unread in its receive queue;
a socket closed with unread data is RESET rather than FIN'd, and the reset discards the pongs and the
close frame the server had already written. The burst now stops AT the trip (33 frames), which is the
same contract question with no race - every assertion is unchanged, and the test passed six consecutive
runs after the change where it had failed inside three before it.

---

## T7b - the second audit remediation (`projector`, `api/**`, `store/**`, `tools/**`, `registry/**`, `paging`, `read`, plus the `typecrate-services` shutdown hook)

Thirteen findings from a fresh audit of the port against the TypeScript spec. Each row states the
defect, the fix, the TypeScript authority, and the test that pins it. Nothing here is a redesign: the
spec is the TS source, and where a fix could not reach the seam it says so.

### What changed

| # | Defect | Fix | TypeScript authority | Test |
| --- | --- | --- | --- | --- |
| 1 | The harness registry dropped `agentColors`: the preset row, the durable document, the PATCH body and the resource read all lacked it. | `agent_colors: Option<BTreeMap<String, String>>` threaded through `registry/{mod,descriptor,presets}.rs`, `persistence.rs`, `contract.rs`, `read.rs`, `store/{read,session}.rs` and `api/harnesses.rs`, with the hex / membership / blank refusals. | `server/harnesses/registry.ts:588-642` (the colour refusals), `:670` and `:771-773` (the preset row), `:816-818` and `:952` (the durable document and the resource read), `shared/harness-api.ts:142` with the restore reader at `:510-527`. NOTE 2026-11-14: this cell used to cite `registry.ts:430,569,589` (blank / two unrelated helpers today) and `persistence.ts:131`, and `src/server/persistence.ts` carries no `agentColors` clause at all — the field travels on the harness definition document | `tests/data_plane.rs::the_agent_color_map_follows_the_same_rules_as_the_other_two`, plus the `/harnesses` colour assertions already in `tests/http_host.rs` |
| 2 | `GET /harnesses` stamped `X-Harness-Revision`; the page route has no per-resource revision to quote. | The list route answers through the plain json helper, so only `X-Harness-Epoch` is stamped; the one-harness detail routes keep their revision. | `api.ts` (`getHarnesses` returns `json(...)` with no `revision` argument) | `tests/http_host.rs::the_definition_catalogue_is_listed_read_and_described` (the header is asserted absent at `:1040-1043`) |
| 3 | `POST .../tools` over an existing CREATED name answered 409, and `replace: true` was accepted silently. | A duplicate create REPLACES: `201 {created: false, replaced: true, previousRevision}` and the create slot is not spent; `replace: true` is refused as a capability, and `checks` is omitted from every registration receipt (this build has no runtime compiler to run them). | `core/creation.ts` (a created name is not reserved), `api.ts`'s `toolCreate` arm, `harness-api.ts:1355` (`checks` is the compiler's answer) | `tests/http_sessions.rs::a_tool_registration_replaces_by_name_and_refuses_the_replace_flag` |
| 4 | The global `/tools` surface listed all 35 catalogue rows, including the four the manifest withholds. | A name set `catalogue::UNLISTED` + `is_listed()`/`listed_entries()`, so `ENTRIES` stays a byte-for-byte projection of the generated manifest; `ToolRuntime::summaries()` answers **31** and the new `catalogue_summaries()` keeps a SESSION toolbox at **35**. | `core/tool-manifest.ts:1446, 2265, 2379, 2410` (`listed: false`), `tools/descriptors.ts:290-328`, `api-reads.ts:831-836` (`sessionToolRowsOf` reads the live registry) | `tests/tools.rs::the_catalogue_lists_every_group_in_the_published_order`, `tests/http_host.rs::the_tool_read_carries_the_catalogue_the_filters_and_the_gate` |
| 5 | The projector minted no context segments, so `TurnSection.context` was always empty and `GET .../blocks/{id}` could never resolve. | `Section.context` plus `pushBlock`/`patchBlock` (`add_block`/`patch_block`): a `tool` segment per call, keyed by its own event index with `argsChars`, settled in place by its result with `chars = argsChars + resultChars`, `resultChars`, `state`, `endedAt`, `eventTo` and the recorded `durationMs`; the `done` fallback mints the `assistant` segment when no delta streamed. Both publish real `context:add` / `context:set` ops, and every wired section carries the `context` member. | `turn-projector.ts:1029-1082` (`pushBlock`, `blockIdOf`, `updateToolBlock`), `:2043`, `:2195`, `:2378-2390`; `turn-display.ts:370-559` (the bar's source list, the `ContextBlock` shape, invariant 5) | `tests/projector.rs::a_root_flow_opens_one_section_and_streams_its_answer`, `a_tool_round_becomes_one_step_row_with_its_result`; `tests/http_sessions.rs` (the display publishes `1-tool-2`, `GET .../blocks/1-tool-2` answers 200 with the recorded `args`/`result`) |
| 6 | Body-less verbs called `require_empty_body`, which PARSED a body they are meant to ignore. | Every `GET`/`DELETE`-style handler calls `ctx.ignore_body()` (drain, never parse); `require_empty_body` stays only for the one unit test of the TS `readEmptyBody` helper. | `api.ts`'s read handlers (`readEmptyBody` is applied where a body is meaningful) | the unchanged `tests/http_host.rs` read suite, which now exercises the drain path |
| 7 | Paging compared query strings by hand, so `?limit=` (empty) fell back to the default instead of the TS answer. | `paging::number_value` / `is_safe_integer` reproduce ECMAScript `Number()` coercion, so `?limit=` is `0` (a 400), a non-numeric value is a 400, and anything above `Number.MAX_SAFE_INTEGER` is refused. | `api-paging.ts:41,46,50,56,89` | the paging cases in `tests/http_host.rs` and `tests/data_plane.rs` |
| 8 | The usage fold invented a `cached` member and ordered threads by name. | The tally states `{input, output, total}` and preserves FIRST-APPEARANCE thread order; `cached` stays a transport-side figure. | `api-reads.ts`'s usage page builder, `sessions.ts`'s usage fold | `tests/store.rs` / `tests/turn.rs` usage cases |
| 9 | Several display bounds counted `chars().count()` (code points) where TypeScript counts UTF-16 code units. | `display_chars` is the single UTF-16 measure, used by every preview, notice, tail and block count. | `turn-projector.ts:134-190`, `turn-display.ts:95-99,412-416` (invariant 5) | `tests/foundation.rs::character_figures_are_utf16_code_units`, `tests/data_plane.rs::the_harness_text_bounds_are_measured_in_utf16_units` |
| 10 | The `typecrate-services` listener never told the harness runtime it was going away, so a live turn stream held the graceful drain open. | `bin/server.rs` runs `typecrate_harness::server::begin_shutdown_all()` as soon as the signal resolves, before axum stops accepting: every cached root's store flips `shuttingDown` and every live stream closes with `1001`. A process that serves no harness root (remote-hosts mode) is unaffected. | `start.ts:319-327`, `sessions.ts:8638` (`dispose`'s `shuttingDown`) | the harness side is pinned by `tests/stream.rs::the_host_shutdown_closes_a_live_stream_with_the_1001_frame`; the services wiring is a one-line hook in the bin |
| 11 | The playground checker's listing fixture was the pre-T6 fifteen-row table, so it validated a listing the server no longer produces. | `LISTING_JSON` is the listing the server publishes with the three `ANY /v1/harness` rows first; the eight expectations that encoded the fifteen-row order moved with it. It is TWENTY-THREE rows now, not the nineteen this line first recorded and not the eighteen before that: the optional `, port:` trailer added the second `health` row (the one carrying `"port":8010`), and the provider bridge `packages/typecrate/provider/endpoint/provider/provider-route.rs` then added four `ANY /providers/private/v1/…` rows that all carry `"port":8800` - registered SECOND, between the harness and this package's trees. The checker pins those rows' rail text, the five listener markers in listing order (`port 8800` x4, then `port 8010`), and the ported row's composer notice as well. | `tests/server_http.rs::route_table`, `tests/discovery.rs` (R2 sort order) | `yarn vite-node scripts/check-playground.ts` - 137/137 today (122/122 when this row was written), and 150/150 in `--base http://127.0.0.1:8000` live mode |
| 12 | `README.md` still described stage T1. | Rewritten as the crate's real manual: layout, commands, the standalone listener's flags and defaults, the environment ladder, the data-root and journal formats, the parity matrix, the full deviation list, and the verification counts. | - | - |

### Assertions that encoded the old behaviour, and were corrected to the spec

* `tests/http_host.rs::the_harness_page_lists_the_shipped_registry` - the page now stamps no
  `X-Harness-Revision` (fix 2).
* `tests/tools.rs::the_catalogue_lists_every_group_in_the_published_order` and
  `tests/http_host.rs`'s tool page cases - 35 rows became 31 for the LISTED surface, with the four
  withheld rows named in the message (fix 4). The session toolbox pin stays 35.
* `tests/http_sessions.rs`'s `?limit=` cases - an empty limit is `Number("") == 0`, which is a 400
  with the "A limit must be between 1 and 100." sentence, not a silent default (fix 7).
* `tests/projector.rs`'s two display fixtures - every wired section now carries `context`, and the
  tool round publishes `context:add` beside its `step:set` and `context:set` beside the result patch
  (fix 5). The op-name lists and the compiled tree were rewritten to the shapes above, not loosened.
* `tests/http_sessions.rs`'s block-segment block - `0-user-prompt` stays the honest 404 (the
  projector seam has no prompt to mint a `user` segment from), and the tool segment the fold DOES
  mint is now fetched by id and answers 200 with the recorded pair.

### Deliberate deviations added or sharpened this stage

1. **No `user` / `system` segments.** `ProjectorFactory::create(&self)` (`ports.rs:239-241`) receives
   no prompt, and the protocol's event enum (closed for this stage) has no user or instruction event,
   so the two kinds TypeScript mints from the RECORD have no input. The block route resolves every
   segment that exists and answers the recorded 404 for the rest - `0-user-prompt` is the pinned case.
2. **No prose-window segments.** TypeScript opens a `reasoning`/`assistant` block per window of
   consecutive deltas and patches it on each append (`turn-projector.ts:2044-2063`, `:1061`). This
   fold carries those bytes in the node and the section `tail` and mints the `assistant` segment only
   through the `done` fallback TypeScript uses when the window held no deltas
   (`turn-display.ts:373-376`). The `context:*` op vocabulary, the block id rule and the route are all
   in place, so widening the fold is a fold change, not a contract change.
3. **Block ids are one ordinal lower than TypeScript's.** The id rule is
   `${section.sections.length}-${kind}-${key}`, and TypeScript's array holds its prompt section at
   index 0 from the constructor. This fold has no prompt section, so the root flow's first tool
   segment is `1-tool-7` where TypeScript prints `2-tool-7`. Stable across live and replay, and
   internally consistent with this build's `s{ordinal}` section ids (T4's recorded deviation).
4. **A result-only frame settles no segment.** TypeScript's `updateToolBlock` returns when there is no
   block to update (`:1065`); the same rule here means a `tool_result` whose `tool_call` was never
   folded renders as a step row (T4's rule) and adds nothing to the bar.
5. **A pending segment is consumed even on a mismatch.** `pending_block` pairs a result with the
   segment the last call opened; when that segment belongs to another flow the entry is dropped rather
   than left to settle a later, unrelated result.

### Facts a later stage must not re-derive

* The listing rule lives in the catalogue (`UNLISTED` / `is_listed` / `listed_entries`), NOT in a
  per-row field: `ENTRIES` stays the generated manifest projection, and the two read surfaces
  (`summaries` for `/tools`, `catalogue_summaries` for a session toolbox) differ by exactly the four
  withheld names.
* The context bar is METADATA ONLY: no `text`, no `preview` on a segment. A segment names the
  recorded range `[eventFrom..=eventTo]`, and `api::turns::build_turn_block_detail` reads those bytes
  out of the journal. Anything that puts text on a segment breaks the wire bound the contract is built
  around (`turn-display.ts:397-410`).
* `display_chars` is the only character measure in this crate. A new bound that counts code points
  disagrees with TypeScript on any astral-plane text.
* A duplicate `POST .../tools` is a REPLACE, not a conflict, for a CREATED name; the 409 is reserved
  for a name owned by the catalogue or the harness, which this port cannot override.

### Verification (T7b's last run)

`cargo fmt -- --check`, `cargo clippy --all-targets -- -D warnings` and `cargo test --no-fail-fast`
in `packages/typecrate/harness`: **261 passed, 0 failed** across 13 targets (56 lib, 5 bin, 15
`data_plane`, 23 `foundation`, 17 `http_host`, 17 `http_sessions`, 15 `projector`, 27 `store`, 4
`store_restore`, 21 `stream`, 24 `tools`, 24 `transport`, 13 `turn`).

`cargo check --locked --target wasm32-unknown-unknown` in `packages/typecrate/services` is clean, and
`yarn vite-node scripts/check-playground.ts` is 122/122. `cargo test --locked` there is 71 tests with one
expected failure: `tests/harness_gateway.rs::health_the_empty_page_a_created_session_and_the_catalogue_reads_answer_through_the_gateway`
pins `GET /v1/harness/tools?limit=100` at **35** rows, and fix 4 makes the listed surface **31**. The
assertion belongs to a services test file, which T7b's brief did not put in scope - it needs the same
15 → 18 style fixture move as the playground checker (35 → 31 rows, `limit` 35 → 31, and the default
page's "25 of 31" cursor arithmetic).

The thirteenth finding - the lowest-priority group of the audit list - was not attempted: each item in
it needs an input channel the current seams do not carry (an agent-results registry behind
`TurnSummary.blocks`, the instruction-source snapshot reaching the projector, and the two remaining
`edit` matching tiers), and the stage's rule was to close the listed defects without redesigning.

## T9 - the runtime-support gate, the route-table pin, and the documentation honesty pass

An independent verification found three things: a `worker` execution mode that was accepted and
advertised but never provided (turns silently ran inline), no test that referenced the route table, and
documentation that had drifted. No architecture changed.

### What landed

| # | Change | TypeScript authority | Test |
| --- | --- | --- | --- |
| 1 | `runtime::validate_supported_execution(&ServerConfig)` + `runtime::SUPPORTED_EXECUTION_MODE`: a deployment whose `thread_execution` or `io_execution` is not `inline` is refused with a 400 that names the value AND the variable, and both knobs are reported in one pass. Called as step 2 of `build_runtime`, i.e. from `runtime_for`/`runtime_for_with` before the first filesystem read. | `workers/capability.ts`, `workers/io-client.ts:282`, `sessions.ts:1513-1516` - TS aborts on an unavailable isolation lane, it never downgrades to inline | `tests/runtime_execution.rs::the_default_inline_deployment_is_supported`, `a_worker_thread_lane_is_refused_with_the_support_sentence`, `a_worker_io_lane_is_refused_with_the_support_sentence`, `both_worker_knobs_are_refused_in_one_pass`, `anything_but_inline_is_refused_and_the_value_is_quoted` |
| 2 | `runtime::runtime_for_with(&Path, ServerConfig)` - the test/embedder seam - over a new private `cached_or_build`, so the "one build per root, a failed build is not cached" rule has ONE implementation. `build_runtime` now takes `(root, environment, config)` instead of reading the environment itself. | `runtime.ts:296-308` (a refused creation leaves nothing cached) | `tests/runtime_execution.rs::the_runtime_refuses_a_worker_deployment_before_touching_the_disk`, `the_runtime_refuses_an_io_worker_deployment`, `an_injected_configuration_passes_the_same_gate`, `the_default_deployment_still_starts_and_serves_the_mount` |
| 3 | The standalone executable refuses an unusable deployment BEFORE binding: `startup_support_check()` (config load + support gate) runs in `main` after `--help`, prints `typecrate-harness-server: <refusal>` on stderr, and exits 1 with no banner. `HELP` gained the RUNTIME EXECUTION section. | `start.ts` - the TS start throws on a bad runtime configuration, and node reports an uncaught startup failure as exit 1 | `src/bin/server.rs::the_default_deployment_passes_the_startup_support_gate`, `a_worker_deployment_is_refused_before_the_bind`, `help_states_that_a_worker_deployment_is_refused_before_the_bind`; end-to-end: `tests/runtime_execution.rs::the_standalone_executable_refuses_a_worker_thread_lane_before_binding`, `the_standalone_executable_refuses_a_worker_io_lane_before_binding`, `the_standalone_executable_starts_the_default_inline_deployment` |
| 4 | The gateway answer for a worker deployment is the refusal's own status: the runtime is resolved at dispatcher step 2, so EVERY mounted route (and even an unknown path) answers 400 until the environment is fixed. | `service.ts:515-528`, `:553-556` ("a rejected runtime creation should answer before any body work") | `tests/worker_execution_http.rs::a_worker_deployment_answers_every_mounted_request_with_400` |
| 5 | `tests/routes.rs` - the route table pinned against `shared/harness-api.ts:54-100` and `api.ts:3925-3974`. | the contract's own tables | 6 tests; see "The dispatcher order is the contract" in T5a for what each one pins |
| 6 | Documentation corrected: the services test count (71-with-one-expected-failure -> **96 passed, 0 failed**, `tests/harness_gateway.rs` pinning **31 LISTED** rows), the wasm claim (the harness lib is **excluded** from the wasm32 build - `cargo tree --target wasm32-unknown-unknown` resolves zero `typecrate-harness` packages - not "linked into" it), the standalone flags (`--host`/`-h`/`--port`/`--database-root`; `--addr` is the services gateway's spelling and THIS binary rejects it with exit 2), the default database root (`<repo>/../temporary/dump`, i.e. three levels up to the repo root and then one above it), the route-table owner (`tests/routes.rs`, not `tests/foundation.rs`), the tool counts (31 listed / 35 catalogue / 21 executable arms = 19 catalogue tools + `task` + `actionRequest`), the stream vocabulary (**18** display-op kinds, `harness-stream.ts:142` - not 64), the banner description (this bin has no LAN probe - that is the services banner), the shared-default-data-root warning, and `src/lib.rs`'s "STILL TO PORT" list (the `*-route.rs` wiring shipped with T6). `package.json`'s `#rust` note now describes a real listener. | - | the numbers in "Verification" below |

### Why the gate is NOT in `load_server_config`

`config::load_server_config` is a faithful port of `config.ts`, and it is also the channel that
REPORTS a deployment: `GET /config` prints `runtime.thread_execution`, and the config tests feed it
explicit environment maps. Refusing `worker` inside the parser would make the value unreportable and
would break the loader's contract for every caller that only inspects settings. So acceptance stays
the parser's business and SUPPORT is a separate, named gate in `runtime.rs` - which is also the only
place that knows what this build actually provides.

### Facts a later stage must not re-derive

* A refusal from the gate is a `bad_request` (400), and a failed runtime build is never cached
  (`cached_or_build`), so a fixed environment starts on the next request without a restart.
* The standalone exit code for an unusable deployment is **1** (could not serve), not 2 (bad usage):
  the flags were valid, so restarting will not help and the environment edit will.
* Tests cannot write the process environment - `set_var` is `unsafe` in edition 2024 and
  `[lints.rust] unsafe_code = "forbid"`. Everything therefore either passes an explicit map to
  `load_server_config`, injects a `ServerConfig` through `runtime_for_with`, sets the CHILD's
  environment via `Command::env` (`CARGO_BIN_EXE_typecrate-harness-server`), or points
  `environment::set_harness_environment_path` at a `.env` fixture.
* The `.env` route leaks: dotenvy fills the PROCESS environment when it loads a file, and nothing can
  undo it from safe code. That is why `tests/worker_execution_http.rs` is its own test binary with one
  test - the leak cannot reach a test that reads `HARNESS_*`.
* `contract::RuntimeSettings` still reports whatever the deployment stated, including `worker`: the
  gate stops the START, it never rewrites the reported configuration.

### Verification (T9's last run)

`cargo fmt -- --check`, `cargo check --all-targets`, `cargo clippy --all-targets -- -D warnings` and
`cargo test --no-fail-fast` in `packages/typecrate/harness`: **283 passed, 0 failed** across 16 targets
(56 lib, 8 `bin/server`, 15 `data_plane`, 23 `foundation`, 17 `http_host`, 17 `http_sessions`,
15 `projector`, 6 `routes`, 12 `runtime_execution`, 27 `store`, 4 `store_restore`, 21 `stream`,
24 `tools`, 24 `transport`, 13 `turn`, 1 `worker_execution_http`).

In `packages/typecrate/services`: `cargo fmt -- --check` and `cargo clippy --all-targets --locked --
-D warnings` are clean, `cargo test --locked --no-fail-fast` is **146 passed, 0 failed** (37 lib, 26
`bin/server`, 1 `api`, 29 `discovery`, 8 `harness_gateway`, 6 `logging`, 5 `server_process`, 34
`server_http`), and `yarn vite-node scripts/check-playground.ts` is **137/137**. The `logging` and
`server_process` targets, the log-line unit tests inside the lib (`src/logging.rs` and
`src/server/request_log.rs`, one of which now pins the "a write failure is dropped, not panicked"
guarantee), and `bin/server`'s ONE behavioural test for it (`the_request_line_is_a_route_layer_fact`)
are the per-request log line (`tests/logging.rs`, `tests/server_process.rs`): the gateway's
`Incoming request: [GET] http://host/path` line, which the binary used not to print, plus the
`tracing` subscriber that makes the compiled-in provider's own events reach a terminal. What the
other two new `bin/server` functions add (`help_documents_every_line_a_start_prints`,
`help_lists_every_variable_the_binary_reads`) is `HELP.contains` assertions on documented text - the
same kind the pre-existing `--help` tests already make - so "3 extra tests" overstates it: one
behavioural test, two documentation pins. The wasm claim in the paragraph above is **moot rather
than merely untrue**: this tree removes the wasm target outright (`Cargo.toml` is a native-only
`crate-type = ["rlib"]`, and `package.json` has no `wasm:check` / `build:wasm` / `verify:wasm`
left), so `cargo check --target wasm32-unknown-unknown` is never run here at all - "stops inside
`mio`/`getrandom`" was an intermediate state on the way to that removal. T7b's
"71 tests with one expected failure" paragraph above is the state AT THAT RUN; the `harness_gateway`
pin has since moved twice - 35 rows, then the 31 LISTED rows, and now **32 LISTED rows over the 36
generated** (`packages/typecrate/services/tests/harness_gateway.rs:586-612`), which is what the
gateway test asserts today.

Smoke check of the standalone abort, with `HARNESS_THREAD_EXECUTION=worker` in the shell:

```text
typecrate-harness-server: Invalid runtime settings: thread_execution "worker" is not supported in this
Rust build; only "inline" is available. Unset HARNESS_THREAD_EXECUTION or set it to "inline" - this
build never runs a "worker" deployment inline silently.        (exit code 1, banner never printed)
```



---


## T10 - the plugin uplift (`plugins`, `api/plugins`, `store`, `persistence`, `contract`, `config`)

The server contract moved under this port: `@underload/harness` gained the Harness Plugin System
(the `plugins` / `plugins/{plugin_id}` pair of `shared/harness-api.ts:67-68`, between
`toolsByToolIdExecutions` at `:66` and `models` at `:69`, plus `server/plugins.ts`; and a new provider
default model at `server/config.ts:111`). The reference
package is UNTRACKED in this repository, so the uplift cites files and lines, never commit ids -
those are the only stable cross-references available for `packages/underload/**`. The Rust harness is the
server the underload front-end talks to, so the front-end's Plugins pane was dead against this
endpoint: two routes, five DTOs, the boot link, and the durable overrides were missing. T10 closes the
gap and fixes three cheap contract drifts the same uplift carries.

### What the uplift is, in one paragraph

`GET /v1/harness/plugins` answers the built-in catalogue - each row carrying the plugin's OWN declared
metadata beside the values currently in force - and `PATCH /v1/harness/plugins/{plugin_id}` edits those
values, answers the whole row again, and is durable before the answer. There is no enable/disable
verb, no stream update kind, and no per-plugin subresource beyond the row: plugin loading is
auto-scanned in TypeScript, so the only thing an operator can change is a setting.

### The decisions a later stage must not re-break

* **The catalogue is a `static`, not a scan.** `src/plugins.rs::BUILTIN_PLUGINS` is the Rust shape of
  the GENERATED `src/plugin/manifest.ts` *(now `src/engine/plugin/manifest.ts`; and as of 2026-11-27 the
  table is THREE rows - `async-ping`, `context-compaction`, `context-trimmer` - still path-ascending, so
  the rule below is intact and only the count grew)*: the same two rows, in scan order (`async-ping` before
  `context-compaction`, path ascending), with the metadata each `*.plugin.ts` declares copied verbatim.
  Order is contract-visible - the page renders in it and the 404 sentence joins those names - so a
  reordering is a wire change, not a refactor. It is `static` rather than `LazyLock` because `Value` is
  not const-constructible and the descriptor defaults are `DeclaredDefault`; the price is one enum, the
  gain is that no request can ever see a different catalogue than the next.
* **Hooks ARE wired now (corrected 2026-12-05; issue 0017 closed).** *(Status 2026-11-27 said the host
  had landed but no `src/` code called `run`; that wiring is now present.)* The store's pump
  (`src/store/turns.rs` `pump_loop` -> `dispatch_turn_before`) drives `PluginHost::run` for
  `turn.before` / `turn.after` / `run.finished` / `run.failed` / `thread.idle`,
  `src/store/plugin_runtime.rs` supplies the real `PluginRuntime`, and `context-compaction`'s
  summarize lane slice (`src/plugin/context_compaction.rs`) plus `async-ping` are Rust `Plugin` impls.
  What remains true from the original decision: `context-trimmer` is metadata only, the rest of the
  compaction machine is not ported (`README.md` Deviations item 16), and the contract the UI consumes
  is still metadata + values + validation + durability; the added half is production dispatch.
* **The plugin store lives inside `StoreInner`.** `state.json` has exactly one writer
  (`Store::database_of` → `persistence::write_harness_database`), so owning the overrides inside the
  guarded store is what makes a settings patch durable in the SAME atomic commit as the sessions
  around it - and it means a session mutation can never silently drop the operator's overrides. A
  second store with a second writer would let the two documents race.
* **The revision is the store's counter, not a hub counter.** `plugins` is not a `StreamResourceKind`
  in the contract, so `GET /plugins` quotes `Store::plugin_revision()` (one bump per accepted patch,
  starting at 0, never persisted: `plugins-api.test.ts` proves a restart keeps the VALUE and resets the
  counter). No publish, no stream frame: the pane rereads on open and on save.
* **The list route stamps NO `X-Harness-Revision`.** `api.ts getPlugins` calls `json(200, pageMeta(...))`
  with TWO arguments - the figure rides the page body only - exactly like `GET /harnesses`
  (`api.ts:1503-1509`), which this port already pinned at T7b. `patchPlugin` DOES pass the third
  argument (`:2020-2022`), because there the figure is the result of the write. The brief left this
  open ("whether the plugin list stamps the header"); the TypeScript source and its test
  (`expect(page.headers).toEqual({ [EPOCH]: epoch })`) settle it.
* **`null` means reset, and a reset is a write.** An explicit `null` drops the key's override so the
  DECLARED default applies again, and it bumps the counter like any other accepted patch. A plugin
  whose overrides are all gone keeps no entry, so `state.json` carries neither `{}` nor `null` - and
  with no overrides left at all, the `pluginSettings` member is omitted entirely.
* **Validation lives at the write edge; the read edge stays permissive.** `min`/`max` are enforced
  because they are the bounds the plugin published; `step` NEVER is, because refusing `1500` on
  `step: 1000` would make the API stricter than the runtime that has to live with the value. A numeric
  STRING is accepted and normalized to a NUMBER (a query parameter or a form legitimately carries one,
  and TypeScript's read path accepts it too); a string setting accepts a string only; a boolean setting
  accepts a boolean or the two words, trimmed and lower-cased.
* **A patch is all-or-nothing, and the store refuses before it mutates.** One bad key refuses the
  whole document, moves no counter, and writes nothing - the same rule `PATCH /config` follows. A
  plugin lookup comes FIRST: an unknown id is a 404 even when the body is also wrong.
* **A failed durable write leaves the value applied and answers 500.** `sessions.ts:1848-1851` states
  why: every running session was handed the value the instant it was applied, so rolling it back would
  report a failure the process does not have. `tests/plugins.rs` pins it by turning the rename target
  into a directory.
* **`pluginSettings` is additive and does NOT bump `HARNESS_DATABASE_VERSION`.** Still `1`. The loader
  is STRICT about shape - a nested object or an array names the exact slot and aborts the boot, which
  is the persistence rule for every other member of this document - and LENIENT about identity: a
  plugin or a key this build no longer declares is dropped by the restore, as is a stored value that
  now violates its bounds. Empty maps normalize to absent on load, because the writer never emits `{}`.
* **Settings PATCH durability goes through `runtime.save()`, not `store.save()`.** Since T21-B6 the
  store's `database_of` is the ONE canonical whole-document builder: it reads the session rows and
  every host member (`registry`, `deleted`, `globalSettings`, `pluginSettings`, the live
  `toolSettings`) from a single `StoreInner` view, so an ordinary session commit carries the same
  members a host write does. `runtime.save()` moves the runtime's live host view into that view via
  `Store::commit_host_view` and publishes it under the `save_gate`, which serializes host
  publications through the document write. `commit_host_view` is transactional on failure (T24): it
  restores the complete previous host view before releasing the store guard, so a concurrent session
  commit cannot observe or persist a value whose own route answered 500. The store release/reacquire
  order (`host lock -> store lock`) is unchanged. Concurrency evidence for this path is a stress test
  plus a deterministic write-failure test; neither is a claim of formal race freedom.

### The three cheap contract corrections (R7)

| Drift | Contract | This build after T10 |
| --- | --- | --- |
| `limits.tool_result_bytes` | `262144` (`harness-api.ts:216`, `harness.swagger.yaml:243`) - **the figures on this row are as of T10.** The contract figure is 32768 at `src/engine/shared/harness-api.ts:218-234` (`HARNESS_SERVICE_LIMITS.tool_result_bytes`), mirrored in `src/harness-server.swagger.yaml`, and this build is AT parity: `MODEL_TOOL_RESULT_BUDGET_BYTES = 32 * 1024` with `PUBLISHED_TOOL_RESULT_BYTES` DERIVED from it (`src/contract.rs:141`/`:148`, pinned equal by `tests/foundation.rs`). *(SUPERSEDED 2026-11-28: the currency gap closed - `src/payload.rs`'s `model_payload_bytes` gates in escaped payload bytes exactly as the reference does, the file tools charge the same function, and the residuals are listed under the constant in `src/contract.rs`.)* See "Audit re-verification - 2026-11-27". | the boot document publishes `contract::PUBLISHED_TOOL_RESULT_BYTES = 262_144`; the ENFORCED budget stays `MODEL_TOOL_RESULT_BUDGET_BYTES = 65_536` until the tool stage widens (Deviations item 17), and both figures are asserted so the gap cannot drift |
| `ThreadSummary.status` | `"idle" \| "running" \| "paused" \| "stopped"` (`harness-api.ts:1481`) | `ThreadLifecycle::Paused` exists, `store::lifecycle_str` / `store::read::parse_lifecycle` carry the word, and a `paused` record no longer collapses into `Idle`. The `?status=` FILTER vocabulary stays the contract's three (`api.ts:3497`), so `?status=paused` is still a 400 there |
| `HarnessInstructionSummaryEntry.source` | `"catalogue" \| "global" \| "harness" \| "session"` (`harness-api.ts:451`) | `InstructionSource::Session` exists, so a session-defined member's provenance parses instead of failing the read. This port models provenance as ONE enum, so the two narrower TypeScript members (`:547`, `:594`) accept the extra spelling on the way in and never emit it - an accepted superset, stated on the enum |
| default model | `local/basalt` (`config.ts:105-111` - the file is `src/server/config.ts`, and the constant sits at `:278` as of 2026-11-27) | `config::DEFAULT_MODEL`, the boot reset target of `PATCH /config {"model": null}`, and `apply_config_patch`'s reset all moved with it; the base URL is unchanged |

### Test inventory

* `tests/plugins.rs` - 15 real-HTTP tests over the library router: the exact catalogue rows (all nine
  members, both descriptors, the effective values), paging + `q` (including the hooks are NOT in the
  haystack, and a foreign cursor is the 400), the two 405 sentences with a percent-decoded path, the
  write with its header revision and its `state.json` delta, numeric-string normalization and integer
  spelling, the `null` reset, every refusal sentence (unknown plugin / key / value / empty patch /
  unknown body field / non-object body, with "a refusal wrote nothing"), the non-object `settings`
  spread shapes, three boots of durability, the lenient restore (retired plugin, retired key, foreign
  key, out-of-bounds value), the strict shape (both slot-naming messages), the 500-with-value-applied
  write failure, and the store projection the routes are built on.
* `src/plugins.rs` `mod tests` - 10 unit tests for the rules the SHIPPED catalogue cannot reach over
  HTTP: the integer-spelling helpers, `Number()` coercion (including `0x10` / `0o17` / `0b101` / a
  blank text), the `string` and `boolean` branches (neither shipped plugin declares one, so an HTTP test
  would be fiction), `max` enforced with `step` NOT enforced and both bounds inclusive,
  all-or-nothing, the `null` reset dropping an empty plugin map, catalogue-ordered snapshots, and
  restore leniency.
* `tests/routes.rs` - 6 tests, now pinned at 47 templates / 66 operations with the new verb split, and
  the two plugin templates at their contract positions between `toolsByToolIdExecutions` and `models`.
* `tests/foundation.rs` - the published-vs-enforced budget pair, `local/basalt` as the loader default
  and the advertised `defaults.model`, and `the_uplifted_vocabularies_are_accepted_not_folded` for the
  four thread statuses and the four instruction sources (parse AND print, and the store's two
  lifecycle directions round-trip them).
* `tests/http_host.rs` - the boot document's `limits` and its ten `links`, with `plugins` among them.

### Follow-ups this stage deliberately left open

1. A plugin HOST (a module loader plus the hook bus) would make `async-ping` and
   `context-compaction` actually run, and would then need the live provider that
   `sessions.ts buildHarness` hands every harness. Nothing in the HTTP contract changes when that
   lands, which is the point of porting the surface first.
   **Status 2026-12-05: INTEGRATED (issue 0017 closed).** The bus, host and seam are ported, the
   store's pump drives `PluginHost::run` for the five lifecycle hooks, `src/store/plugin_runtime.rs`
   is the real `PluginRuntime`, and `async_ping` + `context_compaction`'s summarize lane slice are
   Rust `Plugin` impls. What remains open is the REST of the compaction machine and a
   `context-trimmer` module; the trigger is the RUN boundary, not every model round. `README.md`
   Deviations item 16.
2. Widening `MODEL_TOOL_RESULT_BUDGET_BYTES` to the contract's 256 KiB belongs to the tool stage: it
   changes what a model is shown, and `tests/tools.rs`'s budget envelope moves with it.
   **Closed 2026-11-27, and not in the direction this row expected.** The cap is `32 * 1024` and the
   published figure is DERIVED from it (`src/contract.rs:141`/`:148`), because the contract figure is
   32768, not 262144 - see the R7 row above. The gap that was LEFT - the measurement currency -
   closed on 2026-11-28: the gate charges escaped payload bytes (`src/payload.rs`
   `model_payload_bytes`, the port of `modelPayloadBytes`, vectors ported from
   `payload-bytes.test.ts`), the file tools charge that same function against allowances that have
   already paid for the result's own scaffolding (`read_result_overhead`, `glob_page_allowance`,
   `grep_page_allowance`, `file_list_allowance`), and `READ_CONTENT_BUDGET` IS the cap rather than
   sitting above it. `tests/tools.rs` proves `read`/`glob`/`grep`/`files` pages at the ceiling are
   DELIVERED, not JSON-refused, with every page size derived from the exported allowances. The
   residuals (an unpaired surrogate is rejected by `serde_json` at parse time rather than priced as
   the `\udXXX` escape TS writes; the crate pricing its own serializer rather than `JSON.stringify`)
   are stated under the constant.
3. A session-defined created agent would make `InstructionSource::Session` a value this build EMITS,
   not merely accepts - the same hole "still to port" already records for the created-tool module host.

### Verification (T10's last run)

From `packages/typecrate/harness`: `cargo fmt -- --check`, `cargo check --all-targets`,
`cargo clippy --all-targets -- -D warnings` and `cargo test --no-fail-fast` are all clean - **309
passed, 0 failed** across 17 targets (66 lib - 56 before, +10 for `src/plugins.rs`'s write-edge units;
8 `bin/server`, 15 `data_plane`, 24 `foundation`, 17 `http_host`, 17 `http_sessions`, **15 `plugins`**
(new), 15 `projector`, 6 `routes`, 12 `runtime_execution`, 27 `store`, 4 `store_restore`, 21 `stream`,
24 `tools`, 24 `transport`, 13 `turn`, 1 `worker_execution_http`). The T9 baseline was **283 passed,
0 failed**, so every one of those 283 still passes with the default model, the published budget and the
route table moved underneath it.

`packages/typecrate/services` was NOT touched by this stage and needs no change: its
`endpoint/harness/harness-route.rs` bridge mounts `ANY /v1/harness/{*rest}`, so the two new routes are
reachable through the gateway as soon as the harness crate builds - `cargo check --lib` in that package
compiles the uplifted harness cleanly. Its own `cargo test` currently fails to BUILD for a reason
unrelated to T10: the working tree's uncommitted `src/bin/server.rs` has a `match`-arm type error in the
SIGTERM handler (`Option<()>` vs `()` at `src/bin/server.rs:633-639` of that day’s tree; the same handler is `src/bin/server.rs:378-414` in the tree today, and this package has not been re-compiled here, so NO claim is made about whether the error still reproduces). That file is outside this
stage's ownership, so the failure is reported rather than fixed.

## Contract resync - the published display lane (`ContextBlock.lane`) - 2026-11-11

Issue 0017 (former path `packages/underload/harness/docs/issues/minor-rust-port-context-lane-drift.md`,
file deleted when the issue closed 2026-12-05) recorded the display lane as the ONE published field
this port had not caught up with. Its 2026-11-11 update claimed steps 2-4 of the proposal had landed
and only the contract field was left; the field had not landed and neither had the event half of step
3. The lane-raise half closed on 2026-12-05 (see "What landed after the sections above", item 1). This
section remains the spec-sync record for the field itself: what it is, where each TypeScript rule now
lives in Rust, and the facts a later stage must not re-derive.

### What landed

* `contract::ContextBlock::lane: Option<u64>` (`src/contract.rs:3029-3076`, the field at `:3050`),
  `#[serde(default, skip_serializing_if = "Option::is_none")]`, positioned between `section_id` and
  `name` - the position the generated TypeScript uses (`src/shared/harness-api.ts:3299-3320` puts
  `lane?` at `:3320`, directly after `sectionId` at `:3309`) and the order
  a TypeScript-written document already carries. Swagger `harness.swagger.yaml:8122` publishes
  `integer` + `minimum: 0` + "absent means lane 0", so the Rust spelling is an `Option`: `None` is what
  "the producer said nothing" looks like, and `LaneStamp::read_as` is what turns it into the number 0.
  A `TurnBlockDetail` flattens a `ContextBlock` (`src/contract.rs:3104-3106`), so the block-detail route
  round-trips the lane with no extra work. The lane is NOT a patch key: the fold's `context:set` path
  builds its patch as a map of the mutable fields only (`src/projector.rs:1448-1471`), and this crate
  has no `ContextBlockPatch` struct to grow.
* `src/projector.rs` - the lane is now stamped at the fold's ONE `context:add` mint point
  (`add_block:961-980`, through `with_lane:450-463`). Before this pass `with_lane` had exactly one
  caller, `add_block_with_lane`, which is the NON-event seam: the turn's starting lane reached the
  prompt, instruction and steer segments (the three seams at `:516`, `:547`, `:576`), while the two
  event-driven mint sites (`tool`, `:1343`; the `done` answer fallback, `:1593`) called `add_block`
  directly and so minted an UNLANED segment. The consequence was visible in the recorded fixture: a
  post-compaction turn's prompt sat on row 1 while
  its tool segments, whose events carried `lane: 1`, sat on row 0 - the exact live-vs-replay divergence
  the lane exists to prevent. `add_block_with_lane` (`:587-598`) now swaps `event_lane` for the turn's
  lane, delegates to the same mint point, and restores the previous value, which is what keeps the two
  sources (`turn-projector.ts:1435 laneOfEvent` vs `:1441 laneOfTurn`) from being conflated while
  leaving exactly one writer.
* Nothing else moved. A lane-0 or unlaned fold still writes no key, so the 15 `projector`, 17
  `http_sessions`, 27 `store`, 4 `store_restore`, 21 `stream` and 13 `turn` tests - every one of which
  folds lane-free scripts and several of which assert the ABSENCE of a `lane` key
  (`tests/http_sessions.rs:1322-1325`) - pass unchanged.

### The fixture, and what it can and cannot prove

`tests/fixtures/lane-compaction/` vendors the recorded bytes the issue names
(`Temp/fixtures/harness/lane-compaction/`, git-ignored and therefore disposable): `MANIFEST.md`,
`lane-evidence.json`, `turn-displays.json`, `threads-after.json`, `durable/state.json` and
`durable/events.d8aa98d7-1886-4d3f-a6db-f4869a6623d4.jsonl` - about 250 KiB, the same vendoring move
`src/plugins.rs:47-50` describes for the plugin-catalogue fixture. A test that compared Rust output with
`Temp/` would pass on the authoring machine and vanish in a fresh clone.

The fixture proves the two-row case: the seed turn's `0-system-instructions` / `0-user-prompt` carry no
lane key (that turn started on lane 0) while the segments its lane-1 events opened carry `lane: 1`, and
the compaction turn - `turns[1].lane = 1`, `core.threads[0].contextLane = 1` - carries a WRITTEN `1` on
every segment including its prompt. This build mints 4 of the recorded 10 segments and 2 of the
recorded 4: a streamed `reasoning`/`text` window becomes a prose NODE here, not a bar segment per
window (`README.md` "Context bar", `src/projector.rs:1399-1403` folding deltas through `fold_prose` and
the answer-segment note at `src/projector.rs:1676-1680`), so the six prose segments are absent
from its output. Parity is asserted over every segment the fold DOES mint, ids and lanes included, and
the recorded tables are pinned as literals in the test so a swapped fixture cannot quietly weaken the
comparison.

### Tests

`tests/context_lane.rs` - 11 tests: the contract decode/encode both ways (present, absent, `0`
accepted, negative / fractional / text / boolean refused, and the same through the flattened
`TurnBlockDetail`); the journal's 337 records read back with their 336 stamps and re-print byte-identically;
the checkpoint's per-turn and per-conversation lanes plus the round-tripped shape; the fold's lane table
against the recorded displays for BOTH turns; the restored store's replay of the same document, the
conversation counter a restarted recorder reads (`context_lane_of`), and the events page's verbatim
stamp; the live `context:add` ops (stamped, and no `context:set` patch ever carries a lane); the
lane-free fold reproducing the lane-bearing fold byte for byte with the lane keys removed; and the
snapshot reader's accept/refuse pair with the written-`0` normalization.

### Facts a later stage must not re-derive

1. `serde_json::Map` under `preserve_order` removes a member with a SWAP-REMOVE: the LAST member moves
   into the freed slot. A test that removes a `lane` key to compare against a pre-lane document must
   REBUILD the map (`tests/context_lane.rs::strip_lane_keys`), or the comparison measures the removal
   mechanics instead of the fold.
2. The TypeScript journal line is `{type, v, turnId, index, at, event}` (see the fixture's
   `durable/events.*.jsonl`), and THIS writer emits that shape: `journal_event_line`
   (`src/journal.rs:144-153`, appended through `journal_line` at `:440`) puts `type` and `v` first, and
   the module doc (`src/journal.rs:74-80`) states that the legacy Rust envelope
   `{version, sequence, timestamp, event}` — what this file wrote before the uplift — has no `v` and is
   NOT accepted on read, reported the way TS reports it (`unsupported journal version undefined`). An
   earlier state of this item said the reverse: that `journal::journal_event` (`src/journal.rs:104-112`
   then) wrote the legacy envelope and a TypeScript-written journal read back as ZERO records. That is
   false today — the per-file `sequence` counter and its `expected event sequence N` report are gone
   (`src/journal.rs:45-46`), so nothing filters on a sequence. The fixture's events load through
   `state.json`'s per-turn `events` array, which is the same `SessionTurnEvent` shape; the `.jsonl` half
   is exercised at the record-decode level only, so do not claim journal-file interoperability from
   these tests until one folds a TS-written `.jsonl` end to end.
3. `store::restore_threads` (`src/store/mod.rs:2622`, decoding through `core_of` at `:2614`) is TOLERANT by design: `core_of` swallows a
   failed decode, so a `core.threads` carrying a bad `contextLane` restores as an EMPTY roster rather
   than refusing the load. TypeScript's `core/snapshot.ts:758-763` `readThreads` THROWS. What this build
   does refuse is the lane at the typed record boundary (`persistence::HarnessThreadRecord::context_lane`
   is a `u64`, so `-1` / `2.5` / `"2"` are decode errors) and the per-turn lane in
   `persistence::validate_document` (`.lane must be an integer >= 0.`, `:1194-1198`).
4. The doc comment at `src/persistence.rs:846` attributes the `contextLane` sentence to
   `persistence.ts:1201`. TypeScript's `server/persistence.ts` has NO `contextLane` clause at all (zero
   matches), and the rule that does exist lives in `core/snapshot.ts:758-763` under the label
   `snapshot.threads` (`:950`), not `core.threads`. The cite is stale; the behaviour it claims is real
   but lives one module over.
5. A conversation row publishes no lane and no `contextLane` (the fixture's own `threads-after.json`
   row is pinned whole in the test to prove it). Restored threads from a TypeScript document are also
   invisible to `SessionState::host_thread_records` (`src/store/read.rs:132-138`), which filters on
   `origin == "host"` while `readThreads` never reads an `origin` - use `store::restore_threads` when a
   test needs the durable roster of a foreign-authored session.

### Follow-ups this pass deliberately left open

1. **Proposal step 5 — CLOSED 2026-12-05 (issue 0017).** The summarize pass is the only producer of a
   lane bump (`src/plugins/context-compaction.plugin.ts:1059-1113`). The port now RAISES, persists,
   keeps and reverts a lane: the production pump drives `turn.before`, the store-backed runtime writes
   the durable `contextLane`, and `src/plugin/context_compaction.rs` implements the summarize lane
   slice. The limits recorded there still hold: the trigger is the RUN boundary, not every model
   round, and the rest of the compaction machine (per-model trigger, overflow, exclude prune, range
   finalize, continuation nudge) is not ported.
2. **Prose bar segments.** Until a streamed prose window mints its own segment, a lane-1 turn's Rust bar
   holds only the tool and non-event segments, and parity against a TypeScript display covers that
   subset. The recorded lanes of the prose segments are pinned in `tests/context_lane.rs` so the port
   that adds them has the expected values in front of it.
3. **The journal envelope** (fact 2 above): porting `{type, v, turnId, index, at, event}` is what turns
   "the same records, decoded from a different file" into "the same file".
4. **`restore_threads` strictness.** Making it refuse like `readThreads` is a signature decision
   (`Vec<_>` today, tolerant by design); this pass recorded the difference and pinned both halves.

### Verification (this pass's last run)

From `packages/typecrate/harness` with `TMPDIR` pointed at repo-root `Temp/T7` (cargo 1.99.1 /
rustc 1.99.1):

- `cargo fmt -- --check` - clean.
- `cargo test --no-fail-fast` - **414 passed, 16 failed** across 20 targets. Every one of the 16
  failures is the plugin-catalogue WIP that was already in the tree before this pass: 3 in
  `unittests src/lib.rs` (`plugins::tests::a_restore_drops_what_this_build_cannot_use`,
  `a_rejected_patch_leaves_the_store_untouched`,
  `the_reserved_enabled_key_switches_a_plugin_that_never_declared_it`) and 13 in `tests/plugins.rs`.
  Their assertions are catalogue-shaped, not lane-shaped: `left: Number(3) / right: 2` for the row count
  (`context-trimmer` is an uncommitted addition - zero matches for that id under `git grep
  "context-trimmer" HEAD -- src/plugins.rs`, `src/plugins.rs` is +584/-87 against HEAD while
  `tests/plugins.rs` is UNMODIFIED against HEAD), the "This build ships:" sentence now naming three
  plugins, and `context-compaction` answers carrying `modelLimits` / `enabled` / `minTokens` /
  `safetyTurns` / `mode` plus a `contextLimit` default of `200000`. No failure message mentions a lane.
- The lane target on its own: `cargo test --test context_lane` - **11 passed, 0 failed**.
- Green after this pass, with these counts: `bin/server` 8, `contract_message_flags` 9, `data_plane` 15,
  `foundation` 24, `http_host` 17, `http_sessions` 17, `projector` 15, `routes` 6,
  `runtime_execution` 12, `store` 27, `store_restore` 4, `stream` 21, `tools` 24, `transport` 24,
  `turn` 13, `wave_one` 10, `worker_execution_http` 1.
- `cargo clippy --all-targets -- -D warnings` under rustc 1.99.1 - still SIX findings, at
  `src/core_pruning.rs:76,80,331,541,778` and `src/plugins.rs:904,1598`; none in a file this pass
  touched. They are toolchain-version findings in that stage's own WIP files and were left for that
  stage.

## Audit re-verification - README and knowledge.md - 2026-11-27

### Why this section exists, and what it may claim

Both documents had drifted from the source they describe: the crate restructured its module layout
after the earlier stages wrote their sections, the reference TypeScript package moved its engine under
`src/engine/**`, and three waves landed without a section of their own. This pass re-derived every
public claim from the files, and it is deliberately **cargo-free** (another agent was building, so no
`cargo` invocation was run here). The rule this section follows, and the one `README.md` now follows:
a count is stated only when a checked-in artifact pins it - a `const`, a static's declared length, a
fixture, or a test's NAME - and a figure that only a test run can prove is written as a target list,
never as a total. Numbers that were true at a dated stage stay recorded in that stage's section,
labelled as of that date.

### The path map (older sections cite the pre-restructure layout)

Some paths cited by the stage sections above no longer exist, and the reference package's engine moved
under `src/engine/**`. The sections are left as written - they are the record of what landed where - and
this table resolves them. Verified against the current tree (`find src -type f` and the `src/lib.rs`
module list) and the reference's tree, 2026-11-27.

| Superseded path | Current location |
|---|---|
| `src/paths.rs` | `src/package_root.rs` (133 lines; `default_database_root()` at `:96`). The README cited `src/paths.rs:215` when this pass opened; this file's own "Environment and paths" decisions name the symbols (`package_root()`, `repo_root()`, `default_database_root()`) rather than the file. A line number carried from a `paths.rs` cite belonged to a larger file and must be re-found, not carried |
| `src/routes.rs`, `src/routes/**`, `src/resource.rs`, `src/api/handlers/**` (the README cited the route table living here) | `src/api/mod.rs` (`ROUTES`, `Operation`, `dispatch_operation`) plus 17 area modules under `src/api/` and `mod.rs` - there is no `handlers/` directory |
| `src/turns.rs` **(8 live cites in this file, e.g. `turns.rs:114-298`)** | `src/turn.rs` - 805 lines, so every line range carried with a `turns.rs` cite must be re-found. `tests/turn.rs` is the target; `tests/turns.rs` never was one. `src/store/turns.rs` is a DIFFERENT module and its cites are fine |
| `src/templates/**`, `src/templates/{presets,profiles}.rs`, `src/tool_runtime.rs` | layout drift with no live cite in either document today: the cards are `src/registry/presets.rs` + `src/registry/descriptor.rs`, the profiles are `src/agents/profiles.rs`, and the tool runtime is `src/tools/**` with the seam in `src/ports.rs` (`ToolRuntime`, `ToolExecCtx`, `ToolPolicy`) |
| `src/session.rs`, `src/sessions/**` | no live cite uses those paths: `src/store/session.rs` (the spelling this file's cites use, and it is current) and `src/api/sessions.rs` |
| `src/store/records.rs`, `src/records/**` | **not landed** - there is no record-store module to cite, only the route: `src/api/records.rs` answers the placeholder |
| `src/plugins/**` **(1 live cite here)** | `src/plugins.rs` (the metadata + settings table) and `src/plugin/**` (the host) |
| `src/wasm.rs` | gone - the crate is native-only: `Cargo.toml` says so in its header (`:19-22`) and names no `wasm32`/`wasm_bindgen` target |
| `noobscript-core`, and the `noobscript_core::…` / `src/core/**` paths that came with it | **no crate by that name exists in this repository as of 2026-11-27** - see the note below the table |
| reference `src/shared/harness-api.ts` | `packages/underload/harness/src/engine/shared/harness-api.ts` |
| reference `src/{tools,plugins,plugin,agents,types,core,shared}/**`, `src/harness.ts`, `src/harness-stream.ts` | `src/engine/{tools,plugins,plugin,agents,types,core,shared}/**`, `src/engine/harness.ts`, and `src/engine/shared/harness-stream.ts` / `src/engine/shared/turn-display.ts` / `src/engine/shared/harness-api.ts` (the shared wire vocabulary stayed together under `engine/shared/`; so `src/core/tool-manifest.ts` is now `src/engine/core/tool-manifest.ts`) |
| reference `src/harnesses/**` - `createCoreToolEntries`, `createToolCatalogue` | `src/server/harnesses/**` (`src/server/harnesses/core.ts:76`, `src/server/harnesses/index.ts:112`) - it moved to the SERVER side, not to the engine |
| reference `config.ts` (the R7 row's `config.ts:105-111`) | `src/server/config.ts`; `DEFAULT_MODEL = 'local/basalt'` sits at `:278` |
| reference `src/harness.swagger.yaml` / `harness.swagger.yaml` | `packages/underload/harness/src/harness-server.swagger.yaml` |
| reference `src/server/**` | unchanged - `api.ts` and `api-reads.ts` are still there |

**There is no `noobscript-core` here.** `Cargo.toml` `[dependencies]` lists
exactly axum, tokio, serde, serde_json, base64, uuid, dotenvy, http-body-util, reqwest, futures-util,
regex, thiserror, tokio-util, oxc_parser, oxc_allocator, oxc_span (plus `tokio` with `features = ["full"]`
and `tokio-tungstenite` as dev-dependencies), and `Cargo.lock`'s `typecrate-harness` entry records those
same 17 crates - no `noobscript-core`. `grep` for `noobscript_core` across `src/**/*.rs` returns nothing.
It is not a missing path dependency either: the root workspace's members are `rust/crates/*`, which
holds agentic-harness, godspace-blueprint, godspace-core, noobscript-node (its lib name is `noobscript`),
noobscript-wasm, presource-utility, runtime-data and underload-comfy - and no `Cargo.toml` in the
repository names `noobscript-core`. So the tool seam this crate codes against is its own
`ports::ToolRuntime` (the import at `src/tools/mod.rs:52`), the catalogue is its own
`src/tools/catalogue.rs` (`ENTRIES: [Entry; 36]`, `:103`), and the build prerequisite the README carried
when this pass opened - "`noobscript-core`'s `wasm32-unknown-unknown` build fails in `paths.rs:5`, so
`cargo test` also requires it to be built" - is recorded here as history rather than as a requirement.
The README now states only what the manifest says.

### What the source says today (re-counted 2026-11-27, each from a checked-in artifact)

| Surface | Current fact | Pinned by |
|---|---|---|
| Route table | `pub static ROUTES: [Route; 52]` at `src/api/mod.rs:704`; the `(operation, method)` entries run to `:1062`; the split is GET 42, POST 14, PATCH 11, DELETE 6, PUT 1 | `tests/routes.rs::the_table_carries_the_52_contract_templates_in_the_contracts_order`, `::the_table_declares_seventy_four_operations_with_the_contracts_verb_split`, `::this_build_mounts_every_contract_operation_with_nothing_held_back` |
| Reference table | `HARNESS_PATH_TEMPLATES` is an object of 52 template keys at `src/engine/shared/harness-api.ts:54-107` (keys on `:55-106`) | the same 52 `(id, template)` pairs in `tests/routes.rs` |
| Plugin catalogue | `BUILTIN_PLUGINS: [PluginMetadata; 3]` at `src/plugins.rs:159`, declared in the reference's scan order: `async-ping` (1 settings key - `intervalMs`), `context-compaction` (6 - `contextLimit`, `modelLimits`, `enabled`, `minTokens`, `safetyTurns`, `mode`), `context-trimmer` (12 - `enabled`, `dropSupersededToolCalls`, `dropInvalidToolCallsOnceAnswered`, `invalidOutcomes`, `dropOldThoughts`, `thoughtKeepUnits`, `supersedeMatch`, `dropDuplicateCalls`, `minTokens`, `minThoughtChars`, `safetyUnits`, `maxUnits`) | `tests/plugins.rs::the_catalogue_answers_both_builtins_with_their_declared_metadata_and_values` (the NAME still says "both" while the table ships three rows) plus the settings-count assertions in that file; `src/plugins.rs:1193` and `:1824` are what "in scan order" means |
| Agent profiles | EIGHT, in `src/agents/profiles.rs::shipped_profiles()` at `:283`: general, instruct, research, workspace, reviewer, planner, debugger, summarizer | `tests/data_plane.rs::catalogue_ships_eight_profiles_and_replays_operator_edits` |
| Preset cards | EIGHT in `src/registry/presets.rs::shipped_presets()`: general, instruct, research, workspace, reviewer, planner, debugger, chat. The `chat` card (`:347-355`) reuses the **general** profile with an empty toolbox, and `summarizer` ships as a profile with no card | `tests/data_plane.rs::registry_ships_edits_and_tombstones_the_eight_presets` |
| Tool-result budgets | `MODEL_TOOL_RESULT_BUDGET_BYTES = 32 * 1024` (`src/contract.rs:141`), `PUBLISHED_TOOL_RESULT_BYTES` derived from it (`:148`), aggregate `MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES = 96 * 1024 = 98304` (`:142`) | the `R7` follow-up below is closed on the NUMBERS; the NUMBERS and the CURRENCY are matched as of 2026-11-28 (`src/payload.rs` prices the escaped payload bytes the gate charges, and `READ_CONTENT_BUDGET`/`LIST_CONTENT_BUDGET`/`SEARCH_CONTENT_BUDGET` ARE that cap); the residuals are the lone-surrogate arm and the crate pricing its own serializer, and `tests/tools.rs` proves the four file tools deliver a full page under the cap |
| Projector op kinds | it mints 14 of the contract's 18 - attempt:commit, attempt:discard, context:add, context:remove, context:set, node:append, node:insert, node:set, section:open, section:set, step:set, tail:clear, tail:set, usage - and never mints `turn`, `section:remove`, `node:remove` or `pending:set` | the `"op": "..."` literals in `src/projector.rs`; see the note below about its own header |
| Session records | mounted, answers 500 through `api::records::record_store_missing` (`src/api/records.rs:118-121`); the 404 and malformed-`since` 400 gates run first | `tests/wave_one.rs::the_records_route_runs_its_gates_before_the_placeholder` |
| Integration targets | 19 binaries, one per `.rs` directly under `tests/`: context_lane, contract_message_flags, data_plane, foundation, http_host, http_sessions, plugin_host, plugins, projector, routes, runtime_execution, store, store_restore, stream, tools, transport, turn, wave_one, worker_execution_http | `Cargo.toml` carries no `[[test]]` table and no `autotests` key, so cargo's autodiscovery IS the inventory |

**Two in-crate doc comments now contradict the code they document** (the `.rs` files were out of scope
for this documentation pass, so they are recorded here rather than edited):

* `src/registry/presets.rs:29-36` still announces "TWO CARDS NAME AGENTS THIS PORT DOES NOT SHIP" and
  "this crate ships six profiles". Both halves are stale: `shipped_profiles()` returns eight profiles
  including `general` and `debugger`, and all eight cards name a profile this crate ships.
* `src/projector.rs:13-15` says the op-kind list is complete "apart from `pending:set`". The behaviour
  is the authority: four kinds are never minted, not one. The T7b section's "three kinds" prose is a
  third figure for the same set, and it is also under the behaviour.

### What landed after the sections above, and what they now overstate

1. **The plugin host exists and IS wired into production — corrected 2026-12-05 (issue 0017).**
   `src/plugin/` carries the bus (`mod.rs`), the host (`host.rs`, `PluginHost::run`), the
   tool/provider seam (`context.rs`), settings, hooks, events and diagnostics. This item said
   "no hook runs in production" through 2026-11-27; the wiring has since landed: the store pump
   (`src/store/turns.rs` `pump_loop` / `dispatch_turn_before`) drives `PluginHost::run` for
   `turn.before` / `turn.after` / `run.finished` / `run.failed` / `thread.idle`, the real
   `PluginRuntime` is `src/store/plugin_runtime.rs` (`StorePluginRuntime`), and two shipped policies
   exist (`async_ping` and `context_compaction`'s summarize lane slice). `NullRuntime` survives only
   as the no-op fallback, not as the production implementation. What is still absent is the rest of
   the compaction machine and a `context-trimmer` module; `README.md` Deviations item 16 carries the
   current wording.
2. **A session agent's `role` became a `rank`.** `contract::AgentRank` is the vocabulary (its
   `rank_index_of` / `rank_below` helpers at `src/contract.rs:461`/`:516`), `SessionAgentBinding` carries
   `rank: AgentRank` (`:2564`), the two writable bodies carry `rank: Option<AgentRank>`
   (`CreateSessionAgentRequest` `:2619`, `UpdateSessionAgentRequest` `:2651`), and the harness side
   carries `entry` + `ranks: BTreeMap<String, AgentRank>` (`HarnessCard` `:1860`/`:1864`).
   `api::ROUTES` carries the prefix route - one template,
   `/v1/harness/sessions/{session_id}/agents/{agent_id}/prefix` (`src/api/mod.rs:899`,
   `Operation::GetSessionAgentPrefix`); the reference table gained that entry too. There is NO
   prefix-history and no rank route on either side, so do not expect one.
   The `AgentEntryRole` / `AgentDetailRole` DTOs the T7b section describes are gone, and the reference
   template list gained the prefix route - which is one reason its count is 52 rather than the 45 the
   T5a section pinned. `src/api/session_agents.rs:9-10` still describes the old "the contract has no
   rank field" deviation in its own header; the test names are the authority
   (`tests/http_sessions.rs::the_session_agent_rank_vocabulary_is_the_contracts`,
   `::a_started_conversation_keeps_its_ranks`). `README.md` Deviations item 22 states the finished shape.
3. **`PATCH .../turns/{turn_id}/blocks/{block_id}` is no longer a placeholder.** The 2026-11-11
   section's follow-up 1 says the route "keeps its documented placeholder" and answers 501; the handler
   is now real - `src/api/turns.rs::patch_session_turn_block`, the two-axis write
   (`included`, `reasoningIncluded`) with the contract's guard sentences - and the 501 placeholder test
   is gone from `tests/wave_one.rs`. The current pins there are
   `::the_block_write_shapes_use_the_contract_spellings` and `::the_block_write_guards_answer_before_the_segment_lookup`.
   The route's own comment at `src/api/mod.rs:1019` still labels it "Wave 1", which is the wave that
   mounted it, not a statement about the handler.
4. **The reference moved to persistence v2; this crate is still v1.** `persistence::HARNESS_DATABASE_VERSION`
   is `1`, and the document is still the single `harness/state.json` (`src/persistence.rs:70`/`:77`) the
   T2 section describes. What moved is the OTHER side: the reference has been at **v2** since its shard
   split (`HARNESS_DATABASE_VERSION = 2` at `packages/underload/harness/src/server/persistence.ts:223`)
   and never opens `state.json` (`:31-33`). Neither side migrates a v1 document. On this side the legacy
   roster fields are tolerated on read (`primary: Option<String>`, and `subagents` read as a rank
   statement and dropped on the next write, `src/persistence.rs:174-204`) while `context_lane` stays
   `Option<u64>` (`:936`). `README.md` Deviations item 18 carries the shape and the destructive
   consequence - the reference's commit pass erases `harness/sessions/<id>` as ONE footprint, which is
   the directory this crate writes its journals into.
5. **The `availability` vocabulary is honest per state.** `tools/mod.rs::availability_of` (`:224`)
   fills `availability.hint` from `MISSING_CAPABILITY` (`:78`) for the rows this build lists but cannot
   execute, so a model gets the capability it is missing rather than a bare `missing`. The earlier
   "catalogued-only tools" prose is still right about WHICH rows those are; `README.md` Deviations
   item 23 records the vocabulary.
6. **The session-plugin trio is mounted and answers the catalogue** (`GET .../sessions/{id}/plugins`
   and `GET`/`PATCH .../sessions/{id}/plugins/{plugin_id}`), per-session store included - see
   `README.md`'s "What ships" table. What it does NOT imply is a hook execution: that is item 1 above.

### Corrections to this file's own sentences

These are the places where a reader would take a dated figure for a current one:

* "The route table is `pub static ROUTES: [Route; 45]`" and the "64 operations ... GET 37, POST 13,
  PATCH 7, DELETE 6, PUT 1" split in the T5a section, and the "45 templates / 64 operations" line in
  the wave-3 section, are the counts those stages pinned. Current: 52 templates / 74 operations with
  the split in the table above.
* "`shared/harness-api.ts:54-100`" - the file moved and the range grew: `src/engine/shared/harness-api.ts:54-107`.
* The "six entries ... six names instead of TS's eight" sentence in T3's decisions is superseded twice
  over: the tool catalogue is `src/tools/catalogue.rs` (`ENTRIES`), and the agent/preset counts are the
  8 / 8 above.
* The T10 decision "the same two rows, in scan order (`async-ping` before `context-compaction`, path
  ascending)" is stale on the COUNT only: `BUILTIN_PLUGINS` carries three rows, and the rule still
  holds - `context-trimmer` sorts after `context-compaction` and is declared third. The scan-order rule
  is contract-visible (the page renders in it, and the 404 sentence joins those names), so this is a
  count correction, not an order correction. The generated TS file it mirrors is now
  `src/engine/plugin/manifest.ts`.
* `harness-stream.ts:122-149` for the op union is now `src/engine/shared/harness-stream.ts:161` (the
  18-kind union line), and `src/engine/shared/turn-display.ts:1340` for the `pending:set` arm; the
  "Stable, opaque, server-minted" sentence attributed to `harness-stream.ts:46-54` is at
  `src/engine/shared/turn-display.ts:1047`.
* The T2 section's "Journal" subsection (the brief's `{"version":1,"sequence":N,"timestamp":<ms>,
  "event":{...}}` envelope, with a per-FILE cursor) is superseded by fact 2 of the 2026-11-11 section,
  and fact 2 matches the source: the event line is the reference's
  `{type:"event", v:1, turnId, index, at, event}` - `journal_event_line` at `src/journal.rs:144-153` -
  the header line `{"type":"header","v":1,"sessionId","createdAt"}` is still line 1
  (`journal_header`, `src/journal.rs:132-134`), and the legacy Rust envelope
  `{version, sequence, timestamp, event}` is REFUSED on read, reported the way the reference reports it
  (`src/journal.rs:74-80`). There is no per-file `sequence` filter any more
  (`src/journal.rs:45-46`), and the word "timeline" appears nowhere in `src/journal.rs` or
  `src/contract.rs`. A separate caution the 2026-11-11 section already carries: the fixture's events
  load through `state.json`'s per-turn `events` array, so do not claim journal-FILE interoperability
  beyond what that section claims.
* The per-stage verification blocks name targets that no longer exist (`turns`) and a target that was
  never there (`store_durable`); the 19 names above are the current inventory.

### Numbers this pass deliberately did not state

The per-stage totals recorded above (414/16, 359, 372, 382, the per-target lists, and README's former
"every pinned suite" counts) are dated run figures. They cannot be re-derived from the tree - a test
count only a `cargo test` run can prove is not a claim about the source - and this pass ran no cargo,
so none of them was restated as current. `README.md`'s Verification section now carries the target
list with the symbol or fixture that pins each target instead.

### One cross-package claim worth keeping straight

`packages/typecrate/services` is native-only, and it is the consumer of this crate: its `Cargo.toml`
states "Native-only: this crate is an HTTP server, so there is no wasm boundary and no wasm target"
(`:19-20`) and depends on this crate as an ordinary path dependency,
`typecrate-harness = { path = "../harness" }` (`:80`). The same comment block records the edge
direction that keeps the graph acyclic - "`typecrate-harness` has no dependency on services (its
manifest lists no path dependencies at all)" (`:78-79`) - which is the same fact the path map above
reports about `noobscript_core`.

The gateway test is the other document of the tool-catalogue contract, and it pins the SAME figure
from the harness side: 32 LISTED rows - 36 rows in `tools/catalogue.rs` (`catalogue::ENTRIES`), minus
the four the manifest marks `listed: false` (`catalogue::UNLISTED`) - because "this gateway serves that
crate's catalogue rather than a copy of it" (`tests/harness_gateway.rs:588-597`). Two details there are
stale in exactly the way this section exists to record: the line range it cites in the harness test
(`../harness/tests/http_host.rs:1850-1855`) now sits inside an agent-404 assertion, while the figure it
means lives at `tests/http_host.rs:1951` (the comment) and `:2003` (`page.body["limit"] == 32`); and the
`scripts/check-playground.ts` `LISTING_JSON` fixture it is often quoted alongside is a row list whose
length this pass did not re-count. Read those as pointers, not as pins.

Older prose in either document about a services SIGTERM/wasm build failure was an observation from one
build state, not a contract, so it is not repeated here as a current fact - and with no `cargo` run in
this pass there is no fresh observation to replace it with.

## Web tool re-mirror - `fetch` / `search` / `download` - 2026-11-28

### Why this section exists

A sixteen-finding review of the reference's web tools (`packages/underload/harness/src/engine/tools/
{webfetch,websearch,webdownload}`) landed in the TypeScript, and that package is **frozen** for this
crate: it is the source of record, and nothing under `packages/underload/**` moved. The mirror that
had drifted is `src/tools/web.rs`. This section records what was re-mirrored, the two seams that make
the gated tool testable at all, the one deviation this port states rather than hides, and the numbers
the re-mirror pinned.

### What moved, per tool

**`fetch`** (`tools/webfetch/index.ts` + `request.ts`). The page budget is counted in **payload
bytes**, not characters: `FETCH_MAX_RESULT_BYTES` is `32 * 1024`, the content allowance is measured
with `crate::payload::document_wire_bytes` (the port of `modelPayloadBytes`), and the frame is
measured with `content: ""` so the scaffolding is paid for before the page is sized - which is the
shape of the reference's `fitResult`, 5%-step-down ladder included. The two currencies stay distinct
on purpose, and the module says so where each is used: `characters` / `nextOffset` / `offset` count
**code units** (the reference's `output.length`), while the budget spends escaped bytes. The resume
offset is derived from where the cut actually landed (`resume_offset_for_cut`), and the two proximity
notes (`PROXIMITY_NOTE_CUT` / `PROXIMITY_NOTE_WHOLE`) are chosen by which pointer the caller used.

**`search`** (`tools/websearch/{index,request}.ts`). `SEARCH_MAX_RESULT_BYTES` (`:1706`) is `32 *
1024` - the same magnitude as `MODEL_TOOL_RESULT_BUDGET_BYTES`, which is the point: the tool trims its
rows so the delivery step never has to. Row validation counts unusable rows BEFORE the fit runs
(`normalize_matches` returns the kept rows and the dropped count), and the two failure notes are kept
strictly apart: `droppedResults` + `unusable_rows_note` blame the provider's rows, `resultsTruncated`
+ `size_note` blame the budget, and neither may overwrite the other. The three category-combination
refusals are gated on the RESOLVED provider being Exa - the only provider with a `category` argument -
and a Brave or Linkup call that Exa would refuse still runs.

**`download`** (`tools/webdownload/download.tool.ts`). The SSRF gate runs on the first hop **and every
redirect**: `Location` is resolved against the hop that produced it, then gated, then asked for, with
`Policy::none()` and a hand-followed chain capped at 5 hops. A declaration is checked before the body
(`content-length` over the cap refuses without opening a socket) and again while streaming. The
destination is proven before the transfer: an absolute `path`, a drive colon, or any `..` segment is
refused rather than normalized, and the summary reports `saved` / `path` / `saveError` plus the note
the file tools need. The published summary key set is the reference's, with `Null` values ABSENT
rather than null; the bytes ride the `__toolMedia` envelope, not the model's text.

### The destination, and why it is a cross-module fact

The reference writes into a host-supplied session downloads folder - its old
`<cwd>/.underload/downloads/` default is gone, and the frozen manifest says the same thing
(`tool-manifest.ts:2488-2524`). This crate supplies that root from
`persistence::sessions_dir(root)`, wired once at `src/runtime.rs:560` into
`tools::Options::downloads_root`; the tool composes `<root>/<session id>/downloads`, which is the
directory `Store::delete_session` removes (`src/store/session.rs:482`). With no root, or no session
id, the tool refuses before transferring instead of writing somewhere the caller never named.

### Two seams, one stated deviation

`tools::WebKeys` gained `dns_answers` (the mirror of the reference's injectable `lookup`) and
`connect_to` (addresses reqwest pins for a name, via `resolve_to_addrs`). Together they let a PUBLIC
host name reach a loopback stub, which is the only way a gated download can be tested without public
DNS - and they are test seams: both are empty in production, and `src/tools/ssrf.rs`'s `Resolver`
distinguishes "the lookup answered nothing" (fail open, the reference's rule) from "no resolver" (no
verdict at all).

The deviation: **`fetch` is not SSRF-gated here.** The gate exists once, in `src/tools/ssrf.rs`, and
runs on download at every hop; fetch keeps the reference's format-only rule
(`assertPublicUrlHostFormat`, `webfetch/request.ts:373-392`) because the reference tool's own
allow-list and this crate's existing fetch coverage dial loopback origins. `src/tools/web.rs`'s module
header states this rather than letting the shared module imply it.

### Catalogue row re-mirror

The manifest's `download` metadata had already moved with the review, so the Rust row was re-copied
byte-for-byte off the current entry: `description` 1,367 characters, the `url` parameter description
260, the `path` parameter description 279, compared string-for-string by a scratch probe
(`Temp/r1-rust/check_p5_parity.py`) rather than by eye. The `search` and `fetch` rows were NOT
touched: they mirror `tools/runtime/{search,fetch}.tool.ts`, and those generic rows are still current
in the frozen source - the per-harness provider surface is a registration-time override there, exactly
as the row text says. `src/contract.rs`'s budget note gained the current reading (item 4): the web
tools now budget themselves in payload bytes, so the oversized-JSON refusal stays reserved for a
result nothing sized - `command`'s 128 KiB stdout transcript.

### Tests: what is pinned, and where

`src/tools/ssrf.rs` carries its own corpus (11 in-file tests): every private IPv4 range and notation
(decimal, octal, hex, `127.1`), the CGNAT prefix, link-local and the metadata IP, the IPv4-compatible
/ mapped / translated forms, 6to4's non-inverted middle groups, Teredo's inverted client and relay
halves, and the fail-open order of `resolve_public_host` - including the two vectors the reference
decided AGAINST widening (ORCHID, 6VTEL). `src/tools/web.rs`'s module tests were re-pinned to the new
contract rather than to observed output: the 20,000-`é` page lands at exactly 14,704 characters and
29,408 content bytes; a 70,000-character page takes THREE calls to page at the content ceiling; the
20-row oversized search keeps 7 rows and its note names the 13 that fell; `Content-Disposition`
`filename*=UTF-8''` decodes to `€ euro.png` and a quoted `report; final.png` survives its semicolon; a
5-hop chain costs 6 requests; junk rows are counted and named without spending the quota.

`tests/web_surface.rs` (NEW, 8 tests) is the boundary file: it drives the REGISTRY, so the ceiling is
asserted where the cap is enforced (`result::completed_outcome`, `src/tools/mod.rs:470`) -
a whole page and an oversized row set must arrive `ok`, inside 32,768 payload bytes, and be TRIMMED
rather than JSON-refused. It also proves the folder claim end to end (the file lands under
`sessions_dir/<id>/downloads` and the delete that removes that directory removes the file), that the
gate costs no socket and no folder across thirteen address spellings, that a redirect into loopback
refuses after exactly one request, and that the two destination refusals transfer no byte.

### Verification, run after the last edit on 2026-11-28

From `packages/typecrate/harness`, with `TMPDIR` pointed at the repo's `Temp/r1-rust/`:

* `cargo test --no-fail-fast` - **24 targets and the doc-tests, 613 passed, 0 failed** (lib 241,
  `bin/server` 14, `context_lane` 11, `contract_message_flags` 9, `data_plane` 18,
  `delivery_surface` 13, `foundation` 24, `http_host` 17, `http_sessions` 30, `plugin_host` 31,
  `plugins` 24, `projector` 15, `routes` 7, `runtime_execution` 12, `store` 30, `store_restore` 6,
  `stream` 25, `tools` 30, `transport` 24, `turn` 13, `wave_one` 10, `web_surface` 8,
  `worker_execution_http` 1).
* `cargo clippy --all-targets -- -D warnings` - clean, no findings.
* `rustfmt --edition 2024 --check` on every file this pass touched (`src/tools/web.rs`,
  `src/tools/ssrf.rs`, `src/tools/mod.rs`, `src/tools/catalogue.rs`, `src/contract.rs`,
  `src/runtime.rs`, `tests/web_surface.rs`) - clean.

`tests/delivery_surface.rs` has a load-sensitive assertion (`:402`) that fails occasionally under a
parallel suite run and was left alone; in the run above it passed 13/13. The crate's own
`Fixture`-style scratch directories live under the repo's `Temp/typecrate-harness/web/`, per the
scratch-space rule.

One figure elsewhere in this file is now stale and is NOT re-derived here: the T4 section lists the
module sizes as they landed in that stage (`src/tools/web.rs` "818", `mod.rs` "1 045"). `web.rs` is
6,349 lines after this pass and `ssrf.rs` (997) did not exist yet; read those T4 numbers as that
stage's state, and this section's line references as the current one.

### T13 (2026-12-01): the bounded registry-inspection surface

THE FIVE MANAGEMENT ROWS. `src/tools/catalogue.rs`'s `toolRequest`, `toolList`, `toolManage`,
`toolCreate` and `toolRegistry` rows were re-synced against the final TypeScript metadata literals
(`engine/tools/runtime/*.tool.ts`): `toolRegistry` was already byte-exact; `toolRequest` and
`toolCreate` took their current descriptions (the scoped-run / already-available wording, the
PURELY STANDALONE creation rule); `toolList` and `toolManage` were replaced whole - descriptions AND
schemas - so the paging arguments, `toolManage`'s `offset`/`limit`/`field`/`startByte`/`maxBytes`, and
the executable `fieldsWithheld` marker wording now reach the model. The schema CONTENT was generated
from the TypeScript object literals by a scratch extractor rather than retyped; the compact JSON
text is the table's convention, not the contract (the schema is parsed, never compared as text).

`toolList` AND `toolManage`'s READ HALF EXECUTE HERE (`src/tools/manage.rs`):

| operation | state |
| --- | --- |
| `toolList` (`offset`, `limit` 1-100 default 10, `fields`) | executed; `{tools, page}` envelope |
| `toolManage list` (`limit` 1-100 default 5) | executed; details rows |
| `toolManage details` / `source` / `path` | executed (read-only) |
| `toolManage create` / `update` / `reload` | REFUSED with a scoped capability sentence; nothing mutates |
| any other operation | REFUSED with the reference's "not supported" sentence |

THE SHARED BOUND IS ONE MODULE (`src/tools/inspect.rs`, the port of `engine/core/tool-inspect.ts`),
so the two entries cannot drift:

* a LIST page reserves 24 KiB of `modelPayloadBytes`-measured payload (`TOOL_LIST_PAGE_BUDGET_BYTES`,
  `TOOL_MANAGE_LIST_PAGE_BUDGET_BYTES`), 8 KiB under the 32,768-byte delivery cap; the loop drops
  WHOLE trailing rows and never cuts a document, and `nextOffset` is the index AFTER the last row
  actually carried - never `offset + limit`;
* a LONE oversized row is COMPACTED, not dropped: its `name` survives, its largest field is ABSENT
  (never clipped to a preview) and named in `fieldsWithheld.<field>` as
  `{bytes, form, fetch: {tool: "toolManage", arguments: {operation, name, field}}}`, and
  `budgetTruncated: true` is set. The marker is directly dispatchable: both halves used verbatim are
  window 0;
* a `details`/`source` row that fits the delivery cap is returned BYTE FOR BYTE (no key is added);
  an oversized one withholds fields largest-text-form first, `name` and the marker keys never;
* a field window is a resumable UTF-8 BYTE slice (`offset`/`bytes`/`totalBytes`/`hasMore`/
  `nextOffset`) capped by both `maxBytes` and the delivery budget, with forward alignment at a
  mid-codepoint offset (`offsetAligned: true`), a one-code-point progress floor, a terminal empty
  window exactly at EOF, and an ERROR past EOF quoting `totalBytes`. The budget is the ESCAPED
  payload currency: 16 KiB of `"` is 64 KiB of payload, which is why an escape-heavy window shrinks
  to 7,834 bytes of module text;
* the unit is UTF-8 bytes of the field's canonical text form: a string is its own `text`, any other
  value is its compact JSON `json` text.

THE LEDGER SEAM. The live registry a session exposes is the catalogue PLUS the tools it created, and
`ToolExecCtx` carries a READ-ONLY one-call snapshot of that ledger
(`ports::SnapshotToolLedger` / `ports::LedgerTool`). A RUN carries the LIVE port instead
(`TurnInput::tool_ledger` = `store::tools::LiveToolLedger`), whose `policy`, `snapshot`,
`created_tools` and `declarations` methods re-read the named session under the store lock on EVERY
call; that is what makes a same-turn `toolRequest` or an operator create/switch visible to the next
call (T17, below). `Store::tool_ctx` takes its snapshot under the caller's guard for the REST/manual
door, and a GLOBAL manual call carries `None` - it has no session registry to reach. A one-call
snapshot is taken under the store lock and the tool body runs after it is released, so a tool created
DURING a call can never appear in an answer that call already started.

WHAT IS NOT SIMULATED (stated, not hidden):

* **Lone surrogates never reach a body.** The reference serves an ill-formed UTF-16 string as
  `form: "json"` because `JSON.stringify` writes `\udXXX`. A Rust `String` is valid UTF-8 by
  construction, and `serde_json` REJECTS an unpaired surrogate in a JSON document at parse time (it
  does not decode it to U+FFFD), so no such value reaches `field_text`: strings are `text`,
  everything else is `json`.
* **Baseline source was never captured.** A catalogue row is a prepared definition here; `source`
  answers the reference's own "no editable source revision ... registered from a prepared
  definition" sentence rather than fabricating module text. Only a session-created tool whose ledger
  entry carries `moduleText`/`source` is windowable.
* **No `toolFolders`.** `path` answers `{folders: []}` (plus a known created tool's real
  `sourcePath`), and a caller-supplied `path` is refused: resolving it needs the Node source
  compiler this build does not embed.
* **No dynamic tools.** `create`/`update`/`reload` refuse before touching state; no declaration is
  ever claimed callable.
* **`toolRequest`'s scoped-run paragraph was prose only AT THIS STAGE.** The mirrored description
  named `forbidden` and the session's withheld set while the body still emitted neither. **T14 (below)
  closed that gap**: the body now executes the discovery contract and emits both. Read this bullet as
  dated T13 history, not as the current behaviour.

`MISSING_CAPABILITY` is `[(&str, &str); 14]` as of this pass (`toolManage` left the list because
its read surface runs). The `15` figures earlier in this file belong to the T7-era waves that
measured them; those sections are dated history, not the current count.

### Verification, run after the last edit (T13)

From `packages/typecrate/harness`: `cargo test` - **23 test targets plus the doc-tests, 644
passed, 0 failed** - and `cargo check --all-targets`, `cargo clippy --all-targets -- -D warnings`
and `cargo fmt -- --check` all clean. No release build was run.

### T14 (2026-12-01): executable discovery, the capped set, and the deployment switch

ONE STATE, EVERY VIEW. `toolRequest` is no longer the advertised-but-inert row T13 described: its
body now runs the reference's discovery pass and mutates persistent session state. The state lives in
`SessionState` (`src/store/mod.rs`):

* `discovered_tools: Vec<String>` - the capped set (`harness.ts` `activeTools` / `currentEnabledNames`)
  NEWEST SELECTION FIRST, at most `discovery::MAX_ENABLED_TOOLS` (32). This one vector is what the
  declarations, the launch gate, the session rows and the document read. A core tool never enters it
  and spends no slot. It replaced the old unused `discovery_enabled: bool`.
* `disabled_tools: HashSet<String>` - the conversation switch (`withheldTools`), independent of the
  cap: an evicted name is not withheld, and a withheld name holds no slot. It covers core names too.
* `agent_tools` stays persisted for v1 round-tripping but is NOT read by discovery; the reference's
  discovery state is session-wide, not per-agent.

THE TWO HALVES OF DISCOVERY ARE ONE MODULE (`src/tools/discovery.rs`, 952 lines including tests):
the PURE selector (`select_tools`, `score_tool`, `score_declared`, `rank`, `vocabulary`,
`compile_selection_regex`) ported from `engine/core/discovery.ts`, and the STATEFUL answer/mutation
(`answer`, `enable_tools`) ported from `harness.ts::requestToolsFor`/`enableTools`/`setActiveTools`.
Keeping them together is deliberate: a result field cannot be explained without both the rank and the
cap arithmetic.

WIRE SHAPE (`answer`, `src/tools/discovery.rs:693-832`):

| field | rule |
| --- | --- |
| `enabled` | only THIS call's matches that got a slot, newest-first; retained prior entries are not repeated |
| `tools` | returned rows `{name, description, tags}`, ranked exact-name (caller order) > regex > tag score; tag scores exact 4/prefix 3/contains 2, breadth only breaks ties; a 3+-char name/description fuzzy rung is 1 |
| `matched` | the whole selected union, before `limit`/the cap/denial |
| `omitted` | `matched - returned - forbiddenSearchable`; cut by `limit`/the bound, never by denial |
| `forbidden` | denied searchable matches and denied core matches, `{name, reason, allowed: []}`, operator sentence plus loop-breaker; denial is partitioned BEFORE `limit` and never enters the set |
| `unmatchedTags` | tags that match no searchable row AND no declared core row; single-tag probes use the same selector |
| `unmatchedNames` | exact names that selected nothing selectable; a name cut by `limit`/the cap is `matched`/`omitted` instead |
| `availableTags` | sorted searchable vocabulary, only when nothing matched |
| `alreadyAvailable` | declared core matches minus denied names; never selected, enabled, or charged a slot |
| `evicted` | previous slots displaced by this call; absence-conditional |
| `remaining`/`truncated`/`note` | never emitted; the first two belong to the T13 page contract, and `note`'s rank projection does not exist here |

A query is `names` (case-sensitive exact, caller order, de-duplicated), `tags` (trim/lowercase/dedup)
and `regex` (`/source/flags`, `i`/`m`/`s` translated, JS-only flags accepted and ignored). An empty or
invalid regex is a FAILED tool call, not an empty answer; an empty query succeeds with the vocabulary
and no matches. `limit` is a finite `f64` floored and clamped at 0; it narrows this answer and slot
admission only and can never raise the 32 bound.

CAP KERNEL (`enable_tools`, `src/tools/discovery.rs:607-667`): filter previous entries through the
caller's `occupies` predicate; take the first 32 unique matches as the new newest set; fill leftover
capacity with retained previous entries in old order; the write is one assignment. `enabled` is the
matches that survived, `omitted` the matches beyond 32, `evicted` the previous entries that lost
their slot (retained ones are not evicted). Repeating a query is byte-identical.

`SessionDiscovery` (`src/store/tools.rs:1071-1263`) implements the new `ports::ToolDiscovery` seam.
It holds a cheap `Store` clone and the session id, takes the store lock for the whole read-mutate-write
step, computes against a LOCAL active vector, then assigns and commits once. An invalid regex cannot
half-apply; a commit failure rolls the state back through `store.rollback_state`. The lock is
released before the tool body awaits (the tool runs after `tool_ctx` returns), so the store mutex is
never nested. `Store::tool_ctx` attaches the seam only for `toolRequest` and only with a session;
the global manual route matches the session-bound refusal before the runtime.

THE SEED IS THE SERVER POSTURE (`Store::seed_discovered_tools`, `src/store/tools.rs:894-929`): a new
session starts with every executable searchable registration in registration order (catalogue order,
then created order), minus the deployment deny and the conversation switch, capped at 32. This is the
reference's `enableAllTools: true`; it is why a fresh toolbox row reads `origin: discovered`. A reset
forgets the switch and re-runs the seed (`src/store/session.rs:578-584`). A restore seeds too, as a
UNION (R3, 2026-12-20): it restores the persisted order, prunes (`SessionState::prune_discovered`),
then appends every live seeded name the record never mentioned, trimmed from the end at the cap -
see the dated 2026-12-20 section above.

THE SWITCH KERNEL (`apply_tool_switch`, `src/store/tools.rs:1004-1063`): PATCH `enabled` is accepted
for EVERY registered name, core included, with NO `protected` 403 and NO idle gate. A searchable name
moves its cap slot (newest-first insert on enable, drop on disable) and the withheld set together; a
core/slotless name moves only the withheld set. Repeating a decision is accepted and still commits;
`changed` reports either set. A model call answers the conversation sentence; the manual door runs
the tool anyway. The toolbox's four figures stay four questions (`session_tool_rows`,
`src/store/tools.rs:324-431`): `declared` = core view minus switch, `enabled` = call axis minus
switch, `origin` = created/discovered/catalogue keyed on the capped set, `protected` = the LIVE
registration's core visibility (`is_protected`, `src/store/tools.rs:158-169`). `scope` is
`session_required` only for `CORE_TOOL_NAMES` (`toolRequest`, `tasks`), `session_only` otherwise,
including protected `toolCancel` and core `read` (`src/store/tools.rs:454-464`).

DELETE (`src/store/tools.rs:784-840`, `src/api/session_tools.rs:335-400`) keeps the reference's three
refusals: 404 unknown, 403 protected, 400 inherited/no-local-registration. A discovered catalogue
name and a created revision are removable (200). This build has no per-session registry overlay, so
removing a discovered catalogue name drops its membership and the static row survives as
`origin: catalogue, enabled: false`; the reference removes the name. A created removal also drops its
switch and slot. `removed_created` distinguishes the two; `restored_inherited` is always false.

LAUNCH GATE (`src/tools/mod.rs::dispatch`, 566-674): after name resolution and the missing-capability
check, a MODEL call is refused in order by the deployment deny, the conversation switch, then the
capped set. The required-property check runs AFTER the gates so a guessed name reads the gate rather
than a schema complaint. A MANUAL call skips all three, exactly like `harness.executeTool`, nested
`context.callTool` and the REST execution doors. A created tool (not in the static catalogue) is
resolved through the ledger: A MODEL call still runs the same gate, and both doors then answer
`This tool has no Rust implementation in this build.` instead of "not registered". A withheld
`toolRequest` also suppresses the unknown-tool "Call toolRequest ..." hint.

THE DEPLOYMENT SWITCH is `src/tools/settings.rs`. ONE process-static table keyed by the NORMALIZED
database root holds the deny set, the accepted-switch counter and a once-per-root seed from the
document's `toolSettings` member. It is read live by `ToolRegistry::is_declared` (deny removes a
declaration), by `dispatch` (the model sentence), by the seed, and by discovery (`forbidden` with the
loop-breaker clause). `PATCH {root}/tools/{id}` (`src/api/tools.rs:186-241`) accepts the LISTED
catalogue names (listed core rows included), one boolean field, no idle gate; it applies live first,
then writes the document under the store lock; a failed write does not roll the live value back. An
empty deny list removes the member, and an idempotent switch still bumps the counter. A session row
keeps its membership under a deployment deny: only the model's reach moves, and re-enabling revives it
with no rebuild. `PATCH .../sessions/{id}/tools/{name}` with a content field on a catalogue row is the
capability refusal (403, no runtime compiler); the `enabled`-only arm is the switch above.

PERSISTENCE is additive to the v1 envelope (`SessionState::durable_record`,
`src/store/mod.rs:2128-2139`):

```json
"core": {
  "disabledTools": ["shell"],                  // older spelling, still written sorted
  "discovery": {
    "enabled": ["timeNow", "shell"],            // newest-first capped set
    "withheld": ["shell"]                       // same switch, sorted
  }
}
```

Restore reads `core.discovery.enabled` as an ordered string array and unions
`core.discovery.withheld` with `core.disabledTools` (`restore_discovered_tools` /
`restore_withheld_tools`, `src/store/mod.rs:3021-3069`). A missing member, or the pre-T14 boolean
`enabled`, restores as empty ("no discovery recorded"); a create then seeds, and since R3 (2026-12-20)
a restore runs the same union seed after its prune, so a pre-feature snapshot comes back with the
full toolbox. `prune_discovered`
(`src/store/mod.rs:1996-2018`) then drops duplicates, core/pending-only names, vanished and
removed-created registrations and withheld names, and trims to 32 preserving the newest leading
entries. `sync_created_enabled` re-derives each created tool's persisted `enabled` mirror from the one
switch state after every switch/discovery pass.

STATED DELTAS (also in `docs/parity.md`):

* no per-session registry overlay: DELETE of a discovered catalogue name leaves the static row;
* created tools are declarations only, never compiled; discovery can enable/declare one, but a call
  that passes the gate answers the no-implementation sentence;
* one fixed bound: no `maxEnabledTools` deployment knob;
* no `note`: it needs rank-projected core declarations, and this build has no rank projection;
* `forbidden.allowed` is always `[]` because delegation/run scopes are unported (the reference emits
  the field even when only the operator denial is the reason);
* `remaining`/`truncated` are not discovery fields (they belong to T13's page contract).

TESTS. `tests/discovery.rs` is the new state matrix (12 tests): seed order + row origins, union/rank
+ `alreadyAvailable`, unmatched/vocabulary/empty query, cap + eviction, idempotence, withheld
(searchable and core) across discovery/declarations/launch/manual, deployment deny across
seed/discovery/rows/launch/manual/re-enable, reset, restart restore/prune, created-tool slot/switch/
removal, discovered catalogue DELETE + protected refusal, and the no-session `toolRequest` refusal.
`tests/http_sessions.rs` adds `the_session_toolbox_states_origin_scope_and_the_reversible_switch` and
`the_deployment_switch_gates_the_seed_and_discovery_but_not_the_operator_door`. `tests/tools.rs` adds
`tool_request_requires_a_session_and_delegates_to_the_session_seam` and
`the_launch_gate_refuses_a_model_call_and_the_manual_door_bypasses_it`; its T13 toolbox/created-tool
tests were updated to the seeded `discovered` origin. `src/tools/settings.rs` and
`src/tools/discovery.rs` carry unit tests for per-root isolation/defaults and the selector/cap kernels.

### Verification, run after the last edit (T14)

From `packages/typecrate/harness`: `cargo test` - **24 test targets plus the doc-tests, 666
passed, 0 failed** - and `cargo check --all-targets`, `cargo clippy --all-targets -- -D warnings`
and `cargo fmt -- --check` all clean. The cross-package bridge check
`cargo test --manifest-path ../services/Cargo.toml --test harness_gateway` passed **8/8**. No release
build was run.

### T17 (2026-12-01): live registry reads, per-request declarations, strict management schemas

THE INTERFACE T18 MUST KEEP. `ports::ToolLedger` gained three methods beside `created_tools`:

```rust
fn policy(&self) -> ToolPolicy;                   // live registration/enablement view
fn snapshot(&self) -> ToolSessionSnapshot;        // ONE lock: { policy, created }
fn declarations(&self) -> Vec<contract::ToolDecl>; // the set the NEXT request is offered
```

`store::tools::LiveToolLedger { store, session_id }` implements them by taking the store lock and
reading the named session on every call. `TurnInput::tool_ledger` is now `Arc<dyn ToolLedger>` with
that LIVE meaning; `TurnInput::tools` survives only as the bare-executor fallback. A turn call:

* resolves `snapshot()` (or the cheaper `policy()` when the call reads no created rows) at CALL time -
  never at turn start - and builds `ToolExecCtx.policy` from it;
* attaches a `ports::SnapshotToolLedger` built from the same snapshot for `toolList`/`toolManage`/a
  created revision, so the launch gate and the reported rows share one state;
* calls `declarations()` inside `request_with_retries`, immediately before EVERY provider attempt
  (retries included). There is no turn-start `Vec<ToolDecl>` in the request path.

Operator paths that must keep this interface honest: `Store::tool_ctx` (REST/manual) can stay a
one-call snapshot because it is rebuilt per call under the caller's guard; `Store::tool_ledger` must
stay LIVE for runs. A future store change that snapshots there again re-introduces T15-F1/F2.

LIVE INVENTORY (T15-F3). `tools::registration_of(options, entry)` is the three-way answer
`Live | Unconfigured | Absent`:

* `Absent` = a `MISSING_CAPABILITY` name. `toolList`, `toolManage list`, `details` and `source`
  omit/refuse it with "not registered", matching a registry underload never built.
* `Unconfigured` = `search` without a credential and `fetch` when the deployment disabled it. The
  row is kept in the inventory and its details row carries the explicit `availability` block with
  `enabled: false`.
* `Live` keeps the old visibility/policy rule. `ToolRuntime::is_registered` carries the same gate to
  the seed and the `toolRequest` pool, so neither can enable an absent name. The catalogue table is
  untouched: all five management entries remain.

STRICT MANAGEMENT SCHEMAS (T15-F4, T21-A1/A2). `src/tools/validate.rs` is deliberately narrow: it
validates the keywords the two management entries declare (`type`, `enum`, `minimum`/`maximum`,
lengths/items, `required`, `properties`, `additionalProperties: false`, nested `items` objects). It
runs at the top of `tool_list`/`tool_manage`, returns `ToolFailure::Rejected` (no duration), and
leaves every other entry on the old `missing_required` rule. T21-A1 strips the reference's reserved
`async` switch before this gate (the answer is identical to the same call without it, a non-boolean is
the readable type refusal, and a property the tool's own schema declares is never stripped). T21-A2
reads `integer` as `Number.isInteger` (`2.0`/`1e2`/`-0.0` are integers, `2.5` is not) and compares
integer ranges through i128, so a large bound can neither round a value into range nor overflow a
cast. `page_cursor`'s clamp is now the direct/internal-caller rule only; a supplied invalid value
never reaches it through dispatch. Defaults are for OMITTED fields.

MODEL CAVEAT (T15-F5). `tools::host_caveat("toolManage")` is appended by
`tools::model_description` to the model-facing `ToolDecl` AND to `toolRequest` row descriptions. The
canonical `Entry::description`, `GET /tools`, and the `toolManage details` row stay the exact
TypeScript mirror.

SMALL FIXES (T17-F). `inspect::window` saturates `offset + max_bytes` before clamping to the field,
so a direct `usize::MAX` width cannot overflow-panic and is still shrunk by the delivery budget.
`withhold_fields` no longer skips `null` (only `undefined` is filtered in TS; JSON has no undefined).
The lone-surrogate notes in `src/{contract,payload,core_pruning}.rs`, `src/tools/{inspect,result}.rs`,
`docs/parity.md` and `README.md` now state that `serde_json` REJECTS an unpaired surrogate at parse
time - it does not substitute U+FFFD.

Tests added: `tests/discovery.rs::a_runs_tool_ledger_re_reads_the_session_on_every_call` and
`discovery_rows_carry_the_host_caveat_but_the_catalogue_stays_canonical`;
`tests/turn.rs::a_same_turn_tool_request_reaches_the_next_request_and_each_call_reads_live_metadata`
and `a_retry_resolves_the_declarations_for_each_attempt`;
`tests/tools.rs::the_management_inventory_reports_only_live_registrations`,
`the_management_schemas_reject_invalid_arguments_instead_of_clamping_them` and
`the_model_facing_declaration_carries_the_host_caveat_without_editing_the_catalogue`; plus the
`inspect` unit tests for the saturated width, the null candidate and surrogate rejection.

### Verification, run after the last edit (T17)

From `packages/typecrate/harness`: `cargo test` - **25 test targets plus the doc-tests, 676 passed,
0 failed** - and `cargo check --all-targets`, `cargo clippy --all-targets -- -D warnings` and
`cargo fmt -- --check` all clean. The full log is `Temp/typecrate-live-correction/t17-full-final2.log`
in the repo root. No release build was run.

### T18 (2026-12-01): discovery correction — durability, atomic writes, created-tool deny, live inventory

The T17 interface is unchanged: `Store::tool_ledger` is still the LIVE `ToolLedger` (fresh
`policy`/`snapshot`/`declarations` per call), the turn still resolves declarations immediately before
every provider attempt, `tools::Registration::{Live,Unconfigured,Absent}` still gates the inventory,
and the strict `toolList`/`toolManage` schemas plus per-request declarations are untouched. T18 fixes
the state that fed those reads. The F-numbers below are the review's; T15-F1/F2 were the live-ledger
findings T17 already closed.

**T18-F1 — `toolSettings` durability (`src/store/mod.rs:1625-1663`).** `Store::database_of` rebuilt
the document with an empty `extra`, so the PATCH route's `toolSettings` member survived only until the
next ordinary save: creating a session, settling a turn, or a `toolRequest` commit rewrote
`state.json` without it, and a genuinely fresh process then re-enabled every denied tool. Every
document producer (`Store::commit`, `Store::save`, the host save in `runtime.rs`, the PATCH route)
now carries the member from the LIVE per-root switch table (`live_tool_settings_member`), which reads
`tools::settings::disabled` at commit time under the store guard. The PATCH route no longer re-inserts
its earlier read (`src/api/tools.rs`), which removed a stale-write race between two concurrent
switches. An empty deny list still removes the member (`persistence::tool_settings_member_value`).
Lock order stays one-way: the settings mutex is a leaf; no caller holds it while taking the store
lock, and `ToolRegistry::is_declared` already took store -> settings. Pinned by
`tests/http_sessions.rs::the_deployment_switch_gates_the_seed_and_discovery_but_not_the_operator_door`:
the document is asserted after the session create, after the `toolRequest` commit, after each PATCH,
and a CHILD PROCESS with an empty settings table asserts the deny AND the durable re-enable from the
file. `runtime::evict_runtime`-only restarts are deliberately not used: they kept the static table
warm and could pass while the file had lost the member.

**T18-F3 — a replacement never undoes the switch (`src/store/tools.rs:571-688`).** `create_session_tool`
used to `disabled_tools.remove(name)` on a replacement, silently re-enabling a name the user had
withheld. `acceptTool` keeps `withheldTools` intact and only reconciles the capped set: a core name is
slotless, a withheld searchable name takes no slot, and every other searchable registration takes the
newest slot. The replacement now follows that rule. Pinned by
`tests/discovery.rs::re_registering_a_withheld_created_tool_keeps_it_withheld`.

**T18-F4 — the combined PATCH is all-or-nothing (`src/store/tools.rs:698-863`).** The old order applied
`enabled` before the source/visibility checks could fail, so a 409 left a withheld, re-revisioned tool
in memory while the route answered an error and never committed. Every fallible check now runs before
the single publish; the switch is applied only after the registration is installed, and the creation
counter is not bumped by a refused patch. Pinned by
`tests/discovery.rs::a_refused_combined_patch_leaves_memory_document_and_gate_untouched` (memory,
document through a following ordinary save, declarations and the model gate) and
`tests/http_sessions.rs::a_refused_combined_tool_patch_does_not_apply_the_enabled_half` (REST 409,
unchanged document, source route, and the accepted metadata+gate arm).

**T18-F5 — created revisions obey the deployment deny (`src/store/tools.rs:303-329, 976-1009`).**
`declarations_for`, `seed_discovered_tools` (and therefore reset, `src/store/session.rs`) apply
`ToolRuntime::globally_enabled` to a created CORE or SEARCHABLE revision exactly as to a catalogue
row. The model launch gate already checked `options.tool_settings.enabled` for a created name, so the
list and the gate now agree; a session's ledger stays session-scoped. Pinned by
`tests/discovery.rs::the_deployment_deny_gates_created_searchable_and_core_tools`.

**T18-F5 rows — `declared` vs the current offer (`src/store/tools.rs:231-240, 387-498`).** `declared`
is the FROZEN definition's `coreTools` membership (`api-reads.ts:1311`), not the current
`declared()` offer. A core row the conversation withheld, or the deployment denied, stays
`declared: true` and states the gate in `enabled: false` / the declaration list. A created core name
is live but is not in the frozen `coreTools`, so it reads `declared: false`. Pinned by
`tests/discovery.rs::a_core_row_separates_frozen_membership_from_the_current_offer` and the updated
withheld-core assertion.

**T18-F6 — the operator `/tools` inventory (`src/store/commands.rs:270-398`).** `/tools` read
`declarations_for`, so it hid every withheld, evicted or deployment-disabled name and could not name
an unconfigured conditional row. It now lists the live catalogue (`missing_capability(name).is_none()`
- i.e. `Registration::Absent` omitted, `Unconfigured` kept, the same posture as `toolManage`'s
inventory) plus the session's created revisions, sorted by ASCII name. Pinned by
`tests/discovery.rs::the_tools_command_lists_the_whole_live_registry_sorted`.

**T18-F6 `toolCancel` — truthfully unregistered.** `toolCancel` is pending-only: underload registers it
while a cancellable tool is pending, and this build has neither a background scheduler nor a pending
list (the name is in `MISSING_CAPABILITY`). T18 removed the invented `core/protected` session row;
`GET/PATCH/DELETE /sessions/{id}/tools/toolCancel` now answer the shared
`Unknown tool "toolCancel" in session "…".` 404, and `/tools` omits it. The global catalogue row (with
its availability hint) stays, because `GET /tools` is the catalogue inventory, not a registration
claim. The missing pending-tool capability is the documented delta; no fake row was added. Pinned by
`tests/http_sessions.rs::the_session_toolbox_states_origin_scope_and_the_reversible_switch` and the
discovery seed test.

**T18-F8/F12 — the restore prune reads the LIVE registry (`src/store/mod.rs:1679-1712`).** Restore
prunes both persisted tool lists against `is_registered`: a missing-capability name, a conditional row
whose provider is gone, an unknown name from an old/merged document, a core name in the capped list,
and a name whose created revision was removed all lose the membership. `runtime.is_registered` alone
is TRUE for a name with no catalogue row (it accepts created revisions), so the withheld prune also
requires a catalogue lookup; without that, an unknown name would keep a switch that could shadow a
future registration. Valid created revisions restore from `core.createdTools` and keep a live switch;
the old boolean `discovery.enabled` still restores as "no capped set", and `disabledTools` is still
read as the older spelling of `discovery.withheld`. Pinned by
`tests/discovery.rs::a_restore_prunes_unknown_and_no_longer_live_tool_membership` and
`::an_old_boolean_discovery_member_restores_without_inventing_slots`.

**T18-F10 — the definition's discovery member (`src/store/read.rs:610-620`).** `session_definition_of`
emitted a hard-coded `discovered_tools: None`; it now emits the session's actual capped set and omits
the member only when the set is empty (`api-reads.ts:2045-2047`). The empty omission keeps an old
document byte-shaped. Pinned by
`tests/discovery.rs::the_definition_resource_reports_the_actual_capped_set`.

**T18-F9 — the native regex engine (conditional item).** `grep` and the `toolRequest` name regex use
Rust's `regex` crate, not a JavaScript engine. Lookaround (`(?=)`, `(?<=)`, `(?!)`) and
backreferences (`\1`) are unsupported and refused with the crate's parse error; a Rust-only inline flag
such as `(?i)` compiles where JavaScript rejects it. This was already stated for `grep`
(`knowledge.md` "Files and syntax"); the `toolRequest` selection regex now states it too. A repeated
flag (`/foo/ii`, `grep flags "ii"`) is refused: JavaScript throws `Invalid flags` for a duplicate, and
the port must not compile a different request. Tag sorting and the unreachable bare-array tolerance
need no change (ASCII name order is already exact for the wire names).

TESTS ADDED (T18): `tests/discovery.rs` gains
`re_registering_a_withheld_created_tool_keeps_it_withheld`,
`a_refused_combined_patch_leaves_memory_document_and_gate_untouched`,
`the_deployment_deny_gates_created_searchable_and_core_tools`,
`a_core_row_separates_frozen_membership_from_the_current_offer`,
`the_tools_command_lists_the_whole_live_registry_sorted`,
`the_definition_resource_reports_the_actual_capped_set`,
`a_restore_prunes_unknown_and_no_longer_live_tool_membership`,
`an_old_boolean_discovery_member_restores_without_inventing_slots`; `tests/http_sessions.rs` gains
`a_refused_combined_tool_patch_does_not_apply_the_enabled_half`, the child-process durability probe
and the document assertions in the deployment-deny test; `tests/tools.rs` pins the duplicate-flag and
lookaround/backreference refusals; `src/tools/discovery.rs` pins the duplicate selection flag.
Two T14 assertions were corrected: a withheld core row is `declared: true` (F5), and `toolCancel` has
no session row (F6).

### Verification, run after the last edit (T18)

From `packages/typecrate/harness`:

* `cargo test` - **685 passed, 0 failed, 1 ignored across 24 test targets plus the doc-tests**. The
  ignored test is `tests/http_sessions.rs::fresh_process_tool_settings_probe`, the child half of the
  T18-F1 durability proof; the parent runs it with `--exact --ignored` in a second OS process.
* `cargo check --all-targets` - clean.
* `cargo clippy --all-targets -- -D warnings` - clean.
* `cargo fmt -- --check` - clean.
* `cargo test --manifest-path ../services/Cargo.toml --test harness_gateway` - **8 passed, 0 failed**
  (the cross-package gateway check).

Full logs: `Temp/typecrate-discovery-correction/t18-final-*.log` in the repo root. No release build
was run. Red/green was checked for the two fixes most able to pass vacuously: with
`live_tool_settings_member` forced to `None`, the durability test fails at the first ordinary save
with `left: None`; with the withheld prune reverted to `runtime.is_registered` alone, the restore test
leaves `goneTool` in the withheld set. Both were reverted before the final run.

### T21 (2026-12-01) and T24: whole-document host members, frozen rows, transactional host publication

T21 corrected the final integrated-harness review findings; T24 closes the last host-write window.
Keep these rules together because they all rest on ONE canonical document view.

**B6 - the store is the whole-document writer (`src/store/mod.rs::database_of`).** The document is
built from a single `StoreInner` view: the live session rows plus that view's `host_registry`
records, `deleted` tombstones, `host_config` as `globalSettings`, `pluginSettings`, and the live
`toolSettings` member. Ordinary session/tool commits therefore carry the same host members as a host
write; a session create can no longer erase a `PATCH /config` pair, a custom registry row, or a
built-in tombstone. Old v1 documents still restore through the same optional members, and the host
view is per root (one `Store` per runtime).

**B7 - host publications are gated, and session commits read the guarded view.**
`HarnessRuntime::save` clones the live registry/agents/config, hands them to
`Store::commit_host_view`, and that call assigns and writes under the SAME store guard. The
`save_gate` mutex wraps the whole clone/assign/write unit, so a host save that began with an older
view cannot publish after a newer save. A session/tool commit does not take the gate: it builds the
document under the store guard at write time, which is what keeps its host members and sessions one
consistent state. The concurrent test is STRESS evidence plus a deterministic error-path test, not a
proof of formal race freedom.

**T24 - `commit_host_view` is transactional on failure.** Before assigning the candidate it captures
the complete previous `host_registry`/`host_agents`/`host_config`; on ANY `Store::save` error it
restores all three before releasing the guard. The failed host value is therefore never observable
to a concurrent session commit, and the file on disk stays the last successfully written document.
A route-level rollback (`restore_registry`/`restore_agents` -> `sync_store`) still runs for its own
in-memory state and is idempotent with the restored store view: it re-assigns the same previous
values. Pinned deterministically by
`tests/http_host.rs::a_failed_host_write_restores_the_previous_view_before_a_session_commit`, which
turns `state.json` into a directory (rename fails with `EISDIR`, no permission bits involved), fails a
host write carrying a tombstone/agent retirement/config move, checks memory and `database_of`, then
runs an ordinary session commit and asserts the document holds the OLD host members plus both
sessions and contains the failed model nowhere.

**C9 - frozen row membership.** `Store::definition_core_names` reads the persisted
`HarnessDescriptorRecord.core_tools` when present, like underload's `record.definition.coreTools`, so
a later provider/config change does not flip an old session's `declared` figure. Current live
registration still gates the call axis, and created core rows remain `declared: false`. Pinned by
`tests/discovery.rs::a_restore_keeps_frozen_core_membership_across_a_config_change`.

**C10 - direct-store delete atomicity.** `Store::delete_session_tool` performs every refusal check
before mutating, so a direct caller that gets the unknown-name 404 cannot un-withhold a name as a side
effect. Pinned by
`tests/discovery.rs::deleting_an_unknown_name_does_not_touch_the_conversation_switch`.

**A3/A4 - the unknown-tool sentence names current declarations.** It filters catalogue rows through
`tools::is_declared_with` (registration, operator deny, conversation switch, core/grants) and the
session's effective created names through the same deployment switch; an empty answer is `none`,
never the static `ENTRIES` table. Pinned by
`tests/tools.rs::the_unknown_tool_sentence_names_only_current_declarations`.

**T24 final verification (after the last edit).** From `packages/typecrate/harness`: `cargo test` -
**696 passed, 0 failed, 1 ignored** across 25 result targets (including doc-tests). The ignored item is
the T18-F1 child probe; its parent
`tests/http_sessions.rs::the_deployment_switch_gates_the_seed_and_discovery_but_not_the_operator_door`
passed and spawns it with `--exact --ignored` in a second OS process. `cargo check --all-targets`,
`cargo clippy --all-targets -- -D warnings` and `cargo fmt -- --check` are clean;
`cargo test --manifest-path ../services/Cargo.toml --test harness_gateway` is 8 passed, 0 failed.
The T24 rollback test was checked RED (its restore arm temporarily removed: it failed at "the failed
tombstone is not in the live registry") and GREEN after restoring the byte-identical file. Logs:
`Temp/typecrate-rollback-correction/`.

## Unrestricted admission - 2026-12-11 (L-T5)

The deployment decision is a TRUSTED-LAN, unauthenticated harness: every origin, port and path is
admitted and request volume is not a refusal reason. This section is the current state; older
sections that quote a retired cap are marked SUPERSEDED in place above.

### What was removed (source of truth: `src/`)

| Retired admission | Where it used to live | Current behaviour |
| --- | --- | --- |
| REST + WS `Origin` gate (403 sentences) | `origin.rs` policy, `api/mod.rs` step 1, `stream/mod.rs` step 1 | Deleted. Any origin - foreign, LAN, `null`, malformed - reaches the dispatcher/upgrade. `origin.rs` keeps only `parse_url` (used by config and models). |
| CORS | none inside dispatch | `server.rs` adds ONE outermost `from_fn` layer on the standalone router: preflight (`OPTIONS` + `Access-Control-Request-Method`) -> `204`; every other response gets `Access-Control-Allow-Origin: *`, `Allow-Methods: *`, `Allow-Headers: *, Authorization`, `Expose-Headers: *`, `Allow-Private-Network: true`; never `Allow-Credentials`. Applies to REST, errors, static mirror, plain 404 and the WS 101. The services bridge keeps its own wildcard layer and does not double-wrap. |
| Body caps: 1,000,000 / 16 MiB, declared-length fast 413 | `contract::MAX_BODY_BYTES` / `MAX_SUBMIT_BODY_BYTES`, `api/mod.rs::body_limit_for`/`read_bounded`/`declared_length` | Deleted. `BodyReader` has no limit; `read_json` streams to end. Media-type 415, malformed-JSON 400, whitespace-as-`{}` and lazy reading stay. `DefaultBodyLimit::disable()` on the standalone router keeps future extractors unbounded. `BODY_DRAIN_GRACE_BYTES` survives only as a DRAIN budget after an early semantic refusal; it never rejects. |
| Task text 200,000 chars | `contract::MAX_INPUT_CHARS`, `store/session.rs::validate_input` | Deleted; trim + non-empty rule stay. |
| Base URL 2048 / model 256 chars | `config::{MAX_BASE_URL_LENGTH,MAX_MODEL_LENGTH}`, `config.rs` (3 sites), `api/config.rs` (2 sites) | Deleted. Non-empty and absolute http(s) rules stay (redacted refusal included). |
| Attachments: 4 per turn, 4 MiB each, 8 MiB total | `contract::{MAX_ATTACHMENTS_PER_TURN,MAX_ATTACHMENT_BYTES,MAX_TOTAL_ATTACHMENT_BYTES}`, `attachments.rs` | Deleted. Grammar, required fields, MIME tables, magic signatures, canonical base64, decode>=1 and size==decoded stay. `decoded_bytes` uses saturating arithmetic (the retired `div_ceil(3)*4+4` ceiling was the `usize::MAX` overflow hazard). Provider media grouping in `transport.rs` keeps its own 4/8 MiB constants - that is provider-message shaping, not admission. |
| `#LABEL` results: 16 per task | `contract::MAX_RESULT_REFERENCES`, `store/turns.rs::bind_references` | Deleted; reference grammar and target binding stay. |
| Pending tasks: 100 -> 429 | `contract::MAX_PENDING_TASKS`, `store::{MAX_PENDING_TASKS}`, `store/turns.rs::submit_queued` | Deleted; sequencing, lanes and the pump stay. |
| Page size 100 | `contract::PAGE_LIMIT_MAX`, `paging::resolve_limit` | `PAGE_LIMIT_MAX` is now `UNBOUNDED_LIMIT`; default 25, lower bound 1 and JS safe-integer coercion stay. The 400 message names the new ceiling. |
| WS subscriptions 64 -> 4401 | `contract::ws_stream_limits`, `stream/broker.rs::subscribe` | Deleted. The published value is `UNBOUNDED_LIMIT`; tunable minimum 1 remains, maximum is the sentinel. |
| WS inbound frame 16,384 -> 1009 | `stream/protocol.rs::parse_client_frame`, axum/tungstenite defaults | Deleted. `max_client_frame_bytes` publishes `UNBOUNDED_LIMIT`; `WebSocketUpgrade` sets `max_message_size(usize::MAX).max_frame_size(usize::MAX)` so the transport default cannot undercut the advertisement. |
| WS messages 32/s -> 4429 | `stream/connection.rs` (`allow_rate`, window fields) | Deleted. `client_messages_per_second` publishes `UNBOUNDED_LIMIT`. |

### What was PRESERVED (must not be mistaken for admission)

Media-type and JSON-shape refusal; the attachment grammars and signature checks; ID grammar; route
table/verb/mount rules; body laziness on 404/405 and the post-handler drain; traversal and the tool
sandbox; per-tool fetch/download/read/command bounds; model/tool result budgets; step/roster/created
tool/pending action/steer limits; provider retries and media grouping; WS `welcome`, heartbeat 4408,
ack/replay windows, send queue, drop-oldest-droppable, 1013 sustained stall, close codes 1000/1001/
1002/1003/1007/1012/1013.

### Publication

`contract::UNBOUNDED_LIMIT = 9_007_199_254_740_991` (`Number.MAX_SAFE_INTEGER`) is published for
`body_bytes`, `submit_body_bytes`, `input_chars`, `pending_tasks`, `attachments_per_turn`,
`attachment_bytes`, `total_attachment_bytes`, `result_references`, `page_limit_max`, and in the WS
`welcome` for `subscriptions_per_connection`, `max_client_frame_bytes`,
`client_messages_per_second`. It is a real JSON number, never `null`, never a serde non-finite.
`tool_result_bytes` remains 32,768 and the other enforced bounds keep their numbers.

### Code map

`src/contract.rs` (sentinel, `service_limits`, `ws_stream_limits`), `src/paging.rs`,
`src/api/mod.rs` (dispatch + `BodyReader`), `src/server.rs` (CORS layer, `DefaultBodyLimit::disable`),
`src/stream/{mod,connection,broker,protocol}.rs`, `src/store/{mod,session,turns,read}.rs`,
`src/attachments.rs`, `src/config.rs`, `src/api/{config,sessions,actions}.rs`, `src/transport.rs`,
`src/origin.rs` (URL reader only), `src/error.rs` (comments), `src/bin/server.rs` (unchanged help;
it never advertised a cap).

### Verification (run after the last edit, from `packages/typecrate/harness`)

`cargo test` focused targets: `foundation` 22 passed, `http_host` 19 passed, `delivery_surface` 14
passed, `store` 41 passed, `stream` 25 passed, `http_sessions` 36 passed + 1 ignored, `plugins` 24
passed. Full `cargo test --no-fail-fast`: every target passed EXCEPT `tests/routes.rs`, whose
contract pin re-reads the live TypeScript source and observed a NEW `POST
/v1/harness/sessions/{session_id}/sample` template added concurrently (23:21) by another lane
(contract now 54 templates / 76 operations; this crate mounts 52/74 and deliberately holds back
`regenerate`). That failure is external to the admission wave and is reported to the orchestrator.
`cargo fmt -- --check` clean. `cargo check --all-targets` clean. `cargo clippy --all-targets -- -D
warnings -A clippy::doc_lazy_continuation` clean; the bare clippy command still fails on a
PRE-EXISTING `doc_lazy_continuation` in `src/tools/mod.rs:1221-1223`, untouched by this wave.
