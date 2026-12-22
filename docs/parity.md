# typecrate/harness ↔ underload/harness parity

Status record for the **delivery surface** of the Rust port: the behaviours the TS reference serves
around its API mount (`packages/underload/harness/src/server`) and the probe surface the executable
adds on top of them. The goal of the crate is a one-to-one Rust replacement of
`packages/underload/harness`, so every row below states the TS authority it is ported from, or says
plainly that it is a **Rust-side extension** with no TS counterpart.

## Authority, and where it can move under you

* **Contract**: `packages/underload/harness/src/harness-server.swagger.yaml` — the OpenAPI document.
  There is no `harness-server.ts`; the contract is the yaml and nothing else.
* **Runtime**: `packages/underload/harness/src/server/*.ts` for the HTTP/stream surface and
  `packages/underload/harness/src/engine/**` for what the routes ask the kernel to do. Where the two
  disagree, the yaml is quoted as the promise and the `.ts` as the behaviour, and the disagreement is
  written down under "Deltas" rather than resolved silently.
* **Commit**: the reference tree this parity was derived from is
  `e66bce87777cb5f53504dbc47ad38ebd2c0ca6ff`. `packages/underload/harness` is a **nested repository**
  that the enclosing workspace reports as untracked (`?? packages/underload/harness/`), so its HEAD
  can move without a single diff appearing in the outer `git status`. Re-run `git -C
  packages/underload/harness rev-parse HEAD` before trusting any `path:line` in this file; every line
  reference below was read at the commit above.

## Closed

| Surface | Rust | TS authority | Behaviour pinned |
| --- | --- | --- | --- |
| Static mirror (media type, cache, size, HEAD) | `src/static_files.rs` | `static.ts:12` (`MIME_TYPES`, 11 entries), `:27` (`application/octet-stream` default), `:47-49` (assets-dir rule), `:51` (`Content-Length` from `stat`), `:53-56` (HEAD ends without a body) | `public, max-age=31536000, immutable` **only** for a path containing `${sep}assets${sep}`; everything else `no-cache`; size header equals the file's own byte length |
| Mirror path resolution | `src/static_files.rs` (`StaticMirror::resolve`, `percent_decode`) | `static.ts:72` (GET/HEAD only), `:83` (`/` → `/index.html`), `:84` (resolve), `:87` (containment), `:86,93-96` (traversal, SPA fallback) | `%2e%2e%2f` never leaves the root; an extensionless unknown route falls back to `index.html`; an unknown **asset** stays a 404 instead of becoming HTML |
| Verb handling outside the mount | `src/server.rs` (`delivery_fallback`) | `static.ts:72` declines a write verb; `start.ts:409` then answers | `POST/PUT/PATCH/DELETE/OPTIONS` on a mirror path is the terminal plain 404, never a 405 and never a body |
| Terminal 404 of a delivery listener | `src/server.rs` (`plain_not_found`) | `start.ts:165-174` | `404` + `text/plain; charset=utf-8` + body exactly `Not found`; it does **not** name the mount |
| Ownership of non-mount paths | `src/server.rs` (`delivery_fallback` prefix test) | `handler.ts:277` — the static handler owns everything outside the mount, decided by `pathname.startsWith(STANDALONE_MOUNT)` | the mount wins first, so `GET /v1/harness/health` stays a dispatcher answer even when the mirror contains a `v1` directory; prefix-shaped non-mounts (`/v1/harnessXYZ`) still belong to the dispatcher |
| Dispatch order | `src/server.rs` (`router_with`) | `start.ts:404-414` (`api → serveStatic → sendNotFound`) | **api → mirror → plain 404**, and nothing else. The reference has no docs route, so neither does the crate: a mirror file named `docs` is served by the mirror, and with no mirror configured `GET /docs` is the plain 404 |
| Listen/serve startup | `src/bin/server.rs` (`run`), `src/server.rs` (`serve`, `serve_on`, `serve_with`, `serve_on_with`) | `start.ts:400-441` | bind **one** port, then read the bound address back (`start.ts:439-440`), then serve; shutdown drains the listener before the final state write, and `server::flush` is the port of `dispose()` + `drainIo()` (`start.ts:319-340`) |
| Listen config | `src/listen.rs` | `start.ts:160-161` (defaults), `dev.ts:96-106` (port rules), `src/server/cli/index.ts:377-380` (exit code) | flag → env → default precedence; defaults `5181` / `127.0.0.1`; `auto` = port `0`; a non-integer or out-of-range port refuses with `invalid port: <what you typed>` (`dev.ts:101-105`) |
| Host values | `src/listen.rs` (`ListenConfig::address`) | `start.ts:436` — TS hands the host string to `http.createServer`, which resolves it | a **hostname is legal** (`--host localhost`, `--host example.invalid`): the name is resolved with `to_socket_addrs` at bind time, preferring an IPv4 answer, and an unresolvable name is the bind-time refusal that exits `1`. Resolution is lazy, so `--help` still prints without a network |
| Probe surface | `src/bin/server.rs` (`parity`), `src/manifest.rs` (`parity-manifest`) | none — a Rust-side addition | one `PARITY-LISTEN <json>` line on stdout, nothing else on stdout, clean SIGTERM drain |
| Parity manifest | `src/manifest.rs` | none — a Rust-side extension | the route table the router mounts, plus the delivery arms a listener actually owns: `delivery` keys are `not_found` and `static_mirror`, in that order |
| Stream frame plane | `src/stream/broker.rs`, `src/events.rs` | `server/stream/broker.ts`, `engine/shared/harness-stream.ts:56,62` | **6 client message types** (`hello`, `subscribe`, `unsubscribe`, `ack`, `ping`, `bye`) and **7 server message types** (`welcome`, `subscription_state`, `update`, `resync_required`, `error`, `heartbeat`, `pong`), and the 16 `update` kinds are the contract's list, in the contract's order (`contract::HARNESS_WS_UPDATE_KINDS`) |
| Registry publishes | `src/store/agents.rs`, `src/api/session_tools.rs` | `api.ts:4143-4146,4280,4323-4326,4365` (`agent.registry_updated`), `api.ts:4686,4841,5085` (`tool.registry_updated`) | a roster write publishes `agent.registry_updated` with `{agent_id, fields}` (`action: removed` on a DELETE, no `fields`); a tool verb publishes `tool.registry_updated` with `{name, created}` (registration), `{name, enabled}` (the enable-only PATCH) or `{name, removed: true}` (unregister). A PATCH that changes the declaration **and** the switch publishes **one** frame, because the reference's enable half is folded into the registration path (`api.ts:4955-4970`) |
| Thread-cap status | `src/store/threads.rs` (`thread_cap_roster_error`, `thread_cap_submit_error`), `src/store/turns.rs` (`open_host_thread`) | `engine/harness.ts:8052-8056` (the sentence), `server/api.ts:5277-5281` + `server/handler.ts:319-320` (the unwrapped 500), `server/sessions.ts:10318-10338` (the 429 mapping) | ONE runtime sentence, TWO codes, because only one route classifies it. An **unfocused** submit answers **429** with `Could not open a new thread: This session already has <n> independent threads; delete a terminal one before creating another (maximum 256).` (`sessions.ts` wraps it by regex). `POST {root}/sessions/{id}/threads` wraps nothing, so the throw reaches the listener's uncaught handler and answers **500** with the same sentence UNWRAPPED, as `{error:{message}}` — the swagger's create-route arms are 201/400/404/413/500, with no 409. A 409 on the create route was the crate's own classification and is gone. |

## Closed: bounded registry inspection (T13, 2026-12-01)

`toolList` and `toolManage`'s four READ operations execute here, ported from
`packages/underload/harness/src/engine/tools/runtime/{toolList,toolManage}.tool.ts` and
`engine/core/tool-inspect.ts` (the 2026-12-01 tree). The five management rows' descriptions and
schemas were re-synced against the TypeScript metadata literals in the same pass.

| Operation | State | Wire |
| --- | --- | --- |
| `toolList` (`offset`, `limit` 1-100 default 10, `fields`) | executed | `{tools, page}`; `page` = `{offset, limit, hasMore, nextOffset?, budgetTruncated?}`; 24 KiB producer budget, 32,768-byte delivery |
| `toolManage list` (`limit` 1-100 default 5) | executed | same envelope over details rows; a `list` row equals `details` key for key |
| `toolManage details` | executed | `name, description, tags, visibility, enabled, hasSource, parameters?, sourcePath?, revision?, format?, checks?`; an UNCONFIGURED catalogue row adds `availability` (`state: "unconfigured"`, `environment`, `hint`) and reports `enabled: false` |
| `toolManage source` | executed for a session-created revision | `name, sourcePath?, moduleText?, source?, dependencies, format, revision, checks` |
| `toolManage path` | executed, read-only | `{folders: []}` plus `name` / `sourcePath` for a known created tool; `createPath` never (no configured folders) |
| `toolManage create` / `update` / `reload` | REFUSED, no mutation | capability sentence naming the missing runtime compiler |
| `details` / `source` field window (`field`, `startByte`, `maxBytes` 1-65,536 default 16,384) | executed | `{name, field, form, offset, offsetAligned?, bytes, totalBytes, hasMore, nextOffset?, text}` |
| an oversized `details` / `source` / list row | executed | largest field ABSENT and named in `fieldsWithheld.<field>` = `{bytes, form, fetch: {tool: "toolManage", arguments: {operation, name, field}}}`, with `budgetTruncated: true` |

The shared bound lives in `src/tools/inspect.rs` (`inspect::{payload_bytes, withhold_fields, window,
page_cursor}`): the page budget is measured in the escaped `modelPayloadBytes` currency; rows are
dropped whole, never cut; the lone remaining oversized row is compacted (name kept, cursor advances
past it, omitted bytes reachable through the marker); a field window is a UTF-8 byte slice with
forward alignment at a mid-codepoint offset, a one-code-point floor, a terminal empty window exactly
at EOF and a refusal past it.

**Wire-contract differences, all stated rather than hidden:**

* **No `form: "json"` arm for ill-formed strings.** The reference serves an ill-formed UTF-16 string
  as its `JSON.stringify` text so a lone surrogate (`\udXXX`) survives UTF-8. A Rust `String` is
  valid UTF-8 by construction, and `serde_json` REJECTS an unpaired surrogate in a JSON document at
  parse time (it does not decode it to U+FFFD), so such a document never reaches a tool body; strings
  are `form: "text"`, everything else `form: "json"`. The marker/window shapes are otherwise
  identical.
* **JSON object KEY ORDER** is this crate's row-construction order (`serde_json` runs with
  `preserve_order`), which is the reference's order for every shape above; key order is semantically
  irrelevant to both parsers, so it is not claimed byte for byte.
* **An unknown `toolManage source` name** answers the toolbox's "not registered" sentence rather than
  the reference's generic "no editable source revision" one. The crate knows the difference between a
  REGISTERED-but-uncaptured row and an unknown name, and the more precise sentence is the honest one;
  a registered catalogue row keeps the reference's prepared-definition sentence verbatim, while a
  catalogue row this build never registers (`MISSING_CAPABILITY`) answers "not registered" too.
* **`toolRequest`'s scoped-run paragraph is implemented (T14, below).** T13 re-synced the row's
  prose but left the body unchanged; T14 made the body execute the discovery contract, including
  `forbidden` and the conversation's withheld set. The T13 table above remains the record of the
  inspection surface only.

**Unavailable, with the exact reason:** baseline `source` (a catalogue row was registered from a
prepared definition; no module text was ever captured here), `path` resolution of a caller-supplied
path (needs the Node source compiler), and every `create`/`update`/`reload` mutation (same compiler).
No dynamic declaration is claimed callable, and no marker is ever emitted for content the crate
cannot serve.

## Closed: executable tool discovery and the capped toolbox (T14, 2026-12-01)

`toolRequest` now executes the reference's discovery contract instead of advertising it, ported from
`packages/underload/harness/src/engine/core/discovery.ts` (`selectTools`, `rankDeclared`,
`vocabulary`) and `engine/harness.ts` (`requestToolsFor`, `enableTools`, `setActiveTools`,
`applyToolSwitch`, `declaredForDiscovery`, `launchToolCall`). ONE state serves every view: the
per-session capped vector `SessionState::discovered_tools` (newest-selection first) plus the
conversation switch `SessionState::disabled_tools`. Declarations, the launch gate, the toolbox rows
and the persisted document all read that state, so they cannot disagree.

### The `toolRequest` call

| Contract | State | Wire |
| --- | --- | --- |
| `names` / `tags` / `regex` | executed | exact names are case-sensitive and keep caller order; tags are trimmed, lower-cased and de-duplicated; `/source/flags` regex compiles with `i`/`m`/`s` (and the JS-only `g`/`y`/`u`/`d`/`v` flags accepted and ignored); an empty or invalid regex is a FAILED CALL, never an empty success |
| ranking | executed | each row ranks by its STRONGEST criterion: exact name (caller order) > regex name > tag score; within tags exact 4 > prefix 3 > contains/reverse-contains 2, breadth only breaks a tie; a 3+-character fuzzy name/description rung scores 1 |
| `limit` | executed | finite numbers are floored and clamped at 0; it narrows THIS answer and slot admission only and can never raise the 32-name bound |
| base answer | executed | `{enabled, tools, matched, omitted}`; `tools` rows are `{name, description, tags}`; `matched` is the WHOLE union; `omitted` = matched minus returned minus `forbidden` searchable matches (cut by `limit`/the cap, not by denial) |
| `unmatchedTags` / `unmatchedNames` / `availableTags` | executed | absence-conditional. `unmatchedTags` also probes the declared core view; `unmatchedNames` names exact matches that selected nothing; `availableTags` is the sorted searchable vocabulary and appears only when nothing matched |
| `alreadyAvailable` | executed | the declared core view matching the query, minus denied names; never selected, never enabled, spends no cap slot |
| `forbidden` | executed | denied searchable matches plus denied core matches, each `{name, reason, allowed: []}` with the operator sentence and its discovery loop-breaker. Denial is partitioned BEFORE `limit`; the name is never written into the capped set |
| `evicted` | executed | the previous slots displaced by this call, absence-conditional; retained prior entries fill leftover capacity and are never repeated in `enabled` |
| `remaining` / `truncated` / `note` | not emitted | the reference emits none of the first two here; `note` only exists for rank-projected core names this build does not have (see deltas) |

### The capped state, the seed, and the switch

* **Cap and order.** At most `MAX_ENABLED_TOOLS = 32` searchable names, newest selection first.
  Every `toolRequest` round (and every enable switch) runs the same kernel: deduplicate matches, take
  the leading 32 as the new set, fill leftover capacity from retained previous entries in old order,
  report the remainder as `omitted` and previous entries that lost their slot as `evicted`. A repeat
  query is idempotent.
* **What may hold a slot.** Only a live, executable searchable registration: a catalogue row not in
  `MISSING_CAPABILITY`, or a created tool whose registered visibility is `searchable`. Core rows are
  declared on every request and never occupy a slot.
* **Server posture.** A new session runs the reference's `enableAllTools: true` seed
  (`seedSwitchableTools`): every executable searchable row in registration order (catalogue order,
  then created order), minus the deployment deny list and the conversation's switch, capped at 32.
  A reset forgets the conversation switch and re-runs that seed. A restore runs the SAME seed as a
  UNION (R3, 2026-12-20): the persisted set is pruned first, then every live seeded name the record
  never mentioned is appended after it, trimmed from the end at the cap - so a tool that became live
  after the document was written is enabled in every restored session.
* **The conversation switch.** The session PATCH `{enabled}` is accepted for EVERY registered name,
  core included, with no `protected` refusal and no idle gate. For a searchable name it moves the slot and
  the withheld set together; for a core/slotless name it moves only the withheld set. Repeating a
  decision is accepted and is a real (idempotent) write. A withheld name leaves the declarations, the
  capped set and discovery's searchable pool; a model call answers the conversation sentence
  `Tool "X" is switched off for this conversation by its user. Calling toolRequest will not find it
  and asking again will not change this answer.` The operator/manual door still runs it.
* **Protection is the UNREGISTER axis, not the switch.** `protected` is the live registration's
  `visibility: "core"` (catalogue or created), not "declared", not "enabled", and not a static union.
  DELETE refuses a protected name with 403; a name with no session-local registration (a plain
  inherited catalogue row) with 400; a discovered membership or created revision succeeds with
  `{deleted: true, tool_id, session_id, removed_created, restored_inherited: false}`.
* **Row matrix.** `declared` is the core view minus the conversation switch; `enabled` is the call
  axis (core + the capped set) minus the switch; `origin` is `created` if this session installed a
  revision, else `discovered` if the capped set holds the name, else `catalogue`; `protected` is the
  live registration's core visibility. `scope` is `session_required` for the two control-plane names
  (`toolRequest`, `tasks`) and `session_only` for every other row, including protected `toolCancel`
  and core `read`.

### The launch gate and the deployment switch

A MODEL call resolves the name, then refuses in the reference's order: deployment deny
`Tool "X" is disabled on this server by the operator.`, conversation switch (sentence above), then
the capped set (`Tool "X" is registered but not enabled yet. Call toolRequest with tags like "a", "b",
"c" to enable it.`). The required-property check runs AFTER those gates, so a guessed withheld name
reads the gate rather than a schema complaint. A MANUAL/REST call bypasses all three exactly as the
reference's `harness.executeTool`, nested `context.callTool` and REST execution doors do; the
deployment switch is not a security boundary, it is a model-reach switch.

The deployment switch (`src/tools/settings.rs`) is one live per-root table seeded from the document's
`toolSettings` member and read by declarations, the launch gate, the seed and discovery. `PATCH
{root}/tools/{id}` accepts every LISTED catalogue name (the listed core rows included), one boolean
field, no idle gate; it applies live, writes the durable member (an empty deny list removes the
member), and answers the settings counter, which bumps on every accepted switch including an
idempotent one. A session's own
row keeps its membership when the deployment denies a name; only the model's reach changes, and
re-enabling revives it with no rebuild.

### Persistence

`core.discovery` is additive to the v1 envelope and has two members:

* `enabled` — the capped set as an ordered array, newest first; and
* `withheld` — the conversation switch, sorted.

`core.disabledTools` remains the older spelling of the same switch and is still written (sorted), so a
v1 reader that predates discovery round-trips the decisions it recorded. Restore READS BOTH and
unions them. A missing `discovery` member, or the boolean `enabled` an earlier build persisted,
restores as "no discovery recorded" (empty set); a create then seeds, and since R3 (2026-12-20) a
restore runs the same union seed after its prune, so a pre-feature snapshot comes back with the full
toolbox. Restore drops duplicate, core, vanished, removed-created and withheld
entries and trims to 32, preserving the leading (newest) entries, then appends the seeded names the
record never named (trimming from the end at the cap). `core.agentTools` stays persisted
but is no longer read by the discovery state: the reference's discovery state is session-wide.

### Deliberate deltas

* **No per-session registry overlay, so a discovered catalogue DELETE does not remove the row.**
  The reference unregisters the name from the session's registry. This build only drops the session's
  membership: the static catalogue row survives as `origin: catalogue, enabled: false`, and a repeat
  DELETE is the inherited-name refusal. The receipt still states `restored_inherited: false`.
* **Created tools are declarations, never compiled bodies.** Discovery can select, declare and
  enable a created tool; a call that passes the launch gate answers
  `This tool has no Rust implementation in this build.` The reference executes the installed module.
  A content PATCH on a catalogue row is likewise the capability refusal (403), because replacing a
  compiled tool needs the runtime compiler this build does not embed.
* **One fixed bound, no `maxEnabledTools` knob.** The reference can configure the cap; this crate
  exposes no configuration surface for it, so the library default 32 is the server's only value.
* **No `note` field.** The reference emits `note` only for rank-projected core names that are
  registered but undeclared for the caller's rank, and this build has no rank projection at all. A
  withheld or unknown core name already has its own honest absence (`forbidden`/`unmatchedNames`),
  so the condition can never arise and the field is never emitted.
* **`forbidden.allowed` is always `[]`.** That array describes the delegation run's allowed target
  scope; the delegation runtime is unported, so no run scope exists. The field is still emitted, as
  the reference emits it, because it is part of the wire shape rather than a claim about this build.
* **No `remaining`/`truncated` on `toolRequest`.** Those are the T13 inspection PAGE fields, not
  discovery fields; `omitted` and `evicted` are the discovery arithmetic and remain the only loss
  fields.

## Corrected: live reads, per-request declarations and strict management schemas (T17, 2026-12-01)

T15/T16 found the T13 inspection surface answering from a TURN-START snapshot, the provider loop
re-sending one declaration vector forever, and two management surfaces promising more than this build
registers. The corrections, all pinned by tests:

* **Live per-call registry state.** `ports::ToolLedger` is no longer a snapshot-only seam. The store
  implements it as `store::tools::LiveToolLedger`, which reads the named session under the store lock
  on every call (`created_tools`, `policy`, `snapshot`, `declarations`). `TurnInput::tool_ledger` is
  that live handle; `TurnInput::tools` is only the fallback for a bare executor test. Each turn call
  resolves ONE `ToolSessionSnapshot` for the entries that read the registry (`toolList`,
  `toolManage`, a created revision), so the policy used by the launch gate and the rows the call
  reports cannot straddle a switch, a create, or a `toolRequest` executed earlier in the same turn.
  `ToolExecCtx::ledger` remains a one-call snapshot (`SnapshotToolLedger`), which is what `toolList` /
  `toolManage` read. `Store::tool_ctx` (the REST/manual door) already built policy and ledger from the
  state under its caller's guard; it keeps that one-call posture.
* **Declarations per provider attempt.** `src/turn.rs::request_with_retries` calls
  `ToolLedger::declarations()` immediately before EVERY attempt (retries included). A schema-bearing
  searchable tool enabled by a same-turn `toolRequest` appears in the very next request of that turn;
  the set is current, never cumulative. `tests/turn.rs` scripts a provider and a live ledger for both
  the same-turn case and the retry case.
* **The live inventory.** `toolList` and `toolManage list/details/source` now read the rows this
  deployment REGISTERS (`tools::registration_of`): a `MISSING_CAPABILITY` name is absent and answers
  the toolbox's "not registered" sentence; `delegate` LEFT this absent set in W7/T15 (declared iff
  the roster declares delegation — a flat roster never registers it), and the thread controls stay
  absent (`toolCancel` LEFT this absent set in W5b-ii: the scheduler landed, so
  the control registers — see the row below). `search` without a credential and `fetch` when the
  deployment switched it off are kept as DELIBERATE unconfigured rows: their details row carries the
  explicit `availability` block and `enabled: false`. The catalogue's five management declarations are
  unchanged, and `tests/tools.rs` pins an executable control (`read`) as still enabled.
* **Strict management schemas.** `tools/validate.rs` enforces the keywords `toolList`/`toolManage`
  actually declare: top-level object, `required`, `properties`, `additionalProperties: false`,
  `type` (an `integer` is a finite zero-fraction JSON number, so `2.0`/`1e2` count and `2.5` does
  not, exactly as `Number.isInteger`; integer ranges compare through i128 so no lossy cast can move a
  `u64::MAX`/`i64::MIN` into range), `enum`, `minimum`/`maximum`, `minLength`/`maxLength`,
  `minItems`/`maxItems`, and nested `items` object rules (the `dependencies: [{path, text}]` member).
  T21-A1 strips the reference's reserved `async` switch BEFORE this gate (a non-boolean is the
  readable type refusal; a tool-declared `async` property is the tool's own). A supplied invalid
  value is a `ToolFailure::Rejected` and reports no duration; defaults remain reachable only for
  OMITTED fields. Every OTHER entry keeps the `required`-only rule, so this stays a NARROW management
  gate, not a crate-wide JSON-Schema implementation. Tests drive the REAL dispatch through
  `tests/tools.rs` plus `src/tools/validate.rs` unit tests.
* **The toolManage caveat is model-visible.** `ToolRuntime::declarations` and the `toolRequest` rows
  append `tools::host_caveat` text to `toolManage`'s model-facing description: only
  `list`/`details`/`source`/`path` and their windows execute; `create`/`update`/`reload` and `path`
  resolution need the unavailable compiler. `Entry::description` and the `toolManage details` row stay
  the exact TypeScript mirror.
* **Small required fixes.** `inspect::window` uses saturating arithmetic, so a direct `usize::MAX`
  width neither panics nor defeats the delivery budget; `withhold_fields` treats `null` as a
  four-byte candidate (only `undefined` is filtered in TS, and JSON has none); the lone-surrogate
  notes now state that `serde_json` REJECTS an unpaired surrogate at parse time instead of claiming a
  U+FFFD substitution.

## Closed: multi-question `actionRequest` (2026-12-02)

`actionRequest` now accepts TWO mutually exclusive forms, mirrored from the reference contract:

| Form | Arguments | Result |
| --- | --- | --- |
| single (legacy) | `{question, recommended, options}` | `{requestId, answeredBy, choice}` — the TS `HarnessActionResult`, with the option's `label`/`description` resolved from the question |
| batch | `{questions:[{question, recommended, options}, ...]}` | `{answers:[{index, requestId, answeredBy, choice}]}` in INPUT order (`index` is 1-based and FIRST, matching TS's `actionBatchAnswerOf` key order; descriptions omitted) |

* **Schema** (`src/tools/catalogue.rs`): one object with `properties` for all four keys, `anyOf`
  of the two required-key sets (`questions` branch first, then `[question,recommended,options]`),
  and `additionalProperties:false` at the top and at every question/option level. The schema
  literal and the tool description are byte-identical to T1's `ACTION_REQUEST_METADATA` in
  `tools/runtime/actionRequest.tool.ts` (2026-12-02), including every property description and the
  `anyOf` order. The batch array is 1-10 entries (the parked-action ceiling) and the description
  states 1-10. Per question: question trimmed 1-4,000, options 2-8, option id 1-32 matching
  `/^[A-Za-z0-9_-]+$/ and unique within its question, label 1-120, description ≤500,
  `recommended` an offered id. Mixing the forms is a readable tool rejection.
* **Schema text counts UTF-16 code units (D4).** Every bounded text description says the limit is
  UTF-16 code units and that "one astral character such as an emoji counts as 2", matching the
  runtime gate (`src/action_wire.rs:21-23`, JS `String.length`) rather than a JSON Schema
  `maxLength` code-point count. The wording is repeated per field because a provider may project
  only one property description, and stated once at the top of the tool description. The
  4,000/120/500/32 limits themselves are unchanged.
* **Reserved `async` switch** (`src/tools/mod.rs`, `src/tools/validate.rs`): `async` is a
  CALL-LEVEL switch, not an action argument, so the shared `strip_reserved_async` gate removes it
  before the exact-key check - the TS harness accepts `{"async": true}` on `actionRequest`
  (`harness.tool-async-switch.test.ts:1400-1452`). A boolean is accepted and **ignored**: this
  crate has no background tool-call mode (the turn loop awaits every call in order,
  `src/turn.rs:423-431`, and `ToolExecCtx` carries no mode field), so the call always runs inline.
  A non-boolean is the reference's readable type refusal; every other undeclared key is still a
  rejection. This is an acceptance-parity fix, not a mode override.
* **Fan-out** (`src/tools/mod.rs`): `join_all` mints N ordinary `ActionHost::request` calls, whose
  store host registers one pending entry (one `requestId`, one card, one
  `/actions/{request_id}/answer`) per question on the future's first poll. No route or wire
  request/answer shape changed. The tool result is withheld until EVERY future settles. A failure
  fails the whole call (a partial `answers` array as a SUCCESS would read as a complete batch),
  but the sentence is TS's (D9): the PRIMARY failure is the LOWEST failed input index, named
  1-based as `actionRequest owner handler failed for question N of M: <message>`, with
  ` Other questions also failed: questions[a], questions[b].` (0-based, this crate's spelling)
  when more than one question failed. The answers that DID settle are preserved in the same
  compact `{"answers":[…]}` document the success result uses, inside TS's obtained-answer note
  (D2/T-A). A single-form host rejection is `actionRequest owner handler failed: <message>`.
  Because `failed_outcome` delivers failures against the ordinary 32 KiB envelope, the note is
  capped there (answers dropped from the end, with an explicit omission marker) rather than letting
  the envelope cut it.
* **No sibling cancellation - host-driven difference.** TS runs the batch under one
  `AbortController` and aborts the siblings on the first rejection; `ActionHost` deliberately has
  no cancellation method, because the store owns the oneshot senders and a pending entry per
  question, so dropping a request future would leave a card pending forever. This crate therefore
  awaits all N futures and reports every failure afterwards. The REPORTED sentence matches; the
  cancellation behaviour intentionally does not.
* **Delivery** (`src/contract.rs`, `src/tools/result.rs`): the batch result is bounded at
  `ACTION_BATCH_RESULT_BUDGET_BYTES` (320 KiB of model payload since C3, via
  `completed_outcome_with_budget`), because ten 4,000-character custom answers can exceed the
  ordinary per-result cap in the escaped payload currency. The single form and every other tool
  stay at `MODEL_TOOL_RESULT_BUDGET_BYTES` (32 KiB). The per-turn aggregate ledger
  (`MODEL_TOOL_RESULTS_PER_TURN_BUDGET_BYTES`, 96 KiB) is unchanged, but note it has no production
  caller in this build, so it does not re-refuse a full batch; if it is wired in, it must move with
  this figure (a worst-case legal batch is ~282 KB of payload).
* **Cap**: `MAX_PENDING_ACTIONS` / `MAX_PARKED_ACTIONS` are 10 (published as
  `HARNESS_SERVICE_LIMITS.pending_actions`) and count every LIVE question in the SESSION, not one
  run (`sessions.ts:3604`), so a full 10-question batch fits whether it comes from one run or from
  several turns/runs. Before this change the store parser also refused questions over 2,000
  characters and option lists over 6; both now match the advertised 4,000 / 2-8 schema.
* **One parser, one answer bound**: the strict question validator lives in `src/action_wire.rs`
  (`core/action.ts`'s `ACTION_REQUEST_LIMITS`), and the model tool path, the host seam
  (`parse_action_request`) and the answer doors all use it. A custom answer is capped at 4,000
  UTF-16 code units on BOTH `POST /actions/{id}/answer` and the in-process store door; an
  over-limit answer is the TS 400 sentence `actionRequest.choice.text is N characters; the maximum
  is 4000.` rather than an answer that later makes the batch document refuse whole. The budget is
  counted in `payload::model_payload_bytes` (the escaped width inside the model request), where one
  control-character code unit costs 7 bytes: ten legal 4,000-unit answers are ~282 KB, so the old
  64 KiB figure refused legal multi-byte batches whole.
* **Both forms answer with the model-facing projection**: the recorded `HarnessActionAnswer`
  (`source`, optional `branchId`) remains the host-promise payload and the persisted
  `action_answer` event, but the TOOL result is TS's `HarnessActionResult` for the single form and
  the compact batch entry (with `index`) for a `questions` call. `branchId` never reaches the
  model, matching TS.

The contract is pinned by `tests/tools.rs` (schema and its UTF-16 wording, reserved-`async`
acceptance/strip, fan-out registration/wait, both result projections, 10×4,000 delivery, the
failure contract - 1-based primary index, other failed indices, preserved answers, single-form
prefix and the failure-budget cap - validation table), `tests/store.rs` (session-wide cap, the
strict parser table, the 4,000 answer bound, newest-64 history pruning and the listener-reentrancy
proof) and `tests/http_sessions.rs` (two cards, reverse-order answers, resume after the last
answer, the 4,001-character 400).

## Deliberate deltas

Each of these is a place where the crate states something the reference states differently. They are
not open work; they are the record of a disagreement, with the authority that produced it.

1. **`ids` on an invalidation frame vs the payload on the wire.** The contract types
   `tool.registry_updated` and `agent.registry_updated` as "pure invalidation with a non-empty `ids`
   list" (`harness-stream.ts:801-812`, `:887`), but the reference's own publish sites pass a
   **payload** (`{agent_id, fields}` / `{name, created}`), and `server/stream/broker.ts:551-578`
   spreads that payload into the frame with no projection to `ids`. The reference therefore never
   emits `ids` for these kinds. The crate delivers the payload verbatim, exactly as the reference
   delivers it, and `tests/stream.rs` pins the delivered shape. Changing either side is a contract
   edit, not a porting fix.
2. **What the cap counts — and when that can start to matter.** The reference's bound filters
   `origin === 'host'` rows (`engine/harness.ts:8047-8050`) and so leaves its own per-agent DEFAULT
   conversations out of the count, while the crate's gate compares `state.threads.len()` over every row
   it holds. Retired (inactive) rows are NOT part of this: the reference filters them out at
   `engine/harness.ts:8049` and the crate never stores one (`detach_thread` removes the row), so that
   source contributes exactly zero. The rows that would differ are `origin: 'agent'` conversations, and
   the crate cannot produce one over HTTP today — the only writer is `SessionState::resolve_thread`,
   which has no callers, and `POST {root}/sessions/{id}/threads` forces `origin: "host"` itself
   (`src/api/threads.rs:134-137`, behind the `CREATE_THREAD_FIELDS` gate at `:44`). **The observable
   difference right now is 0 on every route.** It is a forward-looking gap: once default conversations
   are materialized, the crate refuses EARLY by at most one row per agent and can never refuse LATE. A
   client that must run against both treats the sentence, not the number, as the signal.
3. **A relative `--static-root` is refused, not resolved.** TS `start.ts` silently `path.resolve`s a
   relative root; the launcher exits `1` naming the value it refused
   (`static root must be an absolute path`) rather than guessing the launch directory.

## Body refusals that still quote the serialiser (open, bounded)

The reference has a SENTENCE for every client refusal and even classifies some statuses by matching
its own sentences by regex (`server/sessions.ts:2036-2051` `attachmentErrorStatus`,
`:10326-10338` `threadError`), so a body that prints the serialiser's wording is a wire difference
even when the status is right. Wave W8 fixed the two routes the review probed and then ENUMERATED the
rest rather than chasing all 52 routes.

**Fixed here (`POST {root}/sessions`)**: the handler no longer decodes the body through
`contract::decode_body`, so no shape on that route can print serde. A non-string `title` is now
IGNORED, as the reference's `typeof` guard does (`api.ts:3421`) — it used to be a 400 quoting
`invalid type: integer \`7\`, expected a string` — and `settings: null` is now the reference's refusal
`"body.settings" must be an object.` (the reference skips only `undefined`, `api.ts:605-608`, and the
block label is the path the reference passes, not the bare word `body`).

**Remaining sites — 9 total, 7 on routes, 5 proven live (7 route → message pairs across 5 routes):**

| # | Route | Site | Internal text a client can read |
| --- | --- | --- | --- |
| 1 | `POST {root}/sessions/{id}/tasks` | `src/api/sessions.rs:348` | `` missing field `id` `` (an attachment with no `id`) |
| 2 | `POST {root}/sessions/{id}/tasks` | `src/api/sessions.rs:348` | `` missing field `turnId` `` (a `references[]` entry with no turn) |
| 3 | `POST {root}/sessions/{id}/tasks` | `src/api/sessions.rs:348` | `` invalid type: integer `7`, expected a string `` (`thread_id`) |
| 4 | `PATCH {root}/sessions/{id}/tools/{tool_id}` | `src/api/session_tools.rs:294` | `` invalid type: integer `7`, expected a string `` (`description`) |
| 5 | `POST {root}/harnesses` | `src/api/harnesses.rs:139` | `` invalid type: integer `7`, expected a string `` (`title`) |
| 6 | `PATCH {root}/harnesses/{harness_name}` | `src/api/harnesses.rs:228` | `` invalid type: integer `7`, expected a string `` (`title`) |
| 7 | `PATCH {root}/agents/{agent_id}` | `src/api/agents.rs:170` | `` invalid type: integer `7`, expected a string `` (`title`) |
| 8 | `POST {root}/sessions/{id}/agents` | `src/store/agents.rs:279` | `Invalid request body: <serde text>` — the prefix is the crate's own; every malformed field probed answered the ROUTE's sentence first, so this pair is static, not observed |
| 9 | `PATCH {root}/sessions/{id}/agents/{agent_id}` | `src/store/agents.rs:479` | same prefix, same caveat |

Two more decode sites exist and cannot leak today, so they are counted separately and not in the
seven above: `src/api/mod.rs:167` (`Ctx::body_typed`) has no route callers, and
`src/store/transcript.rs:301` answers a malformed transcript by storing it as an unreadable document —
the reference's reader-repair rule — rather than with a 400.

Closing items 1-7 means porting the reference's per-route validators (`requireObjectBody` +
`requireKnownFields` + the `settingsInputOf`/`readHarnessMessages`/attachment families), which is
outside this wave.

## Not ported, and not claimed

| Item | Why it is still open |
| --- | --- |
| **Storage root** | **CLOSED by W13/T26 (2026-12-21)** — the crate now writes the reference's v2 shard tree (`harness/index.json`, one `sessions/<id>/session.json`, one `threads/<tid>.json` per transcript, `events.jsonl` co-located — `src/persistence.rs`, mirroring `server/persistence.ts:15-33`), with per-shard atomic commits in the fixed order thread shards → session record → index LAST and the reference's `eraseVanishedShards` recursion; `HARNESS_DATABASE_VERSION` is `2` on both sides. The v1 stance is mirrored too: a `state.json` beside a tree is never read, migrated, rewritten, renamed or deleted by either build. The `rollback` journal record kind and its byte key order are ported (`src/journal.rs`: `JournalRollbackRecord`, `journal_rollback_line`, `append_rollback`, the widened `rewrite`) and pinned (`tests/persistence_v2.rs`). What stays open is deliberately narrow: the reference's digest skip gate (`commitShardIfChanged`) is not ported (every shard is rewritten each commit — stated divergence, self-heal kept), and one root still serves one runtime (each side's erase pass removes the other's footprints — `README.md` Deviations item 18). |
| **Lane / `worker` execution** | The reference runs conversations in worker lanes (`server/workers/**`). The crate accepts a lane-bearing submit and refuses `worker` execution rather than pretending to run it; the refusal wording names the crate's own limit. |
| **`delegate` / nested-run execution** | Same shape: the fan-out is refused honestly. The words "validated and accepted" were loose for tool ARGUMENTS and are now scoped: what the crate actually validates on that route is the NAME (`unknown_tool_message` for an unregistered name, `src/tools/mod.rs`) and, on every executable row except the two management entries, only the documented `required` properties (`missing_required`). The two MANAGEMENT entries are the exception: T15-F4/T21-A1 made `toolList`/`toolManage` enforce their declared `type`/`enum`/`additionalProperties`/ranges through `src/tools/validate.rs` and strip the reserved `async` key before that gate (a declared `async` property is the tool's own). Every OTHER entry still tolerates extra keys, so a `delegate` body with any extra key reaches the capability sentence. This is a NARROW management gate, not a crate-wide JSON-Schema implementation. Route BODIES are the separate matter covered under "Body refusals that still quote the serialiser" — the manual-execution routes do refuse `async` as a sibling of `parameters` (`Unknown field "async". Allowed fields: parameters.`, `src/api/mod.rs:1205-1216` with the field sets at `src/api/tools.rs:363` and `src/api/session_tools.rs:416`) while accepting it inside `parameters`. **W7/T15 UPDATE (2026-12-21): `delegate` is LIVE** — the capability sentence no longer fires for it (it left `MISSING_CAPABILITY`), and the declared-schema gate now runs on the door (`validate::against_entry` before `delegate::run`), so an over-ceiling `maxChars` answers `must be at most 8000` on the model path while the host path clamps loudly; the gates that remain are the door's own ordered refusals (rank rule at the site, opt-out, non-empty input, the brief gate). |
| **The catalogue rows describe the REFERENCE, not this runtime** | `src/tools/catalogue.rs` is a byte-for-byte copy of the reference's generated manifest, and it is HAND-MIRRORED — the generator its header names is not a checked-in artifact, so each re-sync is a dated wave recorded in `knowledge.md`. Eight rows (`agentManage`, `agentResult`, `delegate`, `threadFork`, `toolCancel`, `threadSend`, `threadList`, `threadRead`) were re-copied off the 2026-11-27 tree on 2026-11-27 — `threadRead` by a parallel lane between the two passes, and `agentManage` and `threadSend` again later the same day when a correction wave moved their text once more (the `answerMessageIndex` sentence, +339 chars, and the 2-char separator in the `threadSend` stopped-row sentence) — so the advertised rows and schemas now carry the reference's current prose and its two newest arguments (`threadFork.allowFamilyWrites`, `agentResult.message`) — while a call to any of the eight still answers the `MISSING_CAPABILITY` sentence, because the branch, thread, delegation and result-ring runtimes named above are unported (SUPERSEDED five times since: W6/T14 retired `agentManage`/`agentResult`, W7/T15 retired `delegate`, W7b/T16 retired `threadFork`, W8/T17 retired `threadList`/`threadRead`, and W8b/T18 retired `threadSend` — of the eight, none still answers it). Decoding the Rust rows back against the TypeScript working copy AT THAT WAVE measured SIXTEEN of the 31 manifest-backed rows matching on `description`, `parameters_json` and `tags` — `search`/`fetch` among them on those fields only, since their `sessionBound` flag follows the SERVER rather than the manifest — and FIFTEEN still lagging by text no wave touched (`toolRequest`, `toolList`, `toolManage`, `toolCreate`, `records`, `tasks`, `profiles`, `chapters`, `locations`, `read`, `write`, `edit`, `files`, `glob`, `grep`); `threadRead` is no longer first among them — it is in sync now. `threadDelete` plus the manifest's two newest names, `knowledge` and `sleep`, have no row here at all — absent by never having been ported, not withheld (`threadDelete`'s absence ended in W8b/T18: it was ported as the 46th row, byte-faithful, `listed: false` — `knowledge`/`sleep` had their rows since 2026-12-20 and left the sentence's scope there). Nothing in that mirror changed a count: 36 rows, 4 withheld, 15 capability refusals, 32 listed. **T13 (below) then re-synced `toolRequest`, `toolList`, `toolManage` and `toolCreate` against the 2026-12-01 tree**, so the lagging set is now eleven rows and `MISSING_CAPABILITY` is fourteen; today's counts are 36 / 4 / **14** / 32. **W9a/T19 (2026-12-21) re-synced `profiles`, `chapters` and `locations` byte-for-byte off the current tree** (the record engine landed; `records` was already at parity from T8/T15), so the lagging set is **nine** rows and `MISSING_CAPABILITY` is **six** (`records`/`profiles`/`chapters`/`locations` left it — all four doors are Live; the executable set is 38 rows / 40 dispatch arms). **W9b/T20 (2026-12-21) re-synced the `tasks` row's schema byte-for-byte off the current tree** (the description was already canonical from T15) and landed the door (`src/tools/tasks.rs` — the record engine's fifth wrapper), so the lagging set is **eight** rows; the known `StoreTaskHost` tasks-runtime mismatch is RESOLVED (the action half — `actionRequest` + the REST `/task` routes — stays legacy by decision), and the executable set stays 38 rows / 40 dispatch arms (`tasks` moved from host pass-through to tool body). **W10/T21 (2026-12-21) retired `knowledge`** (the deployment-scoped article base landed — `src/store/knowledge.rs` + `src/tools/knowledge.rs`, the `AgentRuns` seam): the row (re-synced 2026-12-20, already canonical) is executable now, `MISSING_CAPABILITY` is **five**, the lagging set stays **eight** rows, and the executable set is 39 rows / 41 dispatch arms. **W11/T22 (2026-12-21) retired `canvas`, `userDraw` and `userView`** (the canvas family landed — `src/tools/canvas/**` and the `surface.rs` router registration): the three rows (re-synced 2026-12-20, already canonical) are posture rows now — Unconfigured with the `HARNESS_CANVAS*` env surface when `Options.canvas` is absent, exactly the browser trio's pattern — `MISSING_CAPABILITY` is **two** (`toolRegistry`, `toolCreate`), the lagging set stays **eight** rows, and the executable set is 42 rows / 44 dispatch arms. |
| **The reserved `async` argument: accept it, do not advertise it** | **deviation, management-stripped** | `{"async":true}` launches the call in the background, `false` runs it sync, absence takes the tool's default - and the key is offered on EVERY tool declaration (`src/engine/types/index.ts:100-123`) | `async: true` has no effect here: every call runs inline and awaited, `tool_result` always carries `pending: []`, and there is no turn-mode concept. The key is ALSO never advertised (`parameters_json` stays verbatim), because a switch this build cannot honour would promise an effect it cannot deliver. What T21-A1 fixed is the WIRE acceptance: the two management entries strip the reserved key before `additionalProperties:false` validation (and reject a non-boolean with the reference's type sentence); a tool whose own schema declares `async` keeps that property. Every other entry keeps the old `required`-only gate, so `async` there is ignored as an unknown key. The raw arguments string is not rewritten (parity: the reference does not rewrite it either) | `tools::validate::against_entry`, `tools::missing_required`, `transport::wire_tool` (`src/transport.rs`), `turn::settle`'s `pending: Vec::new()` (`src/turn.rs`) · `tests/tools.rs::the_reserved_async_switch_is_stripped_before_management_validation`, `src/tools/validate.rs` unit tests |
| **Dynamic tool declarations (`toolManage create`/`update`/`reload`)** | The reference compiles a TypeScript module and publishes it through the same kernel as `toolCreate`/`toolRegistry`; this crate embeds no runtime compiler, so the three operations answer a scoped capability sentence and change nothing (`src/tools/manage.rs::tool_manage`). A created tool is a DECLARATION here: `details`/`source` report what the session submitted (and can window it), never a compiled body. Baseline catalogue rows never captured source, so `source` on one says exactly that. |
| **Programmatic engine barrel** | The reference's `createHarnessServer` entry is out of scope for the delivery surface, and the crate's in-process `api` barrel is not claimed as its equivalent. |
| **`body.messages` on `POST {root}/sessions`** | **CLOSED by T27 (2026-12-21)** — the create route admits the SEEDED TRANSCRIPT (`api.ts:3331`'s field set now includes `messages`): the value is validated BEFORE anything exists (the port's reader - `serde_json::from_value::<Vec<HarnessMessage>>` + `attachment_refusal` - refuses a broken seed with a 400 and creates NOTHING, the reader-repair story a PUT has and a seed must not), every absent `messageId` is backfilled (`msg-<n>`), and the detached list is written through the SAME store call the transcript PUT makes into the entry agent's default conversation `agent:<entry>` (`SessionState::ensure_agent_thread` materializes the row with its id verbatim - TS pre-creates it on harness build). An empty array is a valid seed; the 201 receipt's shape is unchanged. Pinned by `tests/regenerate_sample.rs` (`session_create_seeds_the_transcript`, `session_create_seed_refusals_create_nothing`). |

## The delivery contract, as built

* `GET`/`HEAD` anywhere outside the mount, when a mirror root is configured — the file, or the SPA
  fallback, or the plain 404.
* every other path and verb outside the mount — plain `Not found`.
* everything under `/v1/harness` — the dispatcher, unchanged, including
  `This server serves /v1/harness; "<mount>" is not mounted.` and
  `Unknown API route: <METHOD> <path>`.
* There is **no docs page**. `src/docs_page.rs` was a Rust-side invention with zero occurrences of its
  subject in the reference (`grep -rn "publicBaseUrl\|GET /docs" packages/underload/harness/src` is
  empty), and the swagger declares `/v1/harness` paths with no `text/html` response
  (`tests/delivery_surface.rs` asserts that fact rather than asserting a page). A browser that wants
  the API map reads the yaml.
* The mirror is registered through the router's **fallback**, not as a `get(...)` route: a `get`
  registration would make axum answer `POST /index.html` with axum's own 405, where the reference
  answers the plain 404. `router()` (the API-only shape every existing caller uses, the gateway mount
  included) is still `Delivery::default()`, i.e. **no mirror at all**, so the 55-template / 77-operation
  route pins are untouched.

## Bind policy

| Case | Result |
| --- | --- |
| no `--port` | `5181` (`start.ts:160`), host `127.0.0.1` (`start.ts:161`) |
| `--port 0` / `--port auto` | the OS picks; the **bound** port is read back and reported (`start.ts:439-440`) |
| `--port <n>` | bound exactly as asked, **once** |
| a taken port | exits `1` with `cannot bind <addr> - address already in use. Nothing was killed; pass --host/--port or free the port first.` — the loud refusal, killing nothing, is the reference's behaviour (`start.ts:436` binds one port and surfaces the error) |
| `--host <hostname>` | resolved at bind time; the probe line reports the resolved `SocketAddr` |
| `--host <unresolvable>` | exits `1` with `` `<host>` --host is not a valid address or hostname (expected <host>, <host>:<port>, [<ipv6>], or [<ipv6>]:<port>) `` |
| `::1:5199` | an **IPv6 literal**, not an address-with-port: it binds `[::1:5199]:5181`. The old refusal was wrong, and the reference never parses a host at all. |

There is no `--port-retry` and no `--public-base-url`: neither flag has a counterpart anywhere in the
reference (the retry walk invented a bind loop the TS never runs; `public_base_url` invented a URL the
stream contract never carries), so both were removed rather than documented as extensions.

Exit codes: `0` after a clean drain, `1` for **every** failure to serve — a bad port, a relative
mirror root, an unresolvable host, a taken port. The reference launcher sets `process.exitCode = 1`
and never a usage-specific `2` (`dev.ts:82-105`, `src/server/cli/index.ts:377-380`), so `EXIT_USAGE` is gone from
`src/bin/server.rs` alongside it. `--help` and a bad flag are the launcher's own `0`/`1` answers.

## Probe line

`PARITY-LISTEN {"port":…,"host":…,"api":…,"stream":…,"runtime_id":…[,"static_root":…]}` — one line on
stdout, nothing else on stdout, every human line on stderr. `runtime_id` is `events::process_epoch()`,
the exact value of every `X-Harness-Epoch` header the process emits, and `static_root` is present only
when a mirror is configured.

## Verification

Run from `packages/typecrate/harness` (the crate is its own cargo workspace), with `TMPDIR` pointed at
the repo-root `Temp/` and the shared target dir the workspace uses:

```sh
export TMPDIR="$(git rev-parse --show-toplevel)/Temp"
cargo fmt --all -- --check
cargo clippy --all-targets --target-dir ../../../.rust/target -- -Dwarnings
cargo test --workspace --no-fail-fast --target-dir ../../../.rust/target
```

The three commands, and the counts they last produced, are recorded in `Temp/review/` of the wave that
made the last change here — this file does not carry a test count, because a count copied from a run
that already happened is the kind of claim that goes stale silently.

## Ground rules for the next change here

* A new delivery-surface path is an **extension**: name the TS line it is modelled on, or say in this
  file that there is none — and prefer "there is none" as a reason to delete the path.
* Never move the mirror onto the mount namespace: `handler.ts:277` gives it everything *outside* the
  mount, and the mount's 404/405 sentences are contract.
* Keep `router()`'s shape (delivery off) so the gateway mount and the route-table pins stay valid.
* The static root is resolved at **runtime** from `--static-root` / `HARNESS_STATIC_ROOT` and must be
  absolute. No build output is committed to the repository.
* `PARITY-LISTEN` is the only stdout write of a `parity` process; everything human goes to stderr.
* A launcher failure exits `1`. Adding an exit code needs a reference line, not a preference.
* A new `update` kind goes in `contract::HARNESS_WS_UPDATE_KINDS` **first** —
  `src/events.rs::publish_with_ops` debug-asserts against that list, so an invented kind fails in the
  suite instead of reaching a client that never promised it.

## Corrected: durability, atomic toolbox writes, created-tool deny, live inventory (T18, 2026-12-01)

* **`toolSettings` is carried by every save.** The durable document's deny list is rebuilt from the
  live per-root switch table on every `Store::commit`/`Store::save` and every host save, not only by
  the `PATCH {root}/tools/{id}` route. A session create, a turn settle or a `toolRequest` commit can
  no longer erase it, and a genuinely fresh process (not a warm-static `evict_runtime`) seeds the
  same deny list. Durable re-enable is pinned the same way. The route no longer re-inserts its
  earlier read, which closes a stale-write race between two concurrent switches.
* **A replacement keeps the conversation's switch.** Re-registering a created tool reconciles the
  capped set exactly like `acceptTool`; it never re-enables a name the user withheld.
* **A combined PATCH is atomic.** All fallible registration checks run before the switch is applied,
  so a 409 leaves the created revision, the counter, the withheld/capped sets, the declarations, the
  launch gate and the document unchanged. The accepted metadata+gate arm applies both halves.
* **Created revisions obey the deployment deny.** `declarations_for` and the seed/reset grant vet a
  created core or searchable name with `globally_enabled`, matching the model launch gate. The
  created ledger itself stays session-scoped.
* **`declared` is frozen membership.** A core row the conversation withheld, or the deployment
  denied, still reads `declared: true` and states the gate in `enabled: false` / the declaration
  list; a created core revision reads `declared: false` because the frozen `coreTools` never names
  it. The reference's rule is `declared: record.definition.coreTools.has(name)`.
* **The operator `/tools` inventory is the live registry.** Withheld, evicted and deployment-disabled
  names stay listed, an unconfigured conditional row stays listed, and only `Registration::Absent`
  names (the missing capabilities) are omitted. The list is sorted by ASCII name.
* **`toolCancel` registers now (W5b-ii reversal).** The scheduler landed, so the pending-only control
  is a live registration: the session toolbox carries its row (declared false / enabled false /
  catalogue / protected), the identified read answers `session_only`, the switch takes it like any
  catalogue entry, and DELETE refuses with the protected sentence. The MODEL path answers it through
  the turn loop's launch-round intercept (pending → cancel receipt + the cancelled delivery; settled →
  `alreadySettled:true`; foreign id → the reference's exact refusal), and the pending-only window
  (`declarations_for` + `alreadyAvailable`) declares/reports it iff the board is non-empty and the
  name is not withheld — never for the calling `toolRequest` itself. The registry-level door carries
  the baseline entry's throw. The T18-F6 "no invented row" decision REVERSED: the row is real.
* **Restore prunes against the live registry.** Unknown names, no-longer-registered conditional rows,
  core names in the capped list and removed created names lose their persisted membership; a valid
  created revision keeps its switch. The pre-T14 boolean `discovery.enabled` still restores as "no
  capped set", and `disabledTools` remains the older spelling of `discovery.withheld`.
* **The definition resource states the capped set.** `GET …/sessions/{id}/definition` emits
  `discovered_tools` from the live capped set and omits it when empty.
* **Regex is native Rust, not V8.** Lookaround and backreferences are refused by the `regex` crate,
  a Rust-only inline flag such as `(?i)` compiles, and a repeated flag (JavaScript's `Invalid flags`)
  is refused by both `grep` and the `toolRequest` name regex.

## Closed: the agent-identity seam, the invocation ledger, and the two agent doors (T14/W6, 2026-12-20)

* **`agentManage` and `agentResult` are live.** Both rows left `MISSING_CAPABILITY` (17 → 15): the
  session's invocation ledger landed (`src/store/session.rs` — the retention-64 ring, its hooks in
  the turn loop, its durable `core.agentResults` half), and the two doors answer through the
  `AgentRuns` seam over the session they name. A session-less call answers the baseline entry's own
  throw (`agentManage.tool.ts:117-119` / `agentResult.tool.ts:217-219`), verbatim.
* **The ledger is TS's ring, bounded the same way.** 64 TERMINAL rows (running rows retained without
  bound), `completedOrder` stamped at every terminal transition, the durable half excluding running
  runs (TS's snapshot rule), and a tolerant restore that re-seeds the ring and raises both
  high-waters. `reset_session` clears it with the conversation.
* **The view/selector math is verbatim**: the roster in declaration order (rank/model from the
  session's own ladders), 200-unit previews with `truncated`/`contentLength`, the running-only
  `startedAt`/`ageMs` pair, `answerMessageIndex` on completed rows, `hiddenResults` as the ring-wide
  remainder, per-agent `truncated` on cap overflow only; the selector's generation-preference-free
  id resolution with the agent-scoped fallback, the foreign refusal naming the DISTINCT sorted
  owners, newest-TERMINAL default, the four `message`-selector refusals, `resultPageOf`'s arithmetic
  with the STRICT-overshoot clamp note, and all four status envelopes with TS's key order. The
  recorded answer only — never transcript or tool bodies.
* **The identity seam is the W7 contract**: `ports::AgentIdentity { name, rank, model }` resolved at
  turn claim (thread binding, else the entry agent), flowed onto `ToolExecCtx` beside `thread_id`
  and `run_depth` (0 at the top level) by both builders (turn loop + REST manual door); the global
  door and bare-executor tests carry the unresolved default (empty name, `LOWEST_AGENT_RANK`).
* **Deliberate deltas, stated once**: no `stopReason` writer yet (the closed vocabulary is W7+'s);
  the answer address counts the run's returned transcript (system instruction excluded — projected
  per request here, seeded at 0 in TS); `resultPageOf`'s surrogate repairs are absent by construction
  (Rust slices cut characters); the cancelled marking is the RUN's terminalization (no per-call
  ledger row exists yet — W7's toolCancel-of-a-delegation drives the same transition); the ledger
  stamps on the store's epoch clock so the doors' ages agree; and `pending` never appears (no writer
  produces it; TS's record has no such state).

## Closed: the `delegate` door and the nested-run host (T15/W7, 2026-12-21)

* **`delegate` is live.** It left `MISSING_CAPABILITY` (15 → 14): `src/tools/delegate.rs` runs the
  ordered gates of `delegateFor` (`harness.ts:7062-7513`) — the rank rule at the refusal site, the
  `delegate: false` opt-out at its own site, the non-empty input, the `requireClarification` brief
  gate (before any child run), the scope notes, the page clamp — and the child runs through
  `store/turns.rs`'s `SessionDelegationHost` under the `RunSeed` carrier. A session-less call
  answers the session-required sentence; a flat roster declares nothing and refuses with the rank
  rule's no-lower sentence.
* **The run-host contract (W7b reuses it detached)**: `ports::DelegationHost::run_child` takes the
  child's whole identity (target, input, page limit, timeout, maxTurns, scope, caller thread, the
  parent pair, lineage, depth, signal) and returns the outcome or the never-started refusal text.
  The host resolves the child thread (host-origin caller mints an owned Host thread; a threadless
  caller re-enters the target's DEFAULT conversation — `agent:<name>` label), guards cycle + depth
  ceiling + stopped thread BEFORE anything exists, enqueues a seeded queued turn on the store's own
  lane, and awaits the settlement through the waiter table. The claim mints the run token as the
  link's child token, so toolCancel and the timeout cascade into the child's tools.
* **The async flow**: the lone-delegate refinement flips a lone async-resolved call to SYNC (one
  follow-up request, the real result — no placeholder round-trip); two or more keep the fan-out —
  each settle wakes the parked parent on its own, placeholders are request-only, and the real
  envelopes land in the call-order slots. `toolCancel` of a live call commits the released
  envelope (`callCancelled: true`, the forensic pair) in the call's slot; the ledger row settles
  cancelled.
* **Deliberate deltas, stated once**: the declaration enum is definition-relative (session opt-outs
  change refusals, never the offered enum); the scope refusal is inline `Result(ok:false)`, where
  TS throws; no `stop_reason` writer; the default conversation's LABEL is `agent:<name>` while its
  id is the `thread-N` mint; and the branch-write refusal arm is absent (no branch runtime — W8
  states it).
* **Tests**: `tests/delegate.rs` (NEW, 17 pins — every acceptance criterion above, plus the exact
  refusal sentences and the envelope key sets). Updated pins: `tests/tools.rs` (5),
  `tests/discovery.rs` (4), `src/tools/manage.rs` (2), `src/tools/mod.rs` (1) — delegate declared
  and Live; the mechanical context-literal additions across the turn-path test files.

## Closed: the request projection and the TurnControls inclusion writes (T23/W12a, 2026-12-21)

* **The inclusion flags are real.** P0 ported the three context keys (`included`,
  `reasoningIncluded`, `messageId`) and left them unwired; `turn.rs::request_messages` now runs
  the TS projection (`harness.ts:12150-12292`): a stored `included: false` entry is omitted from
  the request (request-only — the persisted transcript keeps it), a `reasoningIncluded: false`
  assistant keeps travelling with its content and loses only its `reasoning` key from the copy
  (`withoutWithheldReasoning`, `core/agent.ts:518-526`), and every emitted copy is flag- and
  id-free (`withIncluded` strips `messageId`; `outcome` deliberately rides — the transport
  field-selects the tool wire shape). With no flag anywhere the wire is byte-identical to the
  pre-flag projection.
* **THE CASCADE RULE (R8): there is none on the write side.** One entry's flag decides that entry
  only — no promotion to a call id, no fan-out to sibling results (`types/index.ts:7899-7905`).
  Pairing survives on the projection side: a switched-off result's slot carries the request-only
  `withheld` placeholder (the note word for word, `harness.ts:12235-12248`), and a withheld
  assistant block's results keep riding as ownerless entries (`harness.ts:12115-12123`).
* **`messageId` is minted at canonical creation** (`core/message-id.ts`): the prompt, every steer,
  the assistant commit and the tool-result insert all mint `msg-<n>` against the pre-append
  transcript; the store's `build_input` backfills a legacy id-less transcript at the claim
  (`createMessageIdAllocator`'s walk) and the run's returned transcript makes it durable. The
  only-`false`-is-stored rule is untouched end to end (re-enabling deletes the key).
* **The plugin writes live.** `StoreTurnControls::set_included` / `set_reasoning_included` / `edit`
  replaced their named refusals: TS's `resolveMessage` refusals verbatim, one entry written through
  the PATCH route's own copy core (now `pub(crate)`), committed through the run-side door (no
  live-work guard — the caller IS the run), canonical-write flag moved so the pump hands the
  executor the flagged transcript. A plugin `set_included` now changes the next provider request.
* **Deliberate deltas, stated once**: `plugin/context.rs`'s unit-cascade doc comments are stale
  (the implementation is R8 per-entry, outside this wave's ownership); a threadless/branch round's
  write answers `Unknown thread "<id>".` instead of TS's ephemeral-copy-and-persist-nothing; the
  bare-executor posture does not backfill its seed (the backfill is the store's); a plugin
  `replaceHistory` of an id-less document is not backfilled (TS backfills at snapshot read).
* **Tests**: `tests/request_projection.rs` (NEW, 9 pins) + `tests/context_inclusion_writes.rs`
  (NEW, 6 pins) + `src/turn.rs` unit tests (2). Updated pins: `tests/turn.rs` (2 — the outcome
  transcript carries the minted ids). The W5b-i placeholder pins stay green.

## Closed: the context-compaction machine (T24/W12b, 2026-12-21)

* **The trigger ladder is whole.** `plugin::context_compaction::run_turn_before` ports
  `turnBefore` (`context-compaction.plugin.ts:2398-2660`) over the real store: Rule 0 (`enabled`,
  read first), Rule 1 (non-positive/non-finite limit = off, `limit_is_off`), Rule 4 (internal-agent
  skip), Rule 5 (branch-round skip), per-model resolution (`modelLimits[model].limit ?? contextLimit`
  capped by the declared `window`), the headroom buffer (`HEADROOM_RATIO_DEFAULT`), the LIVE estimate
  (summarize) / entry-time figure (exclude), the cooldown + regrowth margin (`REGROWTH_RATIO`), the
  minTokens floor, the dead-run guard with its one-report-per-size latch, and the armed-overflow
  precedence. The pure math lives in `core_pruning` (trigger resolution, retention, shrink, overflow
  detection, anchored estimate) with its own unit pins.
* **The overflow ladder walks and gives up.** `run.failed` arms BEFORE the phase guard
  (`:3091-3155`): an overflow-coded refusal advances the rung (`(get ?? -1) + 1`), clears the Rule-3
  watermark, and at the ladder's length exhausts into the give-up set with the "stops reacting"
  report. An armed round outranks Rule 2 and sends its request cut to `SHRINK_LADDER[rung]` of the
  projection; the no-progress gate stops a sequence whose rung cannot come back strictly smaller
  than the figure the provider last refused (`:2711-2760`), and `turn.after`'s tool-free answer
  resets the ladder (`:2818-2830`). Detection reads the bare `HTTP {status}: {detail}` sentence
  (`core_pruning::is_context_overflow_error`: 413 always, 400 + the wording list) because this
  crate's transport wraps no `context-overflow:` frame.
* **The writers are real.** Exclude: the ported prune plan executed through `set_included`, ONE
  write per candidate MEMBER (`:1044-1160`). Summarize: the instruction committed via
  `replace_history`, the request via `set_transcript` (request-only, wins over re-projection), the
  lane raised after the commit that could fail, kept/reverted on the run/idle hooks. The range
  finalize withholds everything before the instruction at the next boundary
  (`plan_compaction_retention`), and the continuation nudge is SENT through `thread_send` (the seam
  is wired via `submit_queued`) - never returned.
* **The estimator anchors and the budgets scale.** `core_pruning::anchor_from_usage` +
  `estimate_context_tokens_anchored` port `context-estimate.ts`'s anchored leg (the no-anchor leg
  is byte-for-byte the plain chars/4 heuristic); `StoreTurnControls::with_anchor` carries a run's
  provider figure into the live estimate. `tools::result` gains the additive
  `tool_result_budgets_for_context_tokens` / `create_tool_result_turn_budget_for_context` ports
  (TS also only exports them - no live wiring). The catalogue ships `headroomRatio` as
  context-compaction's seventh row (no `description`, between `modelLimits` and `enabled`).
* **Deliberate deltas, stated once**: the trigger fires at the RUN boundary, not every model round
  (the executor owns its model loop inside `src/turn.rs`; the pump observes one boundary per claimed
  turn); the idle finalize is LAZY (the `PluginRuntime` seam has no message-write door - the
  `finishing` phase survives `thread.idle`, the nudge is sent, the next boundary writes the range);
  the anchored estimator's anchor is per-run and production dispatch passes none (TS resets it per
  run); the overflow arm reads the error TEXT (above); the pump strips the projection's prompt
  entry from a plugin request override so the executor's append places it exactly once
  (`store/turns.rs::dispatch_turn_before`).
* **Tests**: `tests/context_compaction_machine.rs` (NEW, 10 pins — every ladder leg, the overflow
  arm/rung/gate/give-up over the real store, the exclude writer + wire omission, the completion
  flow through the real pump, the anchored estimator, the settings reads) + `src/core_pruning.rs`
  unit tests (13) + `src/plugin/context_compaction.rs` unit tests (6) + `src/tools/result.rs` unit
  tests (4). Updated pins: `src/plugins.rs` (4 — the values map, key order, the row literal and
  the validation sentence), `tests/plugins.rs` (row/values/sentences/display projection),
  `tests/store.rs` (the "Allowed settings" sentence), `tests/context_compaction.rs` (the estimate
  harness, the regrowth growth, the nudge continuation).

## Closed: the three held-back routes, the seed, and the two divergences (T27/W13b, 2026-12-21)

* **The route table is complete.** `POST .../threads/{thread_id}/regenerate` (W1),
  `POST .../sample` and `POST .../sample/stream` (R4) mounted; `api::ROUTES` is 55 templates /
  77 operations and `tests/routes.rs`'s held-back set is EMPTY (the pin inverts to all-mounted).
* **The preview-run seam exists.** `store/turns.rs::preview_turn_input` builds the
  history-free sibling brain TS's `createThreadAgent(brain)` + `turn({ transcript, tools: [],
  signal })` describes: `append_prompt: false` (the transcript IS the request context -
  `core/agent.ts:67-70` "turn() does NOT append a user message"; `TurnInput` carries the flag and
  `turn.rs` gates the append on it), empty declarations with no ledger handle (no tool is offered),
  no session handles (the bare-executor posture), a threadless scheduler identity, and the agent's
  own instruction ladder. Regenerate streams `RegenerateStreamFrame`s and commits the swap through
  `replace_thread_transcript_entry` (the guarded single-entry write, reusing the whole-document
  machinery and rolling the array back on a failed durable commit); sample answers one document or
  `SampleStreamFrame`s and writes NOTHING. The SSE writer is `api/mod.rs`'s `SseStream`/`SseBody`
  (the leading `: connected` frame, `data:` per item, the writer's contract headers, and the
  consumer-gone Drop that cancels the run's token - `service.ts`'s cancel → abort rule).
* **`body.messages` seeds the create route** - see the row above (CLOSED).
* **Repeated query keys keep the FIRST** (`api/mod.rs::parse_query`): `URLSearchParams.get` answers
  the first occurrence; the port kept the LAST until this wave. Pinned by
  `tests/regenerate_sample.rs::a_repeated_query_key_keeps_the_first_value`.
* **The `PATCH /config` null reset has its shipped channel.** The route path already carried it
  (`CredentialState`'s boot trio); the PURE `apply_settings_patch` now takes the reset target as an
  explicit `shipped: &HarnessRuntimeSettings` argument - a null lands on the SHIPPED value, not on
  the live value and not on the built-in constants (they differ whenever the boot environment moved
  them). Pinned by `tests/foundation.rs::config_scopes_the_credential_to_its_provider`.
* **Deliberate deltas, stated once**: the preview shaper (`store.previewTranscriptFor`) is the
  IDENTITY here - no preset report member exists in this crate, so regenerate/sample pass the
  transcript through unshaped and `{ stop }` has no producer; the transcript guard is TWO counters
  (the hub `transcript` counter + the record's `transcriptRevision`, this port's carrier of the
  in-memory generation), not TS's three - the canonical digest catches writes that bypass the store
  and every writer here rides the store seam; the provider-family error codes (`provider-timeout` /
  `-connection` / `-rejected` / `-aborted` / `-transit`) have no carrier (`HarnessErrorInfo` is
  message-only), so the sample JSON arm's 502 branch and the stream arms' `provider-failed` code
  stay unreachable and an unclassified failure answers 500 / a codeless frame - the context-length
  refusal keeps its own class via `core_pruning::is_context_overflow_error`; the seed's refusals
  quote the PORT's reader wording (the serde decode of the message union), the same bounded
  divergence every hand-validated route here carries; and regenerate's worker-lane 409 has no
  carrier because this build refuses a `worker` deployment at boot.
* **Tests**: `tests/regenerate_sample.rs` (NEW, 13 pins - the frame conversations, the in-place
  swap, the prefix-only request, the model overrides, every refusal sentence, the no-write
  invariant, the seed's valid/empty/refused shapes, the query-key rule). Updated pins:
  `tests/routes.rs` (55/77, the held-back set EMPTY), `src/manifest.rs` + `src/bin/server.rs` +
  `tests/delivery_surface.rs` (the counts), `tests/http_sessions.rs` (the create route's field
  set), `tests/foundation.rs` (the shipped channel).
