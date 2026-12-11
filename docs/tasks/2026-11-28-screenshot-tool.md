# 2026-11-28 — `screenshot`: visual input for agents (typecrate-harness)

**Status:** Ready for implementation, after the P0 delivery fix in §2.
**Scope:** `packages/typecrate/harness` only. The TypeScript tool is specified separately in
`packages/underload/harness/docs/tasks/2026-11-28-screenshot-tool.md`.
**Method:** read against the current Rust port (`ToolExecOutcome`, `completed_outcome`, `turn.rs`,
`transport.rs`, `attachments.rs`, `contract.rs`, `tools/web.rs`). The P0 gaps are source-verified;
no implementation was run.

## 1. Goal

Add the same `screenshot` capability to the Rust harness: render a URL, raw HTML, or a local
`.html` file with a real Chromium, and return the pixels as a model-facing image attachment. The
image is the entire result. No summary, no title/status, no dimensions, no saved path.

The tool is **native Rust** (no Node sidecar): `chromiumoxide` speaks CDP to a Chromium/Chrome
binary, and the Rust transport already knows how to turn a tool attachment into the same synthetic
user-role `image_url` payload the TypeScript harness produces.

## 2. P0 — tool media must reach the model first

A `screenshot` tool is useless until this is fixed. Today the Rust harness discards tool-media
bytes at three points:

1. **`completed_outcome` keeps only descriptors.** `src/tools/result.rs:1093-1126` unwraps
   `__toolMedia` into `Vec<HarnessAttachment>` (with `data`), then calls `media_value(&media)`,
   which keeps `{ id, kind, name, mime, size }` and drops the base64.
2. **`turn.rs` writes an empty attachment list.** `src/turn.rs:717-725` pushes
   `HarnessMessage::Tool { attachments: Vec::new(), ... }`. The bytes that survived step 1 never
   reach the transcript.
3. **The transport validates tool media with the upload profile.** `src/transport.rs:773` calls
   `validate_attachments`, and `group_tool_media` groups by the PROVIDER's 4-file / 8 MiB
   per-message constants (`src/transport.rs` `PROVIDER_MEDIA_ATTACHMENTS_PER_MESSAGE` /
   `PROVIDER_MEDIA_BYTES_PER_MESSAGE`). The upload profile's admission caps were removed on
   2026-12-11, so a >4 MiB download is no longer rejected at the wire; the provider grouping still
   splits it into numbered parts.
   `src/attachments.rs:11-13` says the download profile belongs to the tool stage; the transport
   must actually use it.

The result today: a Rust tool's `__toolMedia` is visible only as an event descriptor, and the model
sees no image. This also means `download` does not deliver its bytes.

### Required changes

| File | Change |
|---|---|
| `src/ports.rs` | Add `pub attachments: Vec<HarnessAttachment>` to `ToolExecOutcome`. Keep `media: Option<Value>` as the descriptor projection for events/HTTP. |
| `src/tools/result.rs` | `completed_outcome` sets `attachments` to the extracted `Vec<HarnessAttachment>` and `media` to `media_value(&media)`. `failed_outcome`/`rejected_outcome` set an empty list. |
| `src/turn.rs` | Put `outcome.attachments` on `HarnessMessage::Tool.attachments` instead of `Vec::new()`. The event keeps `outcome.media` descriptors. |
| `src/contract.rs` | Add `MAX_DOWNLOAD_ATTACHMENT_BYTES = 20 * 1024 * 1024`, `MAX_DOWNLOAD_TOTAL_ATTACHMENT_BYTES = 80 * 1024 * 1024`, and a `HarnessAttachmentLimits`-style value. |
| `src/attachments.rs` | Add `validate_attachments_with(attachments, limits)`; keep `validate_attachments` as the upload-profile wrapper used by submit. |
| `src/transport.rs` | Give `AttachmentPolicy` a `limits` field. User messages use upload limits; tool media uses download limits. `group_tool_media` uses the media policy's count/total. |
| `src/store/turns.rs` | Submit validation stays on the upload profile; no change beyond the helper signature. |
| restore path | Any tool-message restore validates with the download profile; user messages with upload. Match TS `core/snapshot.ts`. |

Add a regression test: a 5 MiB `download` (or a fake `__toolMedia` outcome) commits a tool message
with a non-empty `attachments` vector and `wire_messages` emits an `image_url` part. This test
fails on the current tree.

## 3. Tool contract

**Wire name:** `screenshot`. **Visibility:** `Searchable` (reachable through `toolRequest`/the
session seed, not always declared). **Group:** `Browser` (new display group). **Session-bound:**
false. **Catalogue:** always listed; `availability: 'unconfigured'` with a hint when no browser is
configured.

**Client visibility is server-driven.** `@loadscript/harness` reads
`GET /v1/harness/sessions/{id}/tools` for a bound conversation and `GET /v1/harness/tools` for the
global catalogue; it has no static tool registry. Once this crate's `screenshot` row is listed and
the session toolbox registers it, the pane shows it without a client change. A `Searchable` row is
not in the model's declaration list until `toolRequest`/the session seed enables it.

The schema is identical to the TypeScript spec:

```jsonc
{
  "type": "object",
  "properties": {
    "url":  { "type": "string" },
    "html": { "type": "string" },
    "file": { "type": "string" },
    "baseUrl": { "type": "string" },
    "viewport": {
      "type": "object",
      "properties": {
        "width":  { "type": "integer", "minimum": 320, "maximum": 4096 },
        "height": { "type": "integer", "minimum": 240, "maximum": 4096 },
        "deviceScaleFactor": { "type": "number", "minimum": 1, "maximum": 3 }
      },
      "additionalProperties": false
    },
    "fullPage": { "type": "boolean" },
    "waitUntil": { "type": "string", "enum": ["load", "domcontentloaded", "networkidle"] },
    "waitForSelector": { "type": "string" },
    "delayMs": { "type": "integer", "minimum": 0, "maximum": 10000 },
    "timeoutMs": { "type": "integer", "minimum": 1000, "maximum": 120000 },
    "colorScheme": { "type": "string", "enum": ["light", "dark"] },
    "maxBytes": { "type": "integer", "minimum": 0 }
  },
  "additionalProperties": false,
  "oneOf": [
    { "required": ["url"] },
    { "required": ["html"] },
    { "required": ["file"] }
  ]
}
```

The Rust dispatcher only checks top-level `required` (`tools::missing_required`), so the tool body
must enforce exactly one of `url`/`html`/`file` and validate the numeric/string bounds. The
`oneOf` in the advertised schema is for the model; the body is the authority.

Draft description (mirror the TypeScript row):

> Render a web page or HTML document and return a screenshot image. Pass exactly one of `url`,
> `html`, or `file`; the result is the image, not a text summary. Private and loopback URLs are
> blocked unless the host allows them.

Tags: `browser`, `screenshot`, `snapshot`, `render`, `visual`, `page`, `html`, `url`, `image`,
`eyes`.

Defaults: 1280×720 at DPR 1; `fullPage: false`; `waitUntil: "load"`; `delayMs: 300`;
`timeoutMs: 30000`; `colorScheme: "light"`; `maxBytes: 0` (no tool target beyond the attachment
profile). `baseUrl` only with `html`; `file` must end in `.html`/`.htm`/`.xhtml`, resolve against
the tool context `cwd`, and contain no NUL.

## 4. Result

```rust
json!({
    "__toolMedia": [attachment],
    "content": ""
})
```

`attachment` is a `HarnessAttachment`:

```rust
HarnessAttachment {
    id: "shot-1".to_owned(),
    kind: AttachmentKind::Image,
    marker: "[Image 1]".to_owned(),
    name: "screenshot.png".to_owned(),
    mime: "image/png".to_owned(),
    size: u64::try_from(bytes.len()).unwrap_or(u64::MAX),
    data: BASE64.encode(&bytes),
}
```

The committed tool message content is empty; the transport's `prepare_tool_media` gives it a
`[Image N]` label and a `data:` image part. Do not return a summary object. If a provider rejects an
empty tool content, the fallback is a single space — never a summary; pin the empty transcript form
in the test. Errors are `String` messages in `ToolFailure::Failed`, which `failed_outcome` turns into
the model-visible sentence.

Attachment limits after P0: 20 MiB per image, 4 per synthetic user message, 80 MiB total. The Rust
transport can group more than four attachments into multiple user messages, so this tool may return
more than four tiles; see §7 for the tile policy. `max_tiles` defaults to `0` (no explicit tile cap);
a host may set a positive bound for pathological pages. The call timeout is the practical bound.

## 5. Rendering

**Engine:** `chromiumoxide` (async CDP, Tokio). It does not bundle a browser. The deployment must
provide a Chromium/Chrome binary (`HARNESS_BROWSER_EXECUTABLE`) or a CDP endpoint
(`HARNESS_BROWSER_ENDPOINT`). Auto-detect `chromium`, `chromium-browser`, `google-chrome`, and
`chrome` when no path is configured. `chrome-headless-shell` is acceptable for screenshots.

**Structure:**

```
src/tools/screenshot.rs
  ScreenshotEngine trait          // test seam
  ChromiumEngine                  // chromiumoxide implementation
  BrowserOptions                  // from env, resolved once per registry
  capture(...)                    // argument validation + orchestration
  fit(...)                        // encode/compress/tile
```

`ScreenshotEngine` lets the tool tests run without Chromium. `ChromiumEngine` owns the browser pool.
`capture` is async and takes `&Value` arguments, `cwd`, `CancellationToken`, and the options.

**Browser pool.** One browser per `ToolRegistry`, behind a `tokio::sync::Mutex<Option<Browser>>` (or
an `Arc<Browser>` if the crate handle is shareable) plus a `Semaphore` for capture concurrency
(default 1; configurable). Launch on first use; on `BrowserConfig`, set headless, the executable,
`--hide-scrollbars`, `--mute-audio`, `--disable-background-networking`, and `--no-sandbox` only when
the deployment opts in (containers). A `--disable-dev-shm-usage` arg is recommended in containers.
Close the browser after `idle_timeout_ms` (default 60 s) with no captures; also expose
`BrowserPool::close()` for the server shutdown path. A leaked Chromium process is a bug.

**Per capture:**

1. Validate the source and bounds.
2. Create a page (`Target.createBrowserContext` for isolation when available; otherwise a fresh page
   plus `Network.clearBrowserCookies`).
3. Enable `Page`, `Runtime`, `Network`, and `Fetch`; install the request gate (§6).
4. Set the viewport with `Emulation.setDeviceMetricsOverride` (`width`, `height`,
   `device_scale_factor`, `mobile: false`).
5. `url`: `Page.navigate`; wait for the requested load state.
6. `html`: `Page.setDocumentContent` on the main frame (from `Page.getFrameTree`); inject
   `<base href="...">` when `baseUrl` is present. If the crate has no high-level method, use the raw
   CDP command. For small HTML, `data:text/html;base64,...` is an acceptable fallback.
7. `file`: `Page.navigate` to a `file://` URL (`Url::from_file_path`); the browser streams the file,
   so there is no Rust-side read cap.
8. Wait for `waitForSelector` (a `Runtime.evaluate` promise with `awaitPromise: true`), for
   `document.fonts.ready`, for image `decode()`, and for `delayMs`.
9. Disable animations/caret with injected CSS (`animation: none`, `transition: none`,
   `caret-color: transparent`) before capturing. Dismiss `Page.javascriptDialogOpening` with
   `accept: false`; deny downloads via `Browser.setDownloadBehavior`; close popups/new targets so
   they cannot stall the call.
10. Capture with `Page.captureScreenshot` (`format: Png` or `Jpeg`, `quality`, `fromSurface: true`).
11. Close the page/context in all paths; release the semaphore.

**Full page.** Measure `Page.getLayoutMetrics().cssContentSize`. If `full_page` and the height is
at most 16,384 CSS px, capture once with `captureBeyondViewport: true` and a clip covering the
content. If taller, tile at 16,384 px with `clip` and `captureBeyondViewport` (no scrolling, so
sticky elements are not re-rendered). `max_tiles` (default 0 = no explicit cap; a positive value
bounds pathological pages) and the call timeout are the practical bounds. Each tile becomes a
separate attachment.

**Timeouts and cancellation.** Wrap the whole capture in `tokio::time::timeout(timeout_ms)`;
`tokio::select!` on `signal.cancelled()` closes the page/context so pending CDP calls reject. A
cancelled/failed capture returns a readable `ToolFailure::Failed`, never a partial image.

## 6. Security

The browser is a larger SSRF surface than `download`: it loads subresources, follows redirects, and
runs page JavaScript. Gate every request, not just the top-level URL.

- Reuse `src/tools/ssrf.rs`: `is_private_host` (address form) and `resolve_public_host` (resolved
  address, fail-open on resolver failure).
- Enable the CDP `Fetch` domain on the page; on `Fetch.requestPaused`, inspect the URL:
  - allow `about:`, `data:`, `blob:`;
  - `http`/`https`: reject private hosts unless `allow_private_hosts` or `allowed_hosts` matches;
    otherwise `Fetch.continueRequest`; on refusal `Fetch.failRequest`;
  - `file:`: allow only in `file` mode and only paths inside `dirname(file)`;
  - every other scheme: fail.
- If `chromiumoxide`'s Fetch support is incomplete, run Chromium behind a local HTTP proxy that
  enforces the same `ssrf` predicates via `--proxy-server`. `Network.setBlockedURLs` alone is not
  sufficient for DNS/private-address cases.
- Block service workers where CDP allows it; do not set `--allow-file-access-from-files`.
- Config: `allow_private_hosts` default false; `allowed_hosts` exact host or `*.suffix`. A private
  host must match the allowlist.
- URL: absolute http(s), no userinfo, at most 2,048 characters. File path: cwd-relative/absolute, no
  NUL, `.html`/`.htm`/`.xhtml`.
- Fresh page/context; no cookies, storage, headers, or harness environment variables in the page.
- Document the DNS-rebinding residual in the tool description and `knowledge.md`, as TS does.

## 7. Size policy

The image is an attachment. The 32 KiB tool-result text budget is irrelevant when `content` is
empty. The hard ceiling is the download attachment profile (20 MiB per image, 80 MiB total, 4 per
group). `max_bytes` is a target, not a truncation:

```
target = min(per_call_max_bytes > 0 ? per_call_max_bytes
           : options.max_bytes > 0 ? options.max_bytes
           : MAX_DOWNLOAD_ATTACHMENT_BYTES,
           MAX_DOWNLOAD_ATTACHMENT_BYTES)
```

Use the image crates natively:

- `image` for PNG/JPEG decode/encode and `ImageFormat` handling.
- `oxipng` for lossless PNG optimization.
- `imagequant` for palette PNG quantization when the image has few colors (UI/text).
- `webp` for lossy/lossless WebP if the crate is available.
- `fast_image_resize` for high-quality downscaling.

Fitter order, chosen by a sampled unique-color count (low = text/UI, high = photo):

1. PNG at the requested viewport/DPR. If it fits, use it.
2. Re-encode with `oxipng`; if it fits, use the optimized PNG.
3. Low-color: try palette PNG (`imagequant`); if it fits, use it.
4. Low-color, still over: downscale in `0.85` steps with `fast_image_resize`, re-encode PNG, and
   repeat until it fits or the 640 px width floor is reached.
5. High-color: try lossless WebP; then lossy WebP/JPEG at q90, q80, q70, q60.
6. High-color, still over: downscale in `0.85` steps and repeat the lossy ladder; stop at the 640 px
   width floor.
7. If still over, tile the page into vertical slices (bounded only by `max_tiles` when set) and fit
   each slice independently.
8. If a tile still cannot fit, fail with a sentence naming the target; never silently drop an image.

No summary or "compressed" note is returned; the descriptor's `size` is for the event/UI only.

## 8. Integration checklist

| File | Change |
|---|---|
| `src/tools/screenshot.rs` | New: engine trait, `ChromiumEngine`, `BrowserOptions`, capture/validate/fit/tile. |
| `src/tools/catalogue.rs` | Add the `screenshot` `Entry`; `ENTRIES` 36 → 37; add `Group::Browser` and its display string; keep it listed. |
| `src/tools/mod.rs` | Add `Options.browser: Option<BrowserOptions>`; add the `screenshot` dispatch arm; add the unconfigured hint to `availability_of`. |
| `src/ports.rs` | Add `ToolExecOutcome.attachments`. |
| `src/tools/result.rs` | Populate `attachments` in `completed_outcome`; empty in failure/rejection. |
| `src/turn.rs` | Store `outcome.attachments` on `HarnessMessage::Tool`. |
| `src/contract.rs` | Download attachment constants/limits. |
| `src/attachments.rs` | `validate_attachments_with`; keep submit on upload. |
| `src/transport.rs` | Upload limits for user messages, download limits for tool media; group tool media by the media limits. |
| `src/runtime.rs` | Resolve `BrowserOptions` from env and pass it to `ToolRegistry`; close the pool on shutdown. |
| `Cargo.toml` | `chromiumoxide`, `image` (png/jpeg/webp features as needed), `oxipng`, `fast_image_resize`, optional `imagequant`, optional `webp`, `url` (for `file://`). |
| `tests/tools.rs` | Catalogue count 36 → 37, `/tools` 32 → 33, row/group/hint assertions. |
| `tests/transport.rs` | Empty content + image attachment still wires; tool media uses the download profile. |
| `tests/web_surface.rs` | 5 MiB download regression: bytes reach the transcript and the wire. |
| `docs/parity.md` | New row: `screenshot` + tool-media delivery; state the Rust tile difference. |
| `knowledge.md` | New section: P0 delivery fix, browser pool, SSRF gate, size fitter, deployment requirements. |

`BrowserOptions` (env in `BrowserOptions::from_environment`, resolved once at registry build):

```text
HARNESS_BROWSER=1                       enable the tool
HARNESS_BROWSER_EXECUTABLE               Chromium/Chrome path
HARNESS_BROWSER_ENDPOINT                 CDP ws:// endpoint (shared browser)
HARNESS_BROWSER_HEADLESS                 default true
HARNESS_BROWSER_NO_SANDBOX               default false (containers may opt in)
HARNESS_BROWSER_ALLOW_PRIVATE            default false
HARNESS_BROWSER_ALLOWED_HOSTS            comma-separated exact hosts / *.suffix
HARNESS_BROWSER_MAX_BYTES                default 0 (attachment profile)
HARNESS_BROWSER_MAX_TILES                default 0 = no explicit tile cap
HARNESS_BROWSER_TIMEOUT_MS               default 30000
HARNESS_BROWSER_MAX_CONCURRENCY          default 1
```

No browser configured means the row is listed with an `unconfigured` hint (install Chromium or set
an endpoint) and `dispatch` returns the same sentence as a failed call.

## 9. Tests

- **`tests/screenshot.rs`** — fake `ScreenshotEngine`: source exclusivity, defaults, viewport/DPR
  bounds, file extension, `baseUrl` injection, tile cap, empty content + `__toolMedia`, fitter
  target, JPEG/PNG selection, `max_tiles`.
- **`tests/transport.rs`** — a `HarnessMessage::Tool` with `content: ""` and one image attachment
  wires to `assistant`/`tool`/`user`, and the user content contains the `image_url` part. Reuse
  the existing `tool_media_flushes_after_the_block_with_its_provenance` test.
- **`tests/turn.rs`** or a new end-to-end test — a fake `ToolRuntime` returns
  `ToolExecOutcome { attachments: [image], content: "" }`; the transcript's `HarnessMessage::Tool`
  has the attachment and the next stub-provider request contains the image part. This is the test
  that proves the model sees the screenshot.
- **`tests/web_surface.rs`** — a 5 MiB `download` is accepted by the transport and lands on the
  transcript; the current tree fails this.
- **SSRF** — extend the `ssrf` corpus / a Fetch-gate test: private top-level, private subresource,
  redirect to loopback, `file:` in URL vs file mode, `allowed_hosts`.
- **Real Chromium** — `#[ignore = "requires Chromium"]` test for URL, raw HTML, and a local `.html`
  with a sibling CSS file. Run with `cargo test -- --ignored` in a browser-equipped CI image. Assert
  PNG/JPEG magic bytes, non-zero size, and a valid `HarnessAttachment`. Do not compare pixels across
  OS/font stacks.
- **Gates** — `cargo fmt -- --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`.

## 10. Acceptance criteria

1. `GET /tools` lists `screenshot`; `GET /tools/screenshot` carries the schema and a `Browser` group.
2. With no browser configured, the row is `unconfigured` and the execution hint matches the call
   failure.
3. With `HARNESS_BROWSER=1` and Chromium, a session call with `{ "url": ... }` answers `ok: true`,
   `content: ""`, and `media[0].kind == "image"`.
4. The committed `HarnessMessage::Tool` carries the image bytes; the next provider request contains
   the synthetic user message with `[Image 1]` and an `image_url` data URL.
5. `html` and `file` modes produce the same attachment shape.
6. Private/loopback URLs and private subresources are blocked by default; `allowed_hosts` permits
   an explicit host.
7. An image over `max_bytes` is re-encoded/downscaled/tiled to the target; no summary is returned.
8. A 5 MiB `download` now reaches the model (P0 regression).
9. The browser process closes on idle/shutdown; no Chromium survives the test process.
10. `cargo fmt -- --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` pass;
    the ignored Chromium smoke test passes in the browser CI image.

## 11. Differences from the TypeScript implementation

These are intentional and must be stated in `docs/parity.md`:

- **Automation layer:** Playwright (TS) vs `chromiumoxide`/CDP (Rust). Pin the same Chromium binary
  if cross-runtime pixel parity matters.
- **Delivery:** TS `toolMedia` already works; Rust needs the P0 fix. This is a port defect, not a
  design difference.
- **Attachment count:** TS `toolMedia` caps a call at 4 attachments. Rust's transport groups tool
  media into messages of 4, so Rust can return more than 4 tiles. Default `max_tiles` 0 (no explicit
  cap); set 4 for strict parity.
- **PNG optimization:** TS v1 uses Playwright's PNG/JPEG and `scale` only; Rust additionally uses
  `oxipng`/`imagequant`, so the same page may produce a smaller PNG on Rust. Content is the same;
  bytes are not.
- **Config surface:** TS uses `HarnessConfiguration.browser` / server toolbox `browser`; Rust uses
  `HARNESS_BROWSER_*` environment variables because the Rust harness is env-driven.
- **Worker mode:** TS has lane workers (`LOCAL_RUNTIME_METHODS`); Rust is inline-only today.

## 12. Decisions recorded

- **Native Rust, not a Node sidecar.** `chromiumoxide` + a Chromium binary; no Playwright/Node at
  runtime.
- **No summary.** The model's vision encoder gets pixels; the tool message content is empty.
- **No new hard size cap.** The download attachment profile is the ceiling; `max_bytes` is an
  optional target and the fitter spends dimensions/compression to meet it.
- **Private hosts blocked by default.** `allowed_hosts` is the explicit local-dev escape hatch.
- **No auth/cookies in v1.** A future storage-state option is a separate security review.
- **Direct HTTP callers get descriptors only.** The image is a transcript/model channel; a byte
  route is a separate contract change.
