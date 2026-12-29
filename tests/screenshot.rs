//! W3 pins: the `screenshot` door against stub engines and scripted sessions, the pure §7
//! ladder ([`typecrate_harness::tools::fit`]), the band-capture wrapper, and the media tail.
//!
//! WHAT THIS FILE PINS
//! -------------------
//!   * the registration flip's CALLABLE half: the unconfigured dispatch refusal, the host-none
//!     refusal, and both capture arms (one-shot url/html/file incl. the bare-string ergonomic,
//!     and the live `browserId` arm's refusals + capture);
//!   * the TS-verbatim refusal sentences (exclusivity, bounds, enums, the `browserId` pair,
//!     the file policy);
//!   * the ladder: rung order, the target formula, tiling math (bands, cap 4, escalation), the
//!     header verification ±1 px, the failure sentences, and label parameterization;
//!   * the media tail: `shot-N` / `[Image N]` / `screenshot.png` / `screenshot-2.png`, empty
//!     content, decoded bytes, and the dispatch cap the ladder feeds.
//!
//! Network-free by construction: the gate's allowlist names the test hosts (so no DNS lookup
//! happens), and every engine is a stub.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures_util::future::{BoxFuture, FutureExt as _, ready};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::contract::{AttachmentKind, HarnessAttachment};
use typecrate_harness::ports::{BrowserHost, ToolCallOrigin, ToolExecCtx, ToolPolicy, ToolRuntime};
use typecrate_harness::tools::browser::stub::StubSession;
use typecrate_harness::tools::browser::{
    BrowserSession, CaptureScale, CaptureSpec, CaptureSpecKind, CapturedImage, Clip, ColorScheme,
    DocumentSize, ElementCaptureSpec, EngineError, OpenRequest, PageSource, SettleRequest,
    ViewportSpec, WaitUntil,
};
use typecrate_harness::tools::fit::CaptureSink as _;
use typecrate_harness::tools::{Options, ToolRegistry, fit, result};

/// The profile the ladder clamps against (the same constant the door reads).
const PROFILE: u64 = result::MAX_DOWNLOAD_ATTACHMENT_BYTES;

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// The deployment posture the tests run under: browser ON, the test hosts allowlisted (the
/// gate then never resolves a name — no DNS, no network), and the byte/tile knobs at their
/// defaults.
fn browser_options(max_bytes: u64) -> BrowserOptions {
    BrowserOptions {
        executable: None,
        endpoint: None,
        headless: true,
        no_sandbox: false,
        allow_private_hosts: false,
        allowed_hosts: vec!["example.com".to_owned(), "assets.example.com".to_owned()],
        max_bytes,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    }
}

fn registry(browser: Option<BrowserOptions>) -> Arc<ToolRegistry> {
    ToolRegistry::with_options(Options {
        web_keys: Default::default(),
        fetch_enabled: true,
        browser,
        ..Options::default()
    })
}

/// The seeding seam: the host hands out a NEW [`BrowserSession`] box per open while the test
/// asserts through ONE shared state (Arc<T> does not coerce to Box<dyn Trait>, so the box is
/// minted by a type that knows itself).
trait SessionSeed: BrowserSession {
    /// A fresh box sharing this session's recorded state.
    fn seed(&self) -> Box<dyn BrowserSession>;
}

/// The test seam: records every open (plus the canned `StubSession` answers) and scripts the
/// `browserId` arm's id→page map.
struct StubHost {
    opens: AtomicUsize,
    last_request: Mutex<Option<OpenRequest>>,
    /// The scripted session every `open` seeds (a canned [`StubSession`] when unset).
    session: Mutex<Option<Arc<dyn SessionSeed>>>,
    instances: Mutex<HashMap<String, Arc<dyn SessionSeed>>>,
}

impl StubHost {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            opens: AtomicUsize::new(0),
            last_request: Mutex::new(None),
            session: Mutex::new(None),
            instances: Mutex::new(HashMap::new()),
        })
    }

    fn script_session(&self, session: Arc<dyn SessionSeed>) {
        *self.session.lock().expect("session") = Some(session);
    }

    fn with_instance(&self, id: &str, session: Arc<dyn SessionSeed>) {
        self.instances
            .lock()
            .expect("instances")
            .insert(id.to_owned(), session);
    }

    fn opens(&self) -> usize {
        self.opens.load(Ordering::SeqCst)
    }

    fn last_request(&self) -> Option<OpenRequest> {
        self.last_request.lock().expect("last request").clone()
    }
}

impl BrowserHost for StubHost {
    fn open(
        &self,
        request: &OpenRequest,
    ) -> BoxFuture<'_, Result<Box<dyn BrowserSession>, EngineError>> {
        self.opens.fetch_add(1, Ordering::SeqCst);

        if let Ok(mut last) = self.last_request.lock() {
            *last = Some(request.clone());
        }

        let session = self.session.lock().expect("session").clone();

        ready(Ok(match session {
            Some(seed) => seed.seed(),
            None => Box::new(StubSession::new(request.clone())),
        }))
        .boxed()
    }

    fn instance(&self, id: &str) -> Option<Arc<dyn BrowserSession>> {
        self.instances
            .lock()
            .expect("instances")
            .get(id)
            .cloned()
            .map(|seed| seed as Arc<dyn BrowserSession>)
    }

    fn shutdown(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

/// One tool call through the real dispatch, with the given host wired into the context.
async fn call(
    runtime: &ToolRegistry,
    host: Option<Arc<dyn BrowserHost>>,
    arguments: Value,
    cwd: &Path,
) -> typecrate_harness::ports::ToolExecOutcome {
    runtime
        .execute(ToolExecCtx {
            run_options: None,
            agent: Default::default(),
            thread_id: String::new(),
            run_depth: 0,
            agent_runs: None,
            name: "screenshot".to_owned(),
            arguments,
            call_id: "call-shot".to_owned(),
            session_id: Some("session-1".to_owned()),
            cwd: cwd.to_path_buf(),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            // The MANUAL door: the launch gate is not this file's subject.
            origin: ToolCallOrigin::Manual,
            action_host: None,
            task_host: None,
            browser: host,
            ledger: None,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

/// A disposable fixture directory under the repo-root `Temp/` (the crate's scratch rule).
struct Fixture {
    directory: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);

        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("w3")
            .join(format!(
                "{:0>9}-{:0>4}-{name}",
                std::process::id(),
                sequence
            ));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        Self { directory }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

// ---------------------------------------------------------------------------
// Scripted sessions
// ---------------------------------------------------------------------------

/// The recorded state one [`RecordingSession`] seeds share with its test handle.
#[derive(Default)]
struct RecState {
    settles: Mutex<Vec<SettleRequest>>,
    measures: AtomicUsize,
    captures: AtomicUsize,
    capture_specs: Mutex<Vec<CaptureSpec>>,
    element_captures: Mutex<Vec<ElementCaptureSpec>>,
    element_error: Mutex<Option<EngineError>>,
    element_delay_ms: AtomicUsize,
    viewports: Mutex<Vec<(u32, u32)>>,
    scrolls: Mutex<Vec<(f64, f64)>>,
    scroll_offset: Mutex<(f64, f64)>,
    scroll_offset_reads: AtomicUsize,
    scroll_offset_error: Mutex<Option<String>>,
    /// Return a broken zero-byte capture when set, for the hard-profile/live-remedy pin.
    empty: bool,
}

/// A session that records every wait and answers canned facts, for the live-arm and
/// settle-order pins.
struct RecordingSession(Arc<RecState>);

impl RecordingSession {
    fn new() -> Arc<Self> {
        Arc::new(Self(Arc::new(RecState::default())))
    }

    fn empty() -> Arc<Self> {
        Arc::new(Self(Arc::new(RecState {
            empty: true,
            ..RecState::default()
        })))
    }

    fn settles(&self) -> Vec<SettleRequest> {
        self.0.settles.lock().expect("settles").clone()
    }

    fn measures(&self) -> usize {
        self.0.measures.load(Ordering::SeqCst)
    }

    fn captures(&self) -> usize {
        self.0.captures.load(Ordering::SeqCst)
    }

    fn capture_specs(&self) -> Vec<CaptureSpec> {
        self.0.capture_specs.lock().expect("capture specs").clone()
    }

    fn element_captures(&self) -> Vec<ElementCaptureSpec> {
        self.0
            .element_captures
            .lock()
            .expect("element captures")
            .clone()
    }

    fn script_element_error(&self, message: &str) {
        if let Ok(mut error) = self.0.element_error.lock() {
            *error = Some(EngineError::new(message));
        }
    }

    fn script_element_delay(&self, delay_ms: usize) {
        self.0.element_delay_ms.store(delay_ms, Ordering::SeqCst);
    }

    fn viewports(&self) -> Vec<(u32, u32)> {
        self.0.viewports.lock().expect("viewports").clone()
    }

    fn scrolls(&self) -> Vec<(f64, f64)> {
        self.0.scrolls.lock().expect("scrolls").clone()
    }

    fn script_scroll_offset(&self, x: f64, y: f64) {
        if let Ok(mut offset) = self.0.scroll_offset.lock() {
            *offset = (x, y);
        }
        if let Ok(mut error) = self.0.scroll_offset_error.lock() {
            *error = None;
        }
    }

    fn script_scroll_offset_error(&self, message: &str) {
        if let Ok(mut error) = self.0.scroll_offset_error.lock() {
            *error = Some(message.to_owned());
        }
    }

    fn scroll_offset_reads(&self) -> usize {
        self.0.scroll_offset_reads.load(Ordering::SeqCst)
    }
}

impl BrowserSession for RecordingSession {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.0
            .capture_specs
            .lock()
            .expect("capture specs")
            .push(spec.clone());
        let tag = self.0.captures.fetch_add(1, Ordering::SeqCst);

        let data = if self.0.empty {
            Vec::new()
        } else {
            vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, tag as u8]
        };

        ready(Ok(CapturedImage {
            data,
            mime: if spec.kind == CaptureSpecKind::Png {
                "image/png"
            } else {
                "image/jpeg"
            },
        }))
        .boxed()
    }

    fn capture_element(
        &self,
        spec: &ElementCaptureSpec,
    ) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        self.0
            .element_captures
            .lock()
            .expect("element captures")
            .push(spec.clone());
        if let Some(error) = self.0.element_error.lock().expect("element error").clone() {
            return ready(Err(error)).boxed();
        }

        let capture = self.capture(&CaptureSpec {
            kind: spec.kind,
            scale: spec.scale,
            quality: spec.quality,
            clip: Some(Clip {
                x: 40.0,
                y: 60.0,
                width: 320.0,
                height: 180.0,
            }),
            full_page: false,
        });
        let delay_ms = self.0.element_delay_ms.load(Ordering::SeqCst);
        if delay_ms == 0 {
            return capture;
        }
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms as u64)).await;
            capture.await
        }
        .boxed()
    }

    fn settle(&self, wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.settles.lock().expect("settles").push(wait.clone());

        ready(Ok(())).boxed()
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        self.0.measures.fetch_add(1, Ordering::SeqCst);

        ready(Ok(DocumentSize {
            width: 1280,
            height: 720,
        }))
        .boxed()
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0
            .viewports
            .lock()
            .expect("viewports")
            .push((width, height));
        ready(Ok(())).boxed()
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.scrolls.lock().expect("scrolls").push((x, y));
        if let Ok(mut offset) = self.0.scroll_offset.lock() {
            *offset = (x, y);
        }
        ready(Ok(())).boxed()
    }

    fn scroll_offset(&self) -> BoxFuture<'_, Result<(f64, f64), EngineError>> {
        self.0.scroll_offset_reads.fetch_add(1, Ordering::SeqCst);

        if let Some(message) = self
            .0
            .scroll_offset_error
            .lock()
            .expect("scroll offset error")
            .clone()
        {
            return ready(Err(EngineError::new(message))).boxed();
        }

        let offset = *self.0.scroll_offset.lock().expect("scroll offset");
        let result = if offset.0.is_finite() && offset.1.is_finite() {
            Ok(offset)
        } else {
            Err(EngineError::new(
                "browser could not read the stub session scroll offset (expected finite numeric scrollX/scrollY in CSS pixels).",
            ))
        };
        ready(result).boxed()
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        ready(Ok("https://example.com/".to_owned())).boxed()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        ready(Ok(String::new())).boxed()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

impl SessionSeed for RecordingSession {
    fn seed(&self) -> Box<dyn BrowserSession> {
        Box::new(RecordingSession(Arc::clone(&self.0)))
    }
}

/// A minimal PNG whose IHDR states the given geometry (the shortest readable case the
/// header parsers accept: signature + IHDR type + width + height).
fn png_fixture(width: u32, height: u32) -> Vec<u8> {
    let mut data = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];

    // Chunk length 13, type `IHDR`, then width/height BE — the bytes
    // `read_image_dimensions` reads at offsets 16 and 20.
    data.extend_from_slice(&[0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44, 0x52]);
    data.extend_from_slice(&width.to_be_bytes());
    data.extend_from_slice(&height.to_be_bytes());
    // Bit depth / colour / compression / filter / interlace + CRC: pad to the shortest
    // readable length (the parser only demands >= 24 bytes).
    data.extend_from_slice(&[0x08, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);

    data
}

/// A minimal JPEG: SOI, one SOF0 segment stating the geometry, then EOI.
fn jpeg_fixture(width: u16, height: u16) -> Vec<u8> {
    let mut data = vec![0xFF, 0xD8];

    // SOF0: marker, length 17, precision 8, height BE, width BE, then the component table.
    data.extend_from_slice(&[0xFF, 0xC0, 0x00, 0x11, 0x08]);
    data.extend_from_slice(&height.to_be_bytes());
    data.extend_from_slice(&width.to_be_bytes());
    data.extend_from_slice(&[0x01, 0x22, 0x00]);
    data.extend_from_slice(&[0xFF, 0xD9]);

    data
}

// ---------------------------------------------------------------------------
// The one-shot arm
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_url_arm_returns_the_image_as_the_entire_result() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);
    // THE IMAGE IS THE RESULT: empty content, attachments only (spec §4).
    assert_eq!(outcome.content, "");
    assert_eq!(outcome.attachments.len(), 1);

    let attachment = &outcome.attachments[0];
    assert_eq!(attachment.id, "shot-1");
    assert_eq!(attachment.kind, AttachmentKind::Image);
    assert_eq!(attachment.marker, "[Image 1]");
    assert_eq!(attachment.name, "screenshot.png");
    assert_eq!(attachment.mime, "image/png");
    // The stub's canned answer: the PNG signature plus one payload byte (stub.rs).
    assert_eq!(attachment.size, 9);
    assert_eq!(
        attachment.data,
        BASE64.encode([0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0u8])
    );
    // The descriptor projection rides the event channel beside the bytes.
    assert!(outcome.media.is_some());

    // The engine saw exactly one open, over the resolved request.
    assert_eq!(host.opens(), 1);
    assert_eq!(
        host.last_request(),
        Some(OpenRequest {
            source: PageSource::Url("https://example.com/".to_owned()),
            viewport: ViewportSpec::default(),
            wait_until: WaitUntil::Load,
            // The delay lives in `settle`, never in `open` (the door's documented choice).
            delay_ms: 0,
            color_scheme: ColorScheme::Light,
            timeout_ms: 30_000,
        })
    );
}

#[tokio::test]
async fn a_bare_string_argument_is_the_url_source() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!("https://example.com/"),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);
    assert_eq!(outcome.content, "");
    assert_eq!(
        host.last_request().map(|request| request.source),
        Some(PageSource::Url("https://example.com/".to_owned()))
    );
}

#[tokio::test]
async fn the_html_arm_carries_the_document_and_an_optional_base() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "html": "<p>hi</p>", "baseUrl": "https://assets.example.com/base" }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);
    // Base injection is ENGINE-side; the door hands the source through whole.
    assert_eq!(
        host.last_request().map(|request| request.source),
        Some(PageSource::Html {
            html: "<p>hi</p>".to_owned(),
            base_url: Some("https://assets.example.com/base".to_owned()),
        })
    );

    let plain = StubHost::new();
    let outcome = call(
        &runtime,
        Some(plain.clone() as Arc<dyn BrowserHost>),
        json!({ "html": "<p>hi</p>" }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);
    assert_eq!(
        plain.last_request().map(|request| request.source),
        Some(PageSource::Html {
            html: "<p>hi</p>".to_owned(),
            base_url: None,
        })
    );
}

#[tokio::test]
async fn the_file_arm_resolves_against_the_tool_cwd() {
    let fixture = Fixture::new("file-arm");
    std::fs::write(fixture.directory.join("page.html"), "<p>hi</p>").expect("a file");

    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "file": "page.html" }),
        &fixture.directory,
    )
    .await;

    assert!(outcome.ok);
    assert_eq!(
        host.last_request().map(|request| request.source),
        Some(PageSource::File(fixture.directory.join("page.html")))
    );
}

#[tokio::test]
async fn a_file_url_is_normalized_to_the_file_source_with_its_directory_grant() {
    let fixture = Fixture::new("file-url-arm");
    let page = fixture.directory.join("my page.html");
    std::fs::write(&page, "<p>local</p>").expect("a local page");
    let url = typecrate_harness::tools::browser::capture::file_url_of(&page);

    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": url }),
        &fixture.directory,
    )
    .await;

    assert!(
        outcome.ok,
        "the file URL must open locally: {}",
        outcome.content
    );
    assert_eq!(
        host.last_request().map(|request| request.source),
        Some(PageSource::File(page))
    );
}

#[tokio::test]
async fn the_file_policy_refuses_the_wrong_extension_nul_and_empty() {
    let fixture = Fixture::new("file-policy");
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "file": "page.txt" }),
        &fixture.directory,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"file\" must end in .html, .htm, .xhtml, or .svg."
    );

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "file": "pa\0ge.html" }),
        &fixture.directory,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"file\" must not contain a NUL character."
    );

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "file": "" }),
        &fixture.directory,
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"file\" must be a path to a local .html, .htm, .xhtml, or .svg file."
    );
}

#[tokio::test]
async fn the_source_pairings_refuse_what_the_schema_cannot_see() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    // `baseUrl` belongs to `html` alone: three doors, three sentences (TS `:829-885`).
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/", "baseUrl": "https://assets.example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"baseUrl\" is only accepted with \"html\"; a url is already its own base."
    );

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "file": "page.html", "baseUrl": "https://assets.example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"baseUrl\" is only accepted with \"html\"; a file derives its base from its own URL."
    );

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "html": "<p>hi</p>", "baseUrl": "ftp://assets.example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"baseUrl\" must be an absolute http(s) URL."
    );

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "html": "" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"html\" must be a non-empty HTML string."
    );
}

#[tokio::test]
async fn exactly_one_source_is_the_body_rule_for_the_doors_that_skip_validation() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({}),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot needs exactly one of \"url\", \"html\", \"file\", or \"browserId\"."
    );

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/", "html": "<p>hi</p>" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot accepts only one source: pass one of \"url\", \"html\", \"file\", or \"browserId\"."
    );
}

#[tokio::test]
async fn the_declared_schema_gates_the_bounded_reads_before_the_body_sees_them() {
    // The catalogue schema declares every bound, and `validate::against_entry` enforces it
    // FIRST (the T15-F4 pattern): a supplied value over a declared bound is a REJECTION with
    // the validator's own sentence and NO duration — the body's range sentences stand for the
    // doors that skip validation (the same split TS keeps between AJV and `readBoundedNumber`).
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    let cases: [(Value, &str); 7] = [
        (
            json!({ "url": "https://example.com/", "delayMs": 10_001 }),
            "Tool \"screenshot\" received arguments that do not match its schema: property \"delayMs\" must be at most 10000 (got 10001).",
        ),
        (
            json!({ "url": "https://example.com/", "timeoutMs": 500 }),
            "Tool \"screenshot\" received arguments that do not match its schema: property \"timeoutMs\" must be at least 1000 (got 500).",
        ),
        (
            json!({ "url": "https://example.com/", "fullPage": "yes" }),
            "Tool \"screenshot\" received arguments that do not match its schema: property \"fullPage\" must be a boolean (got \"yes\").",
        ),
        (
            json!({ "url": "https://example.com/", "waitUntil": "nope" }),
            "Tool \"screenshot\" received arguments that do not match its schema: property \"waitUntil\" must be one of \"load\", \"domcontentloaded\", \"networkidle\" (got \"nope\").",
        ),
        (
            json!({ "url": "https://example.com/", "maxBytes": 1.5 }),
            "Tool \"screenshot\" received arguments that do not match its schema: property \"maxBytes\" must be an integer (got 1.5).",
        ),
        // The validator DOES walk nested object properties, so the viewport bounds are
        // declared-schema facts too.
        (
            json!({ "url": "https://example.com/", "viewport": { "width": 100 } }),
            "Tool \"screenshot\" received arguments that do not match its schema: property \"viewport.width\" must be at least 320 (got 100).",
        ),
        (
            json!({ "url": "https://example.com/", "viewport": { "deviceScaleFactor": 0.5 } }),
            "Tool \"screenshot\" received arguments that do not match its schema: property \"viewport.deviceScaleFactor\" must be at least 1 (got 0.5).",
        ),
    ];

    for (arguments, sentence) in cases {
        let outcome = call(
            &runtime,
            Some(host.clone() as Arc<dyn BrowserHost>),
            arguments,
            Path::new("."),
        )
        .await;

        assert!(!outcome.ok);
        assert_eq!(outcome.duration_ms, 0, "a rejection never executed");
        assert_eq!(outcome.content, sentence);
    }
}

#[tokio::test]
async fn the_body_sentences_carry_the_ts_wording_for_what_the_schema_cannot_see() {
    // The selector bounds are NOT declared in the schema (no maxLength/minLength), so the
    // body's own sentences are the ones these calls read (TS `readViewport`/`waitForSelector`;
    // the viewport bounds themselves ARE declared, and the gate above pins them).
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    let cases: [(Value, &str); 1] = [(
        json!({ "url": "https://example.com/", "waitForSelector": "a".repeat(513) }),
        "Tool \"screenshot\" failed: screenshot \"waitForSelector\" must be at most 512 characters.",
    )];

    for (arguments, sentence) in cases {
        let outcome = call(
            &runtime,
            Some(host.clone() as Arc<dyn BrowserHost>),
            arguments,
            Path::new("."),
        )
        .await;

        assert!(!outcome.ok);
        assert_eq!(outcome.content, sentence);
    }

    // A blank selector is the body's non-empty sentence (the schema declares no minLength).
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/", "waitForSelector": "   " }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"waitForSelector\" must be a non-empty CSS selector."
    );
}

#[tokio::test]
async fn the_device_scale_factor_admits_fractions_and_the_selector_travels_to_settle() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.script_session(session.clone());

    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "viewport": { "width": 800, "height": 600, "deviceScaleFactor": 1.5 },
            "waitForSelector": " #app ",
            "fullPage": true,
        }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);

    let request = host.last_request().expect("an open");
    assert_eq!(
        request.viewport,
        ViewportSpec {
            width: 800,
            height: 600,
            device_scale_factor: 1.5,
        }
    );

    // The selector is TRIMMED and waited with the request's state; the settle delay is the
    // argument's (default 300), and `fullPage` measured the document once.
    assert_eq!(
        session.settles(),
        vec![SettleRequest {
            wait_for_selector: Some("#app".to_owned()),
            delay_ms: 300,
        }]
    );
    assert_eq!(session.measures(), 1);
}

#[tokio::test]
async fn a_viewport_capture_never_measures() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.script_session(session.clone());

    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);
    assert_eq!(session.measures(), 0);
    assert_eq!(session.scroll_offset_reads(), 0);
}

// ---------------------------------------------------------------------------
// The public viewport region (S7)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_region_capture_uses_its_exact_viewport_clip_without_moving_the_camera() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.script_session(session.clone());
    session.script_scroll_offset(100.0, 200.0);
    let runtime = registry(Some(browser_options(0)));
    let expected_clip = Clip {
        x: 140.5,
        y: 260.25,
        width: 320.5,
        height: 180.25,
    };

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 40.5, "y": 60.25, "width": 320.5, "height": 180.25 },
            "fullPage": false,
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;

    assert!(
        outcome.ok,
        "the region capture must succeed: {}",
        outcome.content
    );
    assert_eq!(outcome.attachments.len(), 1);
    assert_eq!(
        session.measures(),
        0,
        "a region is not a fullPage measurement"
    );
    assert_eq!(session.viewports(), Vec::<(u32, u32)>::new());
    assert_eq!(session.scrolls(), Vec::<(f64, f64)>::new());

    let specs = session.capture_specs();
    assert_eq!(
        specs.len(),
        1,
        "the first PNG rung meets the profile target"
    );
    assert_eq!(specs[0].clip, Some(expected_clip));
    assert!(!specs[0].full_page);
    assert_eq!(specs[0].kind, CaptureSpecKind::Png);
    assert_eq!(specs[0].scale, CaptureScale::Device);
    assert_eq!(session.scroll_offset_reads(), 1);
}

#[tokio::test]
async fn region_capturer_translates_the_viewport_origin_without_scrolling() {
    let session = RecordingSession::new();
    let capturer = typecrate_harness::tools::screenshot::RegionCapturer::with_scroll_offset(
        session.as_ref(),
        Clip {
            x: 40.0,
            y: 60.0,
            width: 320.0,
            height: 180.0,
        },
        100.0,
        200.0,
    );

    capturer
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Css,
            quality: None,
            clip: None,
            full_page: false,
        })
        .await
        .expect("the translated region capture");

    let specs = session.capture_specs();
    assert_eq!(specs.len(), 1);
    assert_eq!(
        specs[0].clip,
        Some(Clip {
            x: 140.0,
            y: 260.0,
            width: 320.0,
            height: 180.0,
        })
    );
    assert!(!specs[0].full_page);
    assert_eq!(session.viewports(), Vec::<(u32, u32)>::new());
    assert_eq!(session.scrolls(), Vec::<(f64, f64)>::new());
}

#[tokio::test]
async fn region_schema_and_body_refuse_invalid_geometry() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    let negative = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": -1, "y": 0, "width": 10, "height": 10 }
        }),
        Path::new("."),
    )
    .await;
    assert!(!negative.ok);
    assert_eq!(
        negative.content,
        "Tool \"screenshot\" received arguments that do not match its schema: property \"region.x\" must be at least 0 (got -1)."
    );

    let zero_width = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 0, "y": 0, "width": 0, "height": 10 }
        }),
        Path::new("."),
    )
    .await;
    assert!(!zero_width.ok);
    assert_eq!(
        zero_width.content,
        "Tool \"screenshot\" failed: screenshot \"region.width\" must be a finite number greater than 0 and at most 4096."
    );

    // An out-of-range JSON exponent is still a JSON number, but it cannot be represented as a
    // finite f64. The body must reject it rather than letting NaN comparisons pass silently.
    let non_finite: Value = serde_json::from_str(
        r#"{"url":"https://example.com/","region":{"x":1e999,"y":0,"width":10,"height":10}}"#,
    )
    .expect("the tolerant JSON number parser accepts the exponent");
    let non_finite = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        non_finite,
        Path::new("."),
    )
    .await;
    assert!(!non_finite.ok);
    assert_eq!(
        non_finite.content,
        "Tool \"screenshot\" failed: screenshot \"region.x\" must be a finite number between 0 and 4096."
    );

    let missing = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 0, "y": 0, "width": 10 }
        }),
        Path::new("."),
    )
    .await;
    assert!(!missing.ok);
    assert_eq!(
        missing.content,
        "Tool \"screenshot\" received arguments that do not match its schema: missing required property \"region.height\"."
    );

    let too_large = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 0, "y": 0, "width": 4097, "height": 10 }
        }),
        Path::new("."),
    )
    .await;
    assert!(!too_large.ok);
    assert_eq!(
        too_large.content,
        "Tool \"screenshot\" received arguments that do not match its schema: property \"region.width\" must be at most 4096 (got 4097)."
    );
    assert_eq!(host.opens(), 0, "invalid regions never open a browser");
}

#[tokio::test]
async fn region_and_full_page_true_are_a_precise_mutual_exclusion() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 0, "y": 0, "width": 100, "height": 100 },
            "fullPage": true
        }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"region\" and \"fullPage\": true are mutually exclusive; capture either the current viewport region or the full document."
    );
    assert_eq!(host.opens(), 0);
}

#[tokio::test]
async fn a_region_target_miss_uses_the_best_effort_ladder_and_marks_quality_reduced() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.script_session(session.clone());
    session.script_scroll_offset(5.0, 7.0);
    let runtime = registry(Some(browser_options(0)));
    let expected_region = Clip {
        x: 15.0,
        y: 27.0,
        width: 200.0,
        height: 100.0,
    };

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 10, "y": 20, "width": 200, "height": 100 },
            "maxBytes": 8,
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;

    assert!(
        outcome.ok,
        "the profile-valid fallback must survive: {}",
        outcome.content
    );
    assert_eq!(outcome.attachments.len(), 1);
    assert_eq!(outcome.attachments[0].size, 9);
    assert_eq!(
        outcome.media.as_ref().expect("media")[0]["qualityReduced"],
        json!(true)
    );
    assert_eq!(session.captures(), 10, "the complete encoding ladder ran");
    let geometries: Vec<(Option<Clip>, bool)> = session
        .capture_specs()
        .iter()
        .map(|spec| (spec.clip, spec.full_page))
        .collect();
    assert_eq!(geometries, vec![(Some(expected_region), false); 10]);
    assert_eq!(session.scroll_offset_reads(), 1);
    assert_eq!(session.viewports(), Vec::<(u32, u32)>::new());
    assert_eq!(session.scrolls(), Vec::<(f64, f64)>::new());
}

#[tokio::test]
async fn live_browser_id_region_captures_the_instances_current_viewport() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.with_instance("browser-1", session.clone());
    session.script_scroll_offset(100.0, 200.0);
    let runtime = registry(Some(browser_options(0)));
    let expected_region = Clip {
        x: 115.0,
        y: 225.0,
        width: 300.0,
        height: 150.0,
    };

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "browserId": "browser-1",
            "region": { "x": 15, "y": 25, "width": 300, "height": 150 },
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;

    assert!(
        outcome.ok,
        "the live region capture must succeed: {}",
        outcome.content
    );
    assert_eq!(outcome.attachments.len(), 1);
    assert_eq!(session.measures(), 0);
    assert_eq!(session.captures(), 1);
    let specs = session.capture_specs();
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].clip, Some(expected_region));
    assert!(!specs[0].full_page);
    assert_eq!(session.scroll_offset_reads(), 1);
    assert_eq!(session.viewports(), Vec::<(u32, u32)>::new());
    assert_eq!(session.scrolls(), Vec::<(f64, f64)>::new());
}

#[tokio::test]
async fn one_shot_region_offset_failure_is_the_capture_evaluation_error() {
    let session = RecordingSession::new();
    session.script_scroll_offset_error(
        "screenshot could not read the page scroll offset (scripted evaluation failure)",
    );
    let host = StubHost::new();
    host.script_session(session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 0, "y": 0, "width": 100, "height": 100 },
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot could not read the page scroll offset (scripted evaluation failure)"
    );
    assert_eq!(session.scroll_offset_reads(), 1);
    assert_eq!(session.captures(), 0);
    assert_eq!(session.scrolls(), Vec::<(f64, f64)>::new());
}

#[tokio::test]
async fn one_shot_region_hard_profile_failure_names_the_region_lever() {
    let session = RecordingSession::empty();
    let host = StubHost::new();
    host.script_session(session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "region": { "x": 0, "y": 0, "width": 100, "height": 100 },
            "maxBytes": 8,
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot could not emit a valid region image under the attachment limit; make the \"region\" smaller."
    );
    assert_eq!(session.captures(), 10);
    assert_eq!(session.scroll_offset_reads(), 1);
}

#[tokio::test]
async fn live_region_offset_failure_is_the_capture_evaluation_error() {
    let session = RecordingSession::new();
    session.script_scroll_offset_error(
        "browser could not read the instance scroll offset (scripted evaluation failure)",
    );
    let host = StubHost::new();
    host.with_instance("browser-1", session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "browserId": "browser-1",
            "region": { "x": 0, "y": 0, "width": 100, "height": 100 },
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: browser could not read the instance scroll offset (scripted evaluation failure)"
    );
    assert_eq!(session.scroll_offset_reads(), 1);
    assert_eq!(session.captures(), 0);
    assert_eq!(session.scrolls(), Vec::<(f64, f64)>::new());
}

#[tokio::test]
async fn live_region_hard_profile_failure_names_the_region_lever() {
    let session = RecordingSession::empty();
    let host = StubHost::new();
    host.with_instance("browser-1", session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "browserId": "browser-1",
            "region": { "x": 0, "y": 0, "width": 100, "height": 100 },
            "maxBytes": 8,
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot could not fit the live region under \"maxBytes\" (8); no valid image fits the attachment profile. Make the \"region\" smaller or kill the instance and start it again with a smaller \"viewport\"."
    );
    assert_eq!(session.captures(), 10);
    assert_eq!(session.scroll_offset_reads(), 1);
}

// ---------------------------------------------------------------------------
// The unconfigured / host-none refusals
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_unconfigured_dispatch_refusal_is_the_rows_hint() {
    let host = StubHost::new();
    let runtime = registry(None);
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        format!(
            "Tool \"screenshot\" failed: {}",
            typecrate_harness::tools::screenshot::BROWSER_UNCONFIGURED_HINT
        )
    );
    // No engine was paid for.
    assert_eq!(host.opens(), 0);
}

#[tokio::test]
async fn the_hostless_run_refuses_naming_the_seam() {
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        None,
        json!({ "url": "https://example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot needs this deployment's browser host, and this run has none."
    );
}

// ---------------------------------------------------------------------------
// The `browserId` arm
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_browser_id_arm_refuses_the_arguments_that_describe_a_load() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));

    let cases: [(Value, &str); 4] = [
        (
            json!({ "browserId": "browser-1", "baseUrl": "https://assets.example.com/" }),
            "Tool \"screenshot\" failed: screenshot \"baseUrl\" is only accepted with \"html\"; a live instance is already on its page.",
        ),
        (
            json!({ "browserId": "browser-1", "viewport": { "width": 800, "height": 600 } }),
            "Tool \"screenshot\" failed: screenshot \"viewport\" is not accepted with \"browserId\"; the instance keeps the viewport `browser` action \"start\" opened it with.",
        ),
        (
            json!({ "browserId": "browser-1", "waitUntil": "load" }),
            "Tool \"screenshot\" failed: screenshot \"waitUntil\" and \"colorScheme\" describe a page being loaded and are not accepted with \"browserId\"; the instance is already on its page.",
        ),
        (
            json!({ "browserId": "browser-1", "colorScheme": "dark" }),
            "Tool \"screenshot\" failed: screenshot \"waitUntil\" and \"colorScheme\" describe a page being loaded and are not accepted with \"browserId\"; the instance is already on its page.",
        ),
    ];

    for (arguments, sentence) in cases {
        let outcome = call(
            &runtime,
            Some(host.clone() as Arc<dyn BrowserHost>),
            arguments,
            Path::new("."),
        )
        .await;

        assert!(!outcome.ok);
        assert_eq!(outcome.content, sentence);
    }

    // The id grammar itself: a hallucinated shape is refused before any registry lookup.
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "browserId": "browser-x" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot \"browserId\" must be an instance id the browser tool reported, like \"browser-<uuid>\"."
    );
}

#[tokio::test]
async fn an_unknown_browser_id_is_the_registry_sentence() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "browserId": "browser-9" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot has no live instance \"browser-9\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn the_browser_id_arm_captures_the_instance_page() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.with_instance("browser-1", session.clone());

    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "browserId": "browser-1", "waitForSelector": "#app", "delayMs": 0 }),
        Path::new("."),
    )
    .await;

    assert!(outcome.ok);
    assert_eq!(outcome.content, "");
    assert_eq!(outcome.attachments.len(), 1);
    assert_eq!(outcome.attachments[0].id, "shot-1");
    assert_eq!(outcome.attachments[0].name, "screenshot.png");

    // The SAME settle/ladder code: one settle with the argument's waits, one capture (the
    // first rung accepts the canned bytes), and no measure (viewport capture).
    assert_eq!(
        session.settles(),
        vec![SettleRequest {
            wait_for_selector: Some("#app".to_owned()),
            delay_ms: 0,
        }]
    );
    assert_eq!(session.captures(), 1);
    assert_eq!(session.measures(), 0);
    // The instance stays open: no close is this arm's (the page is the instance's).
}

#[tokio::test]
async fn live_target_miss_degrades_with_quality_reduced() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.with_instance("browser-1", session.clone());
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({ "browserId": "browser-1", "maxBytes": 8, "delayMs": 0 }),
        Path::new("."),
    )
    .await;

    assert!(
        outcome.ok,
        "the live profile-valid fallback must succeed: {}",
        outcome.content
    );
    assert_eq!(outcome.content, "");
    assert_eq!(outcome.attachments[0].size, 9);
    assert_eq!(
        outcome.media.as_ref().expect("media")[0]["qualityReduced"],
        json!(true)
    );
    assert_eq!(session.captures(), 10);
    assert_eq!(session.measures(), 0);
}

#[tokio::test]
async fn live_hard_profile_failure_uses_the_live_remedies() {
    let session = RecordingSession::empty();
    let host = StubHost::new();
    host.with_instance("browser-1", session.clone());
    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({ "browserId": "browser-1", "maxBytes": 8, "delayMs": 0 }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot could not fit the live page under \"maxBytes\" (8); no valid image fits the attachment profile. Use \"fullPage\": false, choose a smaller \"maxBytes\", or kill the instance and start it again with a smaller \"viewport\"."
    );
    assert_eq!(session.captures(), 10);
}

// ---------------------------------------------------------------------------
// The target formula and the cap gate
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_missed_max_bytes_target_returns_the_best_encoding_with_quality_reduced() {
    // Config 8: the canned 9-byte capture misses EVERY rung but fits the 20 MiB profile.
    // Both configured and per-call targets degrade instead of discarding that valid image.
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(8)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(
        outcome.ok,
        "the profile-valid fallback must succeed: {}",
        outcome.content
    );
    assert_eq!(outcome.content, "");
    assert_eq!(outcome.attachments.len(), 1);
    assert_eq!(outcome.attachments[0].size, 9);
    assert_eq!(
        outcome.media,
        Some(json!([{
            "id": "shot-1",
            "kind": "image",
            "name": "screenshot.png",
            "mime": "image/png",
            "size": 9,
            "qualityReduced": true
        }]))
    );

    // A per-call target overrides the configured one and carries the same marker.
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/", "maxBytes": 8 }),
        Path::new("."),
    )
    .await;

    assert!(
        outcome.ok,
        "the per-call fallback must succeed: {}",
        outcome.content
    );
    assert_eq!(outcome.attachments[0].size, 9);
    assert_eq!(
        outcome.media,
        Some(json!([{
            "id": "shot-1",
            "kind": "image",
            "name": "screenshot.png",
            "mime": "image/png",
            "size": 9,
            "qualityReduced": true
        }]))
    );
}

#[tokio::test]
async fn an_oversized_stub_fails_the_call_loudly_and_the_cap_gate_quotes_the_figure() {
    // A session whose every capture is over the profile: the ladder exhausts its rungs and
    // the call fails with the fit-failure sentence — never a silently dropped image.
    struct OversizedSession;

    impl BrowserSession for OversizedSession {
        fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
            let mime = if spec.kind == CaptureSpecKind::Png {
                "image/png"
            } else {
                "image/jpeg"
            };

            ready(Ok(CapturedImage {
                data: vec![0xAB; (PROFILE as usize) + 1],
                mime,
            }))
            .boxed()
        }

        fn settle(&self, _wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
            ready(Ok(())).boxed()
        }

        fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
            ready(Ok(DocumentSize {
                width: 1280,
                height: 720,
            }))
            .boxed()
        }

        fn set_viewport(
            &self,
            _width: u32,
            _height: u32,
        ) -> BoxFuture<'_, Result<(), EngineError>> {
            ready(Ok(())).boxed()
        }

        fn scroll_to(&self, _x: f64, _y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
            ready(Ok(())).boxed()
        }

        fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
            ready(Ok(String::new())).boxed()
        }

        fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
            ready(Ok(String::new())).boxed()
        }

        fn close(&self) -> BoxFuture<'_, ()> {
            ready(()).boxed()
        }
    }

    impl SessionSeed for OversizedSession {
        fn seed(&self) -> Box<dyn BrowserSession> {
            Box::new(OversizedSession)
        }
    }

    let host = StubHost::new();
    host.script_session(Arc::new(OversizedSession));

    let runtime = registry(Some(browser_options(0)));
    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/" }),
        Path::new("."),
    )
    .await;

    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        format!("Tool \"screenshot\" failed: {}", fit::FIT_FAILURE_MESSAGE)
    );

    // THE GATE THE LADDER FEEDS: an over-profile attachment that DID reach a result is
    // refused with the reference's own sentence (the dispatch cap, `tool_media_cap_refusal`).
    // The base64 text stays under the cheap ceiling (27 962 032 chars) while decoding to one
    // byte over the profile, so the DECODED gate is the one that fires.
    let oversized = HarnessAttachment {
        id: "shot-1".to_owned(),
        kind: AttachmentKind::Image,
        marker: "[Image 1]".to_owned(),
        name: "screenshot.png".to_owned(),
        mime: "image/png".to_owned(),
        size: 20_971_521,
        data: "A".repeat(27_962_028),
    };

    assert_eq!(
        result::download_media_refusal(&[oversized]).as_deref(),
        Some("attachments[0].data is 20971521 bytes, above the 20971520-byte attachment limit.")
    );
}

// ---------------------------------------------------------------------------
// The pure ladder (fit.rs)
// ---------------------------------------------------------------------------

/// A sink that answers scripted byte lengths per rung signature and records the exact order.
struct ScriptedSink {
    log: Mutex<Vec<String>>,
    rule: Box<dyn Fn(&str) -> u64 + Send + Sync>,
}

fn signature(spec: &CaptureSpec) -> String {
    format!(
        "{:?}/{:?}/{:?}/{:?}",
        spec.kind,
        spec.scale,
        spec.quality,
        spec.clip
            .map(|clip| (clip.x, clip.y, clip.width, clip.height))
    )
}

impl ScriptedSink {
    fn new(rule: impl Fn(&str) -> u64 + Send + Sync + 'static) -> Self {
        Self {
            log: Mutex::new(Vec::new()),
            rule: Box::new(rule),
        }
    }

    fn log(&self) -> Vec<String> {
        self.log.lock().expect("log").clone()
    }
}

impl fit::CaptureSink for ScriptedSink {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let signature = signature(spec);
        let length = (self.rule)(&signature) as usize;

        self.log.lock().expect("log").push(signature);

        ready(Ok(CapturedImage {
            data: vec![0xAB; length],
            mime: if spec.kind == CaptureSpecKind::Png {
                "image/png"
            } else {
                "image/jpeg"
            },
        }))
        .boxed()
    }
}

/// The rung order TS fixes (fit.ts:287-303), as the signatures the sink records.
const RUNG_ORDER: [&str; 10] = [
    "Png/Device/None/None",
    "Png/Css/None/None",
    "Jpeg/Device/Some(90)/None",
    "Jpeg/Css/Some(90)/None",
    "Jpeg/Device/Some(80)/None",
    "Jpeg/Css/Some(80)/None",
    "Jpeg/Device/Some(70)/None",
    "Jpeg/Css/Some(70)/None",
    "Jpeg/Device/Some(60)/None",
    "Jpeg/Css/Some(60)/None",
];

#[tokio::test]
async fn the_ladder_walks_the_rung_order_and_fails_with_the_profile_sentence() {
    let sink = ScriptedSink::new(|_| 100);
    let error = fit::fit_screenshot_strict(&sink, 50, 1280, 100, false, &fit::default_fit_labels())
        .await
        .expect_err("nothing fits");

    assert_eq!(error, fit::FIT_FAILURE_MESSAGE);
    assert_eq!(sink.log(), RUNG_ORDER);
}

#[tokio::test]
async fn the_first_rung_that_fits_wins_and_zero_bytes_is_never_a_fit() {
    // Device-scale PNG at exactly the target fits: one capture, one image, one tile.
    let sink = ScriptedSink::new(|signature| {
        if signature == "Png/Device/None/None" {
            100
        } else {
            1
        }
    });
    let fitted = fit::fit_screenshot(&sink, 100, 1280, 100, false, &fit::default_fit_labels())
        .await
        .expect("the first rung fits");

    assert_eq!(fitted.tiles, 1);
    assert_eq!(fitted.images.len(), 1);
    assert_eq!(fitted.images[0].data.len(), 100);
    assert_eq!(sink.log(), vec!["Png/Device/None/None"]);

    // A zero-byte capture is broken, not small: every rung is walked and the call fails.
    let sink = ScriptedSink::new(|_| 0);
    let error = fit::fit_screenshot(&sink, 100, 1280, 100, false, &fit::default_fit_labels())
        .await
        .expect_err("zero bytes never fit");

    assert_eq!(error, fit::FIT_FAILURE_MESSAGE);
    assert_eq!(sink.log(), RUNG_ORDER);
}

#[tokio::test]
async fn best_effort_keeps_the_smallest_profile_valid_encoding_and_marks_the_target_miss() {
    let sink = ScriptedSink::new(|signature| {
        if signature == "Jpeg/Css/Some(60)/None" {
            60
        } else {
            100
        }
    });
    let labels = fit::fit_labels_for_target(50, 1_000);
    let fitted = fit::fit_screenshot(&sink, 50, 1280, 100, false, &labels)
        .await
        .expect("a profile-valid best effort image");

    assert_eq!(fitted.tiles, 1);
    assert_eq!(fitted.images.len(), 1);
    assert_eq!(fitted.images[0].data.len(), 60);
    assert_eq!(fitted.images[0].mime, "image/jpeg");
    assert!(fitted.quality_reduced);
    assert_eq!(sink.log(), RUNG_ORDER);
}

#[tokio::test]
async fn best_effort_still_refuses_when_no_image_fits_the_attachment_profile() {
    let sink = ScriptedSink::new(|_| 1_001);
    let labels = fit::fit_labels_for_target(50, 1_000);
    let profile_labels = fit::default_fit_labels();
    let error = fit::fit_screenshot_best_effort(
        &sink,
        50,
        1_000,
        1280,
        100,
        false,
        &labels,
        &profile_labels,
    )
    .await
    .expect_err("an over-profile image is not a fallback");

    assert_eq!(error, fit::FIT_FAILURE_MESSAGE);
    assert_eq!(sink.log(), RUNG_ORDER);
}

#[tokio::test]
async fn full_page_tiling_cuts_equal_bands_and_the_escalation_walks_2_3_4() {
    // Height 100, single capture over target: count 2 fits (bands of 50).
    let sink = ScriptedSink::new(|signature| {
        if signature.ends_with("/None") {
            200
        } else {
            50
        }
    });
    let fitted =
        fit::fit_screenshot_strict(&sink, 100, 1280, 100, true, &fit::default_fit_labels())
            .await
            .expect("two bands fit");

    assert_eq!(fitted.tiles, 2);
    assert_eq!(fitted.images.len(), 2);
    // The single pass (10 rungs) plus the first rung of each of the two bands.
    assert_eq!(sink.log().len(), 12);
    assert_eq!(
        &sink.log()[10..],
        [
            "Png/Device/None/Some((0.0, 0.0, 1280.0, 50.0))",
            "Png/Device/None/Some((0.0, 50.0, 1280.0, 50.0))"
        ]
    );

    // Height 100, bands of 50 over target, bands of 34 under: count 2 fails, count 3 wins.
    let sink = ScriptedSink::new(|signature| {
        if signature.ends_with("/None") {
            return 200;
        }

        // The band's own height decides: 50-tall bands miss, 34-tall bands fit.
        if signature.contains("50.0)") { 150 } else { 50 }
    });
    let fitted =
        fit::fit_screenshot_strict(&sink, 100, 1280, 100, true, &fit::default_fit_labels())
            .await
            .expect("three bands fit");

    assert_eq!(fitted.tiles, 3);
    assert_eq!(fitted.images.len(), 3);
    // Single pass (10) + count 2's first band walked fully (10, then fail) + count 3's three
    // first rungs.
    assert_eq!(sink.log().len(), 23);
}

#[tokio::test]
async fn a_tall_page_starts_at_the_smallest_count_that_clears_the_ceiling() {
    // Height 40 000: `tile_count_for` = 3, so the single pass is skipped entirely and the
    // three equal bands (13 334 / 13 334 / 13 332) are each captured once.
    let sink = ScriptedSink::new(|signature| {
        if signature.ends_with("/None") {
            200
        } else {
            50
        }
    });
    let fitted = fit::fit_screenshot(&sink, 100, 1280, 40_000, true, &fit::default_fit_labels())
        .await
        .expect("three bands fit");

    assert_eq!(fitted.tiles, 3);
    assert_eq!(fitted.images.len(), 3);
    assert_eq!(
        sink.log(),
        vec![
            "Png/Device/None/Some((0.0, 0.0, 1280.0, 13334.0))",
            "Png/Device/None/Some((0.0, 13334.0, 1280.0, 13334.0))",
            "Png/Device/None/Some((0.0, 26668.0, 1280.0, 13332.0))",
        ]
    );
}

#[tokio::test]
async fn best_effort_tall_capture_marks_the_reduced_complete_tile_set() {
    let sink = ScriptedSink::new(|_| 100);
    let labels = fit::default_fit_labels();
    let fitted =
        fit::fit_screenshot_best_effort(&sink, 50, 1_000, 1280, 40_000, true, &labels, &labels)
            .await
            .expect("the complete reduced tile set");

    assert_eq!(fitted.tiles, 3);
    assert_eq!(fitted.images.len(), 3);
    assert!(fitted.quality_reduced);
    assert_eq!(
        fitted
            .images
            .iter()
            .map(|image| image.data.len())
            .collect::<Vec<_>>(),
        vec![100, 100, 100]
    );
    assert_eq!(sink.log().len(), 30);
}

#[tokio::test]
async fn a_page_needing_five_bands_is_a_refusal_not_a_crop() {
    let sink = ScriptedSink::new(|_| 1);
    let error = fit::fit_screenshot(&sink, 100, 1280, 70_000, true, &fit::default_fit_labels())
        .await
        .expect_err("five bands cannot be attached");

    assert_eq!(error, fit::TILE_CAP_MESSAGE);
    // The refusal precedes any capture: the planner refused before the first rung ran.
    assert_eq!(sink.log(), Vec::<String>::new());
}

#[tokio::test]
async fn the_labels_are_the_callers_and_the_target_picks_the_pair() {
    // A canvas-shaped pair travels through untouched.
    let labels = fit::FitLabels {
        fit_failure: "CUSTOM-FIT".to_owned(),
        tile_cap: "CUSTOM-CAP".to_owned(),
    };
    let sink = ScriptedSink::new(|_| 200);
    let error = fit::fit_screenshot(&sink, 100, 1280, 100, false, &labels)
        .await
        .expect_err("nothing fits");

    assert_eq!(error, "CUSTOM-FIT");

    // The pair by EFFECTIVE target: a lower target names `maxBytes` and its number; the
    // profile (and 0, which is not a real target) keeps the attachment wording.
    assert_eq!(
        fit::fit_labels_for_target(100, PROFILE),
        fit::FitLabels {
            fit_failure: "screenshot could not fit the page under \"maxBytes\" (100); raise it or narrow the viewport.".to_owned(),
            tile_cap: fit::TILE_CAP_MESSAGE.to_owned(),
        }
    );
    assert_eq!(
        fit::fit_labels_for_target(PROFILE, PROFILE),
        fit::default_fit_labels()
    );
    assert_eq!(
        fit::fit_labels_for_target(0, PROFILE),
        fit::default_fit_labels()
    );
}

#[test]
fn live_fit_labels_offer_only_remedies_the_live_call_or_restart_can_take() {
    let labels = fit::fit_labels_for_live(50, 1_000);
    assert_eq!(
        labels.fit_failure,
        "screenshot could not fit the live page under \"maxBytes\" (50); no valid image fits the attachment profile. Use \"fullPage\": false, choose a smaller \"maxBytes\", or kill the instance and start it again with a smaller \"viewport\"."
    );
    assert_eq!(labels.tile_cap, fit::LIVE_TILE_CAP_MESSAGE);
    assert!(!labels.fit_failure.contains("narrow the viewport"));

    let profile = fit::fit_labels_for_live(1_000, 1_000);
    assert_eq!(profile.fit_failure, fit::LIVE_PROFILE_FIT_FAILURE_MESSAGE);
    assert_eq!(profile.tile_cap, fit::LIVE_TILE_CAP_MESSAGE);
}

#[test]
fn the_target_formula_is_the_profiles_min() {
    assert_eq!(fit::clamp_target(50, 60, PROFILE), 50);
    assert_eq!(fit::clamp_target(0, 60, PROFILE), 60);
    assert_eq!(fit::clamp_target(0, 0, PROFILE), PROFILE);
    assert_eq!(fit::clamp_target(u64::MAX, 0, PROFILE), PROFILE);
    assert_eq!(fit::clamp_target(100, 0, 50), 50);
}

#[test]
fn the_tile_planner_is_exact() {
    assert_eq!(fit::tile_count_for(0), 1);
    assert_eq!(fit::tile_count_for(16_384), 1);
    assert_eq!(fit::tile_count_for(16_385), 2);
    assert_eq!(fit::tile_count_for(32_768), 2);
    assert_eq!(fit::tile_count_for(65_536), 4);
    assert_eq!(fit::tile_count_for(65_537), 5);

    let tile = |x: f64, y: f64, width: f64, height: f64| fit::Tile {
        x,
        y,
        width,
        height,
    };

    // 60 000 px in four EQUAL bands of 15 000 — the smallest count that clears the ceiling.
    assert_eq!(
        fit::plan_tiles(1280, 60_000, 4),
        vec![
            tile(0.0, 0.0, 1280.0, 15_000.0),
            tile(0.0, 15_000.0, 1280.0, 15_000.0),
            tile(0.0, 30_000.0, 1280.0, 15_000.0),
            tile(0.0, 45_000.0, 1280.0, 15_000.0),
        ]
    );

    // Uneven remainder: the last band shortens, none exceeds the page.
    assert_eq!(
        fit::plan_tiles(100, 10, 3),
        vec![
            tile(0.0, 0.0, 100.0, 4.0),
            tile(0.0, 4.0, 100.0, 4.0),
            tile(0.0, 8.0, 100.0, 2.0)
        ]
    );

    // One band is the whole page; a count past the cap clamps to four.
    assert_eq!(
        fit::plan_tiles(100, 10, 1),
        vec![tile(0.0, 0.0, 100.0, 10.0)]
    );
    assert_eq!(fit::plan_tiles(100, 10, 9).len(), 4);
}

// ---------------------------------------------------------------------------
// The header readers and the band wrapper
// ---------------------------------------------------------------------------

#[test]
fn the_header_readers_answer_the_exact_geometry() {
    assert_eq!(
        fit::read_image_dimensions(&png_fixture(1280, 50)),
        Some(fit::ImageDimensions {
            width: 1280,
            height: 50
        })
    );
    assert_eq!(
        fit::read_image_dimensions(&jpeg_fixture(640, 480)),
        Some(fit::ImageDimensions {
            width: 640,
            height: 480
        })
    );

    // A signature-led truncation before the chunk type is unreadable, not a guess.
    assert_eq!(fit::read_image_dimensions(&png_fixture(1, 1)[..20]), None);
    // Not an image at all.
    assert_eq!(fit::read_image_dimensions(&[0u8; 32]), None);
}

#[test]
fn the_band_verdict_tolerates_one_pixel_and_keeps_unreadable_bytes() {
    let expected = fit::ImageDimensions {
        width: 1280,
        height: 50,
    };
    let image = |data: Vec<u8>| CapturedImage {
        data,
        mime: "image/png",
    };

    // ±1 px passes both edges; ±2 fails.
    assert!(fit::band_geometry_matches(
        &image(png_fixture(1279, 50)),
        expected
    ));
    assert!(fit::band_geometry_matches(
        &image(png_fixture(1281, 51)),
        expected
    ));
    assert!(!fit::band_geometry_matches(
        &image(png_fixture(1282, 50)),
        expected
    ));
    assert!(!fit::band_geometry_matches(
        &image(png_fixture(1280, 52)),
        expected
    ));

    // Unreadable is not wrong: the stub's nine-byte signature-led scrap is kept.
    assert!(fit::band_geometry_matches(
        &image(vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0]),
        expected
    ));
}

/// The recorded state one [`GeometrySession`] seeds share with its test handle.
#[derive(Default)]
struct GeoState {
    /// The answer for a BANDED spec (clip + fullPage): geometry, or the failure text.
    band: Option<Result<(u32, u32), String>>,
    /// The answer for a plain spec: geometry, or the failure text.
    view: Option<Result<(u32, u32), String>>,
    viewports: Vec<(u32, u32)>,
    scrolls: Vec<(f64, f64)>,
    captures: Vec<CaptureSpec>,
}

/// A session whose captures answer scripted IHDR geometries and whose viewport/scroll moves
/// are recorded, for the band wrapper's primary/fallback pins.
struct GeometrySession(Arc<Mutex<GeoState>>);

impl GeometrySession {
    fn new(band: Result<(u32, u32), String>, view: Result<(u32, u32), String>) -> Arc<Self> {
        Arc::new(Self(Arc::new(Mutex::new(GeoState {
            band: Some(band),
            view: Some(view),
            viewports: Vec::new(),
            scrolls: Vec::new(),
            captures: Vec::new(),
        }))))
    }

    fn state(&self) -> Vec<CaptureSpec> {
        self.0.lock().expect("captures").captures.clone()
    }

    fn viewports(&self) -> Vec<(u32, u32)> {
        self.0.lock().expect("viewports").viewports.clone()
    }

    fn scrolls(&self) -> Vec<(f64, f64)> {
        self.0.lock().expect("scrolls").scrolls.clone()
    }
}

impl BrowserSession for GeometrySession {
    fn capture(&self, spec: &CaptureSpec) -> BoxFuture<'_, Result<CapturedImage, EngineError>> {
        let mut state = self.0.lock().expect("captures");
        state.captures.push(spec.clone());

        let banded = spec.clip.is_some() && spec.full_page;
        let answer = if banded {
            state.band.clone()
        } else {
            state.view.clone()
        };

        ready(match answer {
            Some(Ok((width, height))) => Ok(CapturedImage {
                data: png_fixture(width, height),
                mime: "image/png",
            }),
            Some(Err(detail)) => Err(EngineError::new(detail)),
            None => Err(EngineError::new("no scripted answer")),
        })
        .boxed()
    }

    fn settle(&self, _wait: &SettleRequest) -> BoxFuture<'_, Result<(), EngineError>> {
        ready(Ok(())).boxed()
    }

    fn measure(&self) -> BoxFuture<'_, Result<DocumentSize, EngineError>> {
        ready(Ok(DocumentSize {
            width: 1280,
            height: 720,
        }))
        .boxed()
    }

    fn set_viewport(&self, width: u32, height: u32) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0
            .lock()
            .expect("viewports")
            .viewports
            .push((width, height));

        ready(Ok(())).boxed()
    }

    fn scroll_to(&self, x: f64, y: f64) -> BoxFuture<'_, Result<(), EngineError>> {
        self.0.lock().expect("scrolls").scrolls.push((x, y));

        ready(Ok(())).boxed()
    }

    fn url(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        ready(Ok(String::new())).boxed()
    }

    fn title(&self) -> BoxFuture<'_, Result<String, EngineError>> {
        ready(Ok(String::new())).boxed()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        ready(()).boxed()
    }
}

impl SessionSeed for GeometrySession {
    fn seed(&self) -> Box<dyn BrowserSession> {
        Box::new(GeometrySession(Arc::clone(&self.0)))
    }
}

#[tokio::test]
async fn the_band_fallback_resizes_scrolls_captures_and_restores_the_viewport() {
    // The primary (document-relative clip) answers 5x5 for a promised 1280x50 band; the
    // fallback's plain viewport shot answers the band.
    let session = GeometrySession::new(Ok((5, 5)), Ok((1280, 50)));
    let capturer = typecrate_harness::tools::screenshot::BandCapturer::new(
        session.as_ref(),
        ViewportSpec::default(),
        false,
        fit::FIT_FAILURE_MESSAGE.to_owned(),
    );

    let image = capturer
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Device,
            quality: None,
            clip: Some(Clip {
                x: 0.0,
                y: 100.0,
                width: 1280.0,
                height: 50.0,
            }),
            full_page: false,
        })
        .await
        .expect("the fallback yields the band");

    assert_eq!(image.mime, "image/png");
    assert_eq!(image.data, png_fixture(1280, 50));

    // The two captures: the banded primary, then the plain viewport shot.
    let captures = session.state();
    assert_eq!(captures.len(), 2);
    assert_eq!(
        captures[0].clip,
        Some(Clip {
            x: 0.0,
            y: 100.0,
            width: 1280.0,
            height: 50.0,
        })
    );
    assert!(captures[0].full_page);
    assert_eq!(captures[1].clip, None);
    assert!(!captures[1].full_page);

    // The viewport went to the band and came back (width/height only); the scroll moved to
    // the band's y and was NEVER restored — TS's own behaviour, mirrored (playwright.ts:1776).
    assert_eq!(session.viewports(), vec![(1280, 50), (1280, 720)]);
    assert_eq!(session.scrolls(), vec![(0.0, 100.0)]);
}

#[tokio::test]
async fn the_band_fallback_that_misses_reports_the_fit_sentence_not_a_wrap() {
    // Primary answers 5x5; the fallback's plain shot answers 7x7 — still not the band, so
    // the fit-failure sentence passes through (playwright.ts:1757-1767).
    let session = GeometrySession::new(Ok((5, 5)), Ok((7, 7)));
    let capturer = typecrate_harness::tools::screenshot::BandCapturer::new(
        session.as_ref(),
        ViewportSpec::default(),
        false,
        fit::FIT_FAILURE_MESSAGE.to_owned(),
    );

    let error = capturer
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Device,
            quality: None,
            clip: Some(Clip {
                x: 0.0,
                y: 0.0,
                width: 1280.0,
                height: 50.0,
            }),
            full_page: false,
        })
        .await
        .expect_err("the band or nothing");

    assert_eq!(error.0, fit::FIT_FAILURE_MESSAGE);
    // The viewport was still restored on the failure path.
    assert_eq!(session.viewports(), vec![(1280, 50), (1280, 720)]);
}

#[tokio::test]
async fn the_primary_failure_detail_wins_when_the_fallback_also_fails() {
    // The primary errors ("primary broke"); the fallback errors too ("view broke"): the
    // FIRST method's failure is the informative one (playwright.ts:1772-1775).
    let session = GeometrySession::new(
        Err("primary broke".to_owned()),
        Err("view broke".to_owned()),
    );
    let capturer = typecrate_harness::tools::screenshot::BandCapturer::new(
        session.as_ref(),
        ViewportSpec::default(),
        false,
        fit::FIT_FAILURE_MESSAGE.to_owned(),
    );

    let error = capturer
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Device,
            quality: None,
            clip: Some(Clip {
                x: 0.0,
                y: 0.0,
                width: 1280.0,
                height: 50.0,
            }),
            full_page: false,
        })
        .await
        .expect_err("both methods failed");

    assert_eq!(error.0, "primary broke");
}

#[tokio::test]
async fn an_untiled_rung_carries_the_request_full_page_and_no_clip() {
    // The untiled rung asks for the request's geometry: fullPage true → the whole document.
    let session = GeometrySession::new(Ok((1, 1)), Ok((1280, 720)));
    let capturer = typecrate_harness::tools::screenshot::BandCapturer::new(
        session.as_ref(),
        ViewportSpec::default(),
        true,
        fit::FIT_FAILURE_MESSAGE.to_owned(),
    );

    capturer
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Css,
            quality: None,
            clip: None,
            full_page: false,
        })
        .await
        .expect("the document capture");

    let captures = session.state();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].clip, None);
    assert!(captures[0].full_page);
    assert_eq!(captures[0].scale, CaptureScale::Css);
}

// ---------------------------------------------------------------------------
// T5 element screenshots (gap #9)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn element_schema_conflicts_and_extras_are_rejected_before_open() {
    let host = StubHost::new();
    let runtime = registry(Some(browser_options(0)));
    let region = json!({ "x": 0, "y": 0, "width": 100, "height": 100 });

    for arguments in [
        json!({ "url": "https://example.com/", "selector": "#target", "region": region }),
        json!({ "url": "https://example.com/", "selector": "#target", "fullPage": true }),
        json!({ "url": "https://example.com/", "selector": "#target", "unknown": true }),
        json!({ "url": "https://example.com/", "selector": "" }),
        json!({ "url": "https://example.com/", "selector": "a".repeat(513) }),
    ] {
        let outcome = call(
            &runtime,
            Some(host.clone() as Arc<dyn BrowserHost>),
            arguments,
            Path::new("."),
        )
        .await;
        assert!(!outcome.ok);
        assert_eq!(outcome.duration_ms, 0);
        assert!(
            outcome.content.starts_with(
                "Tool \"screenshot\" received arguments that do not match its schema:"
            ),
            "{}",
            outcome.content
        );
    }
    assert_eq!(host.opens(), 0);
}

#[tokio::test]
async fn direct_body_enforces_element_conflicts_and_frame_grammar() {
    let host = StubHost::new();
    let host_trait: Arc<dyn BrowserHost> = host.clone();
    let options = browser_options(0);
    let signal = CancellationToken::new();
    let region = json!({ "x": 0, "y": 0, "width": 100, "height": 100 });

    let error = typecrate_harness::tools::screenshot::capture(
        Some(&host_trait),
        &options,
        &json!({ "url": "https://example.com/", "selector": "#target", "region": region }),
        Path::new("."),
        &signal,
    )
    .await
    .expect_err("direct body must reject selector plus region");
    assert_eq!(
        error,
        "screenshot \"selector\" and \"region\" are mutually exclusive; capture either an element or the current viewport region."
    );

    let error = typecrate_harness::tools::screenshot::capture(
        Some(&host_trait),
        &options,
        &json!({ "url": "https://example.com/", "selector": "#target", "fullPage": true }),
        Path::new("."),
        &signal,
    )
    .await
    .expect_err("direct body must reject selector plus fullPage true");
    assert_eq!(
        error,
        "screenshot \"selector\" and \"fullPage\": true are mutually exclusive; capture either an element or the full document."
    );

    let error = typecrate_harness::tools::screenshot::capture(
        Some(&host_trait),
        &options,
        &json!({ "url": "https://example.com/", "selector": "#target >> " }),
        Path::new("."),
        &signal,
    )
    .await
    .expect_err("an empty frame segment is not a CSS selector");
    assert_eq!(
        error,
        "screenshot \"selector\" must contain non-empty, balanced CSS segments separated by \">>\"."
    );

    for (selector, expected) in [
        (
            json!(""),
            "screenshot \"selector\" must be a non-empty CSS selector.",
        ),
        (
            json!("   "),
            "screenshot \"selector\" must be a non-empty CSS selector.",
        ),
        (
            json!(42),
            "screenshot \"selector\" must be a non-empty CSS selector.",
        ),
        (
            json!("a".repeat(513)),
            "screenshot \"selector\" must be at most 512 characters.",
        ),
        (
            json!("["),
            "screenshot \"selector\" must contain non-empty, balanced CSS segments separated by \">>\".",
        ),
    ] {
        let error = typecrate_harness::tools::screenshot::capture(
            Some(&host_trait),
            &options,
            &json!({ "url": "https://example.com/", "selector": selector }),
            Path::new("."),
            &signal,
        )
        .await
        .expect_err("direct selector validation");
        assert_eq!(error, expected);
    }
    assert_eq!(host.opens(), 0);
}

#[tokio::test]
async fn one_shot_element_capture_preserves_selector_through_every_encoding_rung() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.script_session(session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host.clone() as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "selector": "  #target  ",
            "fullPage": false,
            "maxBytes": 8,
            "colorScheme": "dark",
            "delayMs": 17
        }),
        Path::new("."),
    )
    .await;
    assert!(outcome.ok, "{}", outcome.content);
    assert_eq!(outcome.attachments.len(), 1);
    assert_eq!(session.measures(), 0);
    assert_eq!(
        host.last_request().expect("the one-shot open").color_scheme,
        ColorScheme::Dark
    );
    assert_eq!(
        session.settles(),
        vec![SettleRequest {
            wait_for_selector: None,
            delay_ms: 17,
        }]
    );
    assert_eq!(session.viewports(), Vec::<(u32, u32)>::new());
    assert_eq!(session.scrolls(), Vec::<(f64, f64)>::new());

    let element_specs = session.element_captures();
    assert_eq!(element_specs.len(), 10);
    assert!(element_specs.iter().all(|spec| spec.selector == "#target"));
    let actual_rungs = element_specs
        .iter()
        .map(|spec| (spec.kind, spec.scale, spec.quality))
        .collect::<Vec<_>>();
    assert_eq!(
        actual_rungs,
        vec![
            (CaptureSpecKind::Png, CaptureScale::Device, None),
            (CaptureSpecKind::Png, CaptureScale::Css, None),
            (CaptureSpecKind::Jpeg, CaptureScale::Device, Some(90)),
            (CaptureSpecKind::Jpeg, CaptureScale::Css, Some(90)),
            (CaptureSpecKind::Jpeg, CaptureScale::Device, Some(80)),
            (CaptureSpecKind::Jpeg, CaptureScale::Css, Some(80)),
            (CaptureSpecKind::Jpeg, CaptureScale::Device, Some(70)),
            (CaptureSpecKind::Jpeg, CaptureScale::Css, Some(70)),
            (CaptureSpecKind::Jpeg, CaptureScale::Device, Some(60)),
            (CaptureSpecKind::Jpeg, CaptureScale::Css, Some(60)),
        ]
    );

    let expected_clip = Clip {
        x: 40.0,
        y: 60.0,
        width: 320.0,
        height: 180.0,
    };
    let ordinary_specs = session.capture_specs();
    assert_eq!(ordinary_specs.len(), 10);
    assert!(
        ordinary_specs
            .iter()
            .all(|spec| spec.clip == Some(expected_clip) && !spec.full_page)
    );
}

#[tokio::test]
async fn live_element_capture_uses_the_selected_page_and_settle_path() {
    let session = RecordingSession::new();
    let host = StubHost::new();
    host.with_instance("browser-1", session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "browserId": "browser-1",
            "selector": "#target",
            "waitForSelector": "#ready",
            "maxBytes": 8,
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;
    assert!(outcome.ok, "{}", outcome.content);
    assert_eq!(
        session.settles(),
        vec![SettleRequest {
            wait_for_selector: Some("#ready".to_owned()),
            delay_ms: 0,
        }]
    );
    let element_specs = session.element_captures();
    assert_eq!(element_specs.len(), 10);
    assert!(element_specs.iter().all(|spec| spec.selector == "#target"));
    assert!(session.capture_specs().iter().all(|spec| !spec.full_page));
    assert_eq!(session.measures(), 0);
}

#[tokio::test]
async fn element_failures_are_not_replaced_by_viewport_success() {
    let session = RecordingSession::new();
    session.script_element_error("screenshot selector \"#missing\" did not match an element.");
    let host = StubHost::new();
    host.script_session(session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({ "url": "https://example.com/", "selector": "#missing", "delayMs": 0 }),
        Path::new("."),
    )
    .await;
    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot selector \"#missing\" did not match an element."
    );
    assert_eq!(session.captures(), 0);
}

#[tokio::test(start_paused = true)]
async fn one_shot_element_timeout_covers_the_whole_encoding_ladder() {
    let session = RecordingSession::new();
    session.script_element_delay(5_000);
    let host = StubHost::new();
    host.script_session(session.clone());
    let runtime = registry(Some(browser_options(0)));

    let outcome = call(
        &runtime,
        Some(host as Arc<dyn BrowserHost>),
        json!({
            "url": "https://example.com/",
            "selector": "#target",
            "timeoutMs": 1_000,
            "delayMs": 0
        }),
        Path::new("."),
    )
    .await;
    assert!(!outcome.ok);
    assert_eq!(
        outcome.content,
        "Tool \"screenshot\" failed: screenshot element capture for \"#target\" timed out after 1000 ms."
    );
    assert_eq!(session.element_captures().len(), 1);
    assert_eq!(session.captures(), 1);
}
