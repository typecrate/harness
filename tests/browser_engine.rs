//! Integration tests for the browser ENGINE foundation (T10/W2): the config surface, the
//! request gate (incl. realpath containment), the capture pool's concurrency math, the
//! per-harness instance registry, the bounds/extension policy, the `<base>` injection, the
//! actionability pieces, the trait seams (stub impls), and the chromiumoxide impl's
//! constructibility — all WITHOUT a browser and WITHOUT the network, per the crate's test
//! rule. Real-Chromium tests are `#[ignore]`d; `live_chromium_runner` runs them only when
//! `HARNESS_LIVE_BROWSER=1` is set, and fails explicitly if that opt-in has no browser.
//!
//! Temporary gate fixtures live in `Temp/typecrate-harness/browser-engine/<pid>-<test>/`
//! and are removed on `Drop`; live actionability tests use
//! `packages/typecrate/harness/tests/fixtures/browser/`.

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::{BoxFuture, FutureExt, ready};

use typecrate_harness::config::{
    BrowserOptions, DEFAULT_BROWSER_MAX_CONCURRENCY, DEFAULT_BROWSER_MAX_INSTANCES,
    DEFAULT_BROWSER_MAX_TILES, DEFAULT_BROWSER_TIMEOUT_MS, load_browser_config,
};
use typecrate_harness::tools::browser::actionability::{
    ActionabilityFailure, ActionabilityStatus, CROSS_ORIGIN_FRAME_REASON,
    CROSS_ORIGIN_FRAME_URL_MAX_BYTES, InteractionFailure, actionability_focus_script,
    actionability_script, actionability_timeout_sentence, classify_actionability,
    cross_origin_frame_diagnostic_sentence, cross_origin_frame_sentence, frame_selector_segments,
    poll_actionability, strict_mode_sentence,
};
use typecrate_harness::tools::browser::capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, Clip, ColorScheme, PageSource, ViewportSpec,
    WaitUntil, assert_file_source_readable, directory_to_file_url, file_source_within, file_url_of,
    has_base_href, inject_base_href, timeout_within, viewport_within,
};
use typecrate_harness::tools::browser::chromium::{
    ChromiumBrowser, ChromiumEngine, ChromiumInstanceLauncher, adopt_existing_targets,
};
use typecrate_harness::tools::browser::gate::{
    GateDecision, GateMode, GatePosture, RequestGate, gate_page_url, host_allowed, is_path_inside,
    normalize_page_url,
};
use typecrate_harness::tools::browser::hosts::BrowserHostMap;
use typecrate_harness::tools::browser::instances::{
    BrowserRegistry, ClickSpec, InstanceRequest, TypeSpec,
};
use typecrate_harness::tools::browser::pool::{CapturePool, PoolConfig, launch_key};
use typecrate_harness::tools::browser::stub::{
    StubBrowser, StubEngine, StubHandle, StubLauncher, StubSession,
};
use typecrate_harness::tools::browser::{
    BrowserEngine, BrowserSession, DialogPolicy, DialogRecord, EngineError, InstanceHandle,
    InstanceLauncher, LaunchSpec, MouseButton, NavigationState, OpenRequest, OperationEvents,
    SettleRequest,
};
use typecrate_harness::tools::ssrf::Resolver;

/// Unique per process AND per test, so a parallel `cargo test` never shares a directory.
static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// One disposable fixture directory, removed when the test ends.
struct Fixture {
    directory: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);

        let directory = PathBuf::from(format!(
            "../../../Temp/typecrate-harness/browser-engine/{}-{}-{name}",
            std::process::id(),
            sequence,
        ));

        std::fs::create_dir_all(&directory).expect("the fixture directory must exist");

        Self { directory }
    }

    fn path(&self) -> &Path {
        &self.directory
    }

    fn write(&self, relative: &str, content: &str) -> PathBuf {
        let path = self.directory.join(relative);

        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("the parent directory must exist");
        }

        std::fs::write(&path, content).expect("the fixture file must write");

        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The gate posture every non-DNS test runs with: no resolver (the resolved-address check
/// fails open, exactly as an embedded runtime with no `node:dns` does).
fn offline_posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        resolver: Resolver::unavailable(),
    }
}

fn ip(text: &str) -> IpAddr {
    text.parse::<IpAddr>().expect("a valid address")
}

/// A ready future for the stub-side seams.
fn done<T: Send + 'static>(value: T) -> BoxFuture<'static, T> {
    ready(value).boxed()
}

// ---------------------------------------------------------------------------
// The config surface
// ---------------------------------------------------------------------------

fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect()
}

#[test]
fn the_removed_browser_switch_is_ignored_while_dependencies_validate() {
    let expected = BrowserOptions {
        executable: None,
        endpoint: None,
        headless: true,
        no_sandbox: false,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: DEFAULT_BROWSER_MAX_TILES,
        timeout_ms: DEFAULT_BROWSER_TIMEOUT_MS,
        max_concurrency: DEFAULT_BROWSER_MAX_CONCURRENCY,
        max_instances: DEFAULT_BROWSER_MAX_INSTANCES,
    };

    assert_eq!(
        load_browser_config(&BTreeMap::new()).expect("empty environment parses"),
        Some(expected.clone())
    );
    assert_eq!(
        load_browser_config(&env(&[("HARNESS_BROWSER", "0")])).expect("0 parses"),
        Some(expected.clone())
    );
    assert_eq!(
        load_browser_config(&env(&[("HARNESS_BROWSER", "not-a-boolean")]))
            .expect("malformed parses"),
        Some(expected.clone())
    );
    assert_eq!(
        load_browser_config(&env(&[("HARNESS_BROWSER_ENDPOINT", "ws://x.test:9222")]))
            .expect("dependency parses")
            .expect("dependency posture exists")
            .endpoint
            .as_deref(),
        Some("ws://x.test:9222")
    );
}

#[test]
fn empty_environment_builds_the_documented_defaults() {
    let options = load_browser_config(&BTreeMap::new())
        .expect("must parse")
        .expect("must be configured");

    assert_eq!(
        options,
        BrowserOptions {
            executable: None,
            endpoint: None,
            headless: true,
            no_sandbox: false,
            allow_private_hosts: false,
            allowed_hosts: Vec::new(),
            max_bytes: 0,
            max_tiles: DEFAULT_BROWSER_MAX_TILES,
            timeout_ms: DEFAULT_BROWSER_TIMEOUT_MS,
            max_concurrency: DEFAULT_BROWSER_MAX_CONCURRENCY,
            max_instances: DEFAULT_BROWSER_MAX_INSTANCES,
        }
    );
    assert_eq!(DEFAULT_BROWSER_MAX_TILES, 4);
    assert_eq!(DEFAULT_BROWSER_MAX_CONCURRENCY, 2);
    assert_eq!(DEFAULT_BROWSER_TIMEOUT_MS, 30_000);
    assert_eq!(DEFAULT_BROWSER_MAX_INSTANCES, 4);
}

#[test]
fn every_variable_parses_with_its_documented_default() {
    let options = load_browser_config(&env(&[
        ("HARNESS_BROWSER_EXECUTABLE", " /usr/bin/chromium "),
        ("HARNESS_BROWSER_ENDPOINT", " ws://127.0.0.1:9222 "),
        ("HARNESS_BROWSER_HEADLESS", "0"),
        ("HARNESS_BROWSER_NO_SANDBOX", "true"),
        ("HARNESS_BROWSER_ALLOW_PRIVATE", "yes"),
        (
            "HARNESS_BROWSER_ALLOWED_HOSTS",
            " a.test, *.b.test ,, c.test ",
        ),
        ("HARNESS_BROWSER_MAX_BYTES", "1048576"),
        ("HARNESS_BROWSER_MAX_TILES", "8"),
        ("HARNESS_BROWSER_TIMEOUT_MS", "60000"),
        ("HARNESS_BROWSER_MAX_CONCURRENCY", "4"),
        ("HARNESS_BROWSER_MAX_INSTANCES", "6"),
    ]))
    .expect("must parse")
    .expect("must be configured");

    assert_eq!(options.executable.as_deref(), Some("/usr/bin/chromium"));
    assert_eq!(options.endpoint.as_deref(), Some("ws://127.0.0.1:9222"));
    assert!(!options.headless);
    assert!(options.no_sandbox);
    assert!(options.allow_private_hosts);
    assert_eq!(options.allowed_hosts, vec!["a.test", "*.b.test", "c.test"]);
    assert_eq!(options.max_bytes, 1_048_576);
    assert_eq!(options.max_tiles, 8);
    assert_eq!(options.timeout_ms, 60_000);
    assert_eq!(options.max_concurrency, 4);
    assert_eq!(options.max_instances, 6);
}

#[test]
fn the_instance_cap_knob_is_wired_to_the_registry_and_bounded() {
    // The knob reaches the per-session registry cap (TS `configuration.browser.maxInstances`,
    // default 4): the map mints every session registry with it.
    let options = load_browser_config(&env(&[("HARNESS_BROWSER_MAX_INSTANCES", "2")]))
        .expect("must parse")
        .expect("must be configured");
    assert_eq!(options.max_instances, 2);

    let map = BrowserHostMap::new(&options);
    let host = map.for_session("session-cap");
    assert_eq!(
        host.registry().max_instances(),
        2,
        "the cap is the deployment's, not the engine default"
    );

    // The default stands when the knob is absent, and the bound is stated (a typo cannot
    // make the cap unbounded — TS floors a non-positive value to 1; this loader names it).
    let defaults = load_browser_config(&BTreeMap::new())
        .expect("must parse")
        .expect("must be configured");
    assert_eq!(defaults.max_instances, DEFAULT_BROWSER_MAX_INSTANCES);

    let error = load_browser_config(&env(&[("HARNESS_BROWSER_MAX_INSTANCES", "0")]))
        .expect_err("must refuse");
    assert!(
        error
            .to_string()
            .contains("HARNESS_BROWSER_MAX_INSTANCES must be an integer between 1 and 32."),
        "{error}"
    );
}

#[test]
fn bad_values_are_collected_into_one_refusal() {
    let error = load_browser_config(&env(&[
        ("HARNESS_BROWSER_MAX_CONCURRENCY", "abc"),
        ("HARNESS_BROWSER_MAX_TILES", "0"),
        ("HARNESS_BROWSER_TIMEOUT_MS", "999"),
        ("HARNESS_BROWSER_HEADLESS", "maybe"),
    ]))
    .expect_err("must refuse");

    let message = error.to_string();

    assert!(
        message.starts_with("Invalid runtime settings: "),
        "{message}"
    );
    assert!(
        message.contains("HARNESS_BROWSER_MAX_CONCURRENCY must be an integer between 1 and 32."),
        "{message}"
    );
    assert!(
        message.contains("HARNESS_BROWSER_MAX_TILES must be an integer between 1 and 16."),
        "{message}"
    );
    assert!(
        message.contains("HARNESS_BROWSER_TIMEOUT_MS must be an integer between 1000 and 120000."),
        "{message}"
    );
    assert!(
        message.contains("HARNESS_BROWSER_HEADLESS must be \"1\" or \"0\"; received \"maybe\"."),
        "{message}"
    );
    // Every issue is in ONE refusal (the config.rs aggregation rule).
    assert!(message.matches("; ").count() >= 3, "{message}");
}

#[test]
fn numeric_bounds_are_the_documented_ones() {
    // The timeout bounds are the tool schema's.
    assert!(load_browser_config(&env(&[("HARNESS_BROWSER_TIMEOUT_MS", "1000")])).is_ok());
    assert!(load_browser_config(&env(&[("HARNESS_BROWSER_TIMEOUT_MS", "120000")])).is_ok());
    assert!(load_browser_config(&env(&[("HARNESS_BROWSER_TIMEOUT_MS", "999")])).is_err());
    // A blank value is "not supplied", never "zero".
    let options = load_browser_config(&env(&[("HARNESS_BROWSER_MAX_BYTES", " ")]))
        .expect("must parse")
        .expect("must be configured");
    assert_eq!(options.max_bytes, 0);
}

// ---------------------------------------------------------------------------
// The request gate
// ---------------------------------------------------------------------------

fn make_gate(mode: GateMode, label: &str, posture: GatePosture) -> RequestGate {
    RequestGate::new(mode, label, posture)
}

#[tokio::test]
async fn page_internal_schemes_are_allowed_unconditionally() {
    let gate = make_gate(GateMode::Url, "screenshot", offline_posture());

    assert_eq!(gate.decide("about:blank").await, GateDecision::Continue);
    assert_eq!(
        gate.decide("data:text/html,hi").await,
        GateDecision::Continue
    );
    assert_eq!(
        gate.decide("blob:https://example.com/abc").await,
        GateDecision::Continue
    );
}

#[tokio::test]
async fn unknown_schemes_are_aborted_with_the_rule() {
    let gate = make_gate(GateMode::Url, "screenshot", offline_posture());

    assert_eq!(
        gate.decide("ws://example.com/socket").await,
        GateDecision::Abort("the request scheme is not allowed for a screenshot".to_string())
    );
    assert_eq!(
        gate.decide("ftp://example.com/x").await,
        GateDecision::Abort("the request scheme is not allowed for a screenshot".to_string())
    );
    // No scheme at all: the same sentence.
    assert_eq!(
        gate.decide("just-a-string").await,
        GateDecision::Abort("the request scheme is not allowed for a screenshot".to_string())
    );

    // The `browser` label words the same rule differently (TS `schemeReason`).
    let gate = make_gate(GateMode::Url, "browser", offline_posture());
    assert_eq!(
        gate.decide("ws://example.com/socket").await,
        GateDecision::Abort("the request scheme is not allowed for browser".to_string())
    );
}

#[tokio::test]
async fn private_and_loopback_hosts_are_refused_by_default() {
    let gate = make_gate(GateMode::Url, "screenshot", offline_posture());

    assert_eq!(
        gate.decide("http://localhost:3000/x").await,
        GateDecision::Abort(
            "the address is private or loopback, which screenshot refuses unless the host is in `allowedHosts`"
                .to_string()
        )
    );
    assert_eq!(
        gate.decide("http://127.0.0.1/x").await,
        GateDecision::Abort(
            "the address is private or loopback, which screenshot refuses unless the host is in `allowedHosts`"
                .to_string()
        )
    );

    // The allowlist OUTRANKS the posture: an explicitly allowed host is allowed.
    let posture = GatePosture {
        allowed_hosts: vec!["localhost".to_string()],
        ..offline_posture()
    };
    let gate = make_gate(GateMode::Url, "screenshot", posture);
    assert_eq!(
        gate.decide("http://localhost:3000/x").await,
        GateDecision::Continue
    );

    // And `allow_private_hosts` opens the whole address check.
    let posture = GatePosture {
        allow_private_hosts: true,
        ..offline_posture()
    };
    let gate = make_gate(GateMode::Url, "screenshot", posture);
    assert_eq!(
        gate.decide("http://192.168.1.1/x").await,
        GateDecision::Continue
    );
}

#[tokio::test]
async fn resolved_addresses_are_checked_when_a_resolver_exists() {
    // A public NAME whose address is private is refused (the resolved-address gate).
    let posture = GatePosture {
        resolver: Resolver::fixed(&[("public.test", &[ip("127.0.0.1")])]),
        ..offline_posture()
    };
    let gate = make_gate(GateMode::Url, "screenshot", posture);

    assert_eq!(
        gate.decide("https://public.test/x").await,
        GateDecision::Abort(
            "the name resolves to a private or loopback address, which screenshot refuses unless the host is in `allowedHosts`"
                .to_string()
        )
    );

    // A public address continues.
    let posture = GatePosture {
        resolver: Resolver::fixed(&[("public.test", &[ip("93.184.216.34")])]),
        ..offline_posture()
    };
    let gate = make_gate(GateMode::Url, "screenshot", posture);
    assert_eq!(
        gate.decide("https://public.test/x").await,
        GateDecision::Continue
    );

    // No resolver at all: fail-open (the embedded-runtime divergence, documented).
    let gate = make_gate(GateMode::Url, "screenshot", offline_posture());
    assert_eq!(
        gate.decide("https://example.com/x").await,
        GateDecision::Continue
    );
}

#[tokio::test]
async fn file_sources_need_file_mode_and_a_grant() {
    let fixture = Fixture::new("file-gate");
    let inside = fixture.write("page/a.html", "<html><body>a</body></html>");
    let directory = inside.parent().expect("a parent").to_path_buf();

    // URL mode refuses every `file:` request.
    let gate = make_gate(GateMode::Url, "screenshot", offline_posture());
    let url = file_url_of(&inside);

    assert_eq!(
        gate.decide(&url).await,
        GateDecision::Abort("the request scheme is not allowed for a screenshot".to_string())
    );

    // File mode with the grant: the document itself continues.
    let gate = make_gate(
        GateMode::File {
            directory: directory.clone(),
        },
        "screenshot",
        offline_posture(),
    );
    assert_eq!(gate.decide(&url).await, GateDecision::Continue);

    // A sibling directory is outside the grant.
    let outside = fixture.write("other/b.css", "body{}");
    let outside_url = file_url_of(&outside);

    assert_eq!(
        gate.decide(&outside_url).await,
        GateDecision::Abort("a file: request left the captured file's own directory".to_string())
    );

    // A percent-encoding that disagrees with the prefix spelling fails CLOSED (the lexical
    // arm): `.../page%2Fa.html` never starts with `.../page/`.
    let encoded = format!(
        "{}%2Fa.html",
        directory_to_file_url(&directory).trim_end_matches('/')
    );
    assert_eq!(
        gate.decide(&encoded).await,
        GateDecision::Abort("a file: request left the captured file's own directory".to_string())
    );

    // THE SYMLINK ESCAPE (the realpath arm): an in-grant symlink pointing outside is
    // refused; an in-grant symlink pointing inside continues.
    use std::os::unix::fs::symlink;

    // ABSOLUTE symlink targets: a relative target resolves from the LINK's directory, not
    // the test's cwd.
    let fixture_real = std::fs::canonicalize(fixture.path()).expect("the real fixture");

    let link_outside = directory.join("link.css");
    let _ = std::fs::remove_file(&link_outside);
    symlink(fixture_real.join("other/b.css"), &link_outside).expect("the symlink must exist");

    let link_inside = directory.join("inner.css");
    let _ = std::fs::remove_file(&link_inside);
    fixture.write("page/b.css", "body{}");
    symlink(fixture_real.join("page/b.css"), &link_inside).expect("the symlink must exist");

    // Re-grant (the boundary is resolved once per gate): fresh gates for the fresh files.
    let gate = make_gate(
        GateMode::File {
            directory: directory.clone(),
        },
        "screenshot",
        offline_posture(),
    );

    // Keep the final symlink component in the requested URL so the REALPATH arm, rather than the
    // canonical source-URL prefix arm, proves that an outside target remains refused.
    let raw_link_url = |name: &str| format!("file://{}/page/{name}", fixture_real.display());
    assert_eq!(
        gate.decide(&raw_link_url("link.css")).await,
        GateDecision::Abort("a file: request left the captured file's own directory".to_string())
    );
    assert_eq!(
        gate.decide(&raw_link_url("inner.css")).await,
        GateDecision::Continue
    );

    // The `browser` label words the file-scope rule differently (TS `fileScopeReason`).
    let gate = make_gate(
        GateMode::File {
            directory: directory.clone(),
        },
        "browser",
        offline_posture(),
    );
    assert_eq!(
        gate.decide(&file_url_of(&outside)).await,
        GateDecision::Abort("a file: request left the active file's own directory".to_string())
    );
}

#[tokio::test]
async fn existing_dot_segments_share_one_canonical_file_grant() {
    let fixture = Fixture::new("file-dotted-gate");
    let page = fixture.write("page/a.html", "<html><body>a</body></html>");
    let outside = fixture.write("other/outside.html", "<html><body>outside</body></html>");
    let dotted_directory = fixture.path().join("page/../page");
    let dotted_page = dotted_directory.join("a.html");
    let canonical_page = std::fs::canonicalize(&page).expect("canonical source");
    let canonical_directory = canonical_page.parent().expect("source parent");

    // Chromium removes `..` before Fetch reports a request; production must issue the same URL and
    // grant prefix instead of rejecting the source as though it were in a sibling directory.
    assert_eq!(file_url_of(&dotted_page), file_url_of(&canonical_page));
    assert_eq!(
        directory_to_file_url(&dotted_directory),
        directory_to_file_url(canonical_directory)
    );

    let gate = make_gate(
        GateMode::File {
            directory: dotted_directory,
        },
        "browser",
        offline_posture(),
    );
    assert_eq!(
        gate.decide(&file_url_of(&dotted_page)).await,
        GateDecision::Continue
    );

    // Canonicalization does not broaden the grant: a dotted path resolving outside is still refused.
    let dotted_outside = fixture.path().join("page/../other/outside.html");
    assert_eq!(file_url_of(&dotted_outside), file_url_of(&outside));
    assert_eq!(
        gate.decide(&file_url_of(&dotted_outside)).await,
        GateDecision::Abort("a file: request left the active file's own directory".to_string())
    );

    // A missing dotted source retains the original not-found preflight error.
    let missing = fixture.path().join("page/../page/missing.html");
    assert_eq!(
        assert_file_source_readable("browser", &missing)
            .expect_err("missing source must fail")
            .to_string(),
        format!("browser \"file\" does not exist: {}", missing.display())
    );
}

#[tokio::test]
async fn file_verdicts_are_cached_per_gate() {
    let fixture = Fixture::new("file-cache");
    let page = fixture.write("page/a.html", "<html></html>");
    let directory = page.parent().expect("a parent").to_path_buf();

    let gate = make_gate(
        GateMode::File {
            directory: directory.clone(),
        },
        "screenshot",
        offline_posture(),
    );

    // The same URL twice: the second answer comes from the cache (identical verdict).
    let url = file_url_of(&page);
    assert_eq!(gate.decide(&url).await, GateDecision::Continue);
    assert_eq!(gate.decide(&url).await, GateDecision::Continue);
}

#[test]
fn the_host_allowlist_rules_are_exact() {
    // `*.suffix` matches CHILDREN ONLY — the apex must be listed separately.
    assert!(host_allowed(
        "dev.example.com",
        &["*.example.com".to_string()]
    ));
    assert!(host_allowed(
        "a.b.example.com",
        &["*.example.com".to_string()]
    ));
    assert!(!host_allowed("example.com", &["*.example.com".to_string()]));

    // A leading-dot entry DOES take the apex (the DNS idiom).
    assert!(host_allowed("example.com", &[".example.com".to_string()]));
    assert!(host_allowed(
        "dev.example.com",
        &[".example.com".to_string()]
    ));

    // Exact, case-insensitive, bracket- and trailing-dot-normalised.
    assert!(host_allowed("Example.COM", &["example.com".to_string()]));
    assert!(host_allowed("example.com.", &["example.com".to_string()]));
    assert!(host_allowed("[::1]", &["::1".to_string()]));

    // Empty list, empty host, blank entries.
    assert!(!host_allowed("example.com", &[]));
    assert!(!host_allowed("", &["example.com".to_string()]));
    assert!(!host_allowed("example.com", &["  ".to_string()]));
}

#[test]
fn path_containment_is_path_aware() {
    let directory = Path::new("/srv/pages");

    assert!(is_path_inside(directory, Path::new("/srv/pages")));
    assert!(is_path_inside(directory, Path::new("/srv/pages/a/b.css")));
    assert!(!is_path_inside(directory, Path::new("/srv/pagesx/a.css")));
    assert!(!is_path_inside(directory, Path::new("/srv/other")));
    assert!(!is_path_inside(directory, Path::new("/other/pages")));
}

#[test]
fn the_top_level_url_posture_shapes_and_gates() {
    // The normalized shape: absolute http(s), no userinfo, <= 2048 characters.
    assert_eq!(
        normalize_page_url("http://example.com/a?b=c").as_deref(),
        Some("http://example.com/a?b=c")
    );
    assert_eq!(normalize_page_url("ftp://example.com/"), None);
    assert_eq!(normalize_page_url("http://user:pass@example.com/"), None);
    assert_eq!(normalize_page_url(""), None);
    assert_eq!(normalize_page_url(&"http://example.com/".repeat(300)), None);

    // gate_page_url: the private refusal, the allowed-host pass, the shape refusal.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");

    runtime.block_on(async {
        let error = gate_page_url("http://localhost:8800/v1", "browser", &offline_posture())
            .await
            .expect_err("must refuse");

        assert_eq!(
            error.to_string(),
            "browser refuses a private or loopback URL; allow the host with the harness `browser.allowedHosts` option."
        );

        let posture = GatePosture {
            allowed_hosts: vec!["localhost".to_string()],
            ..offline_posture()
        };
        assert_eq!(
            gate_page_url("http://localhost:8800/v1", "browser", &posture).await.ok(),
            Some("http://localhost:8800/v1".to_string())
        );

        let error = gate_page_url("ftp://example.com/", "screenshot", &offline_posture())
            .await
            .expect_err("must refuse");

        assert_eq!(
            error.to_string(),
            "screenshot \"url\" must be an absolute http(s) URL without credentials."
        );
    });
}

// ---------------------------------------------------------------------------
// The file source policy and the URL spellings
// ---------------------------------------------------------------------------

#[test]
fn the_file_extension_policy_is_the_documented_set() {
    for extension in ["html", "htm", "xhtml", "svg"] {
        assert!(
            file_source_within(&format!("page.{extension}")).is_ok(),
            "{extension}"
        );
    }

    assert!(file_source_within("page.HTML").is_ok());
    assert!(file_source_within("page.txt").is_err());
    assert!(file_source_within("page").is_err());

    // NUL is refused before anything else reads the string.
    let error = file_source_within("page\0.html").expect_err("must refuse");
    assert_eq!(error, "browser \"file\" contains a NUL byte: page\0.html");
}

#[test]
fn the_bounds_are_the_tool_schema_ones() {
    assert!(
        viewport_within(&ViewportSpec {
            width: 320,
            height: 240,
            device_scale_factor: 1.0
        })
        .is_ok()
    );
    assert!(
        viewport_within(&ViewportSpec {
            width: 4096,
            height: 4096,
            device_scale_factor: 3.0
        })
        .is_ok()
    );
    assert_eq!(
        viewport_within(&ViewportSpec {
            width: 319,
            height: 720,
            device_scale_factor: 1.0
        })
        .unwrap_err(),
        "viewport width must be between 320 and 4096."
    );
    assert_eq!(
        viewport_within(&ViewportSpec {
            width: 1280,
            height: 239,
            device_scale_factor: 1.0
        })
        .unwrap_err(),
        "viewport height must be between 240 and 4096."
    );
    assert_eq!(
        viewport_within(&ViewportSpec {
            width: 1280,
            height: 720,
            device_scale_factor: 0.5
        })
        .unwrap_err(),
        "viewport deviceScaleFactor must be between 1 and 3."
    );

    assert!(timeout_within(1000).is_ok());
    assert!(timeout_within(120_000).is_ok());
    assert_eq!(
        timeout_within(999).unwrap_err(),
        "timeoutMs must be between 1000 and 120000."
    );
    assert_eq!(
        timeout_within(120_001).unwrap_err(),
        "timeoutMs must be between 1000 and 120000."
    );
}

#[test]
fn the_file_url_spellings_are_exact() {
    assert_eq!(
        directory_to_file_url(Path::new("/srv/pages")),
        "file:///srv/pages/"
    );
    assert_eq!(
        directory_to_file_url(Path::new("/srv/my pages")),
        "file:///srv/my%20pages/"
    );
    assert_eq!(
        file_url_of(Path::new("/tmp/x/a.html")),
        "file:///tmp/x/a.html"
    );
    assert_eq!(percent_decode("a%20b"), Some("a b".to_string()));
    assert_eq!(percent_decode("%2F"), Some("/".to_string()));
    assert_eq!(percent_decode("%zz"), None);
    assert_eq!(percent_decode("%2"), None);
}

fn percent_decode(value: &str) -> Option<String> {
    typecrate_harness::tools::browser::capture::percent_decode_path(value)
}

// ---------------------------------------------------------------------------
// The `<base>` injection
// ---------------------------------------------------------------------------

#[test]
fn base_detection_is_lexical_and_tag_boundaried() {
    assert!(has_base_href("<base href=\"x\">"));
    assert!(has_base_href("<base>"));
    assert!(has_base_href("<BASE href=\"x\">"));
    assert!(has_base_href("<base />"));
    // `<baseline>` is NOT a base element.
    assert!(!has_base_href("<baseline>x</baseline>"));
    assert!(!has_base_href("<html><body>no base here</body></html>"));
}

#[test]
fn base_injection_lands_first_in_head_then_html_then_front() {
    // Into `<head>`, after its opening tag.
    assert_eq!(
        inject_base_href(
            "<html><head><title>t</title></head><body>b</body></html>",
            "http://x.test/"
        ),
        "<html><head><base href=\"http://x.test/\"><title>t</title></head><body>b</body></html>"
    );

    // An attribute-bearing `<head>` lands after the WHOLE opening tag.
    assert_eq!(
        inject_base_href(
            "<html><head lang=\"x\"><p>p</p></head></html>",
            "http://x.test/"
        ),
        "<html><head lang=\"x\"><base href=\"http://x.test/\"><p>p</p></head></html>"
    );

    // No `<head>`: right after `<html ...>` (the "before head" insertion mode).
    assert_eq!(
        inject_base_href("<html><body>b</body></html>", "http://x.test/"),
        "<html><base href=\"http://x.test/\"><body>b</body></html>"
    );

    // A fragment with no document element: at the very front.
    assert_eq!(
        inject_base_href("<p>p</p>", "http://x.test/"),
        "<base href=\"http://x.test/\"><p>p</p>"
    );

    // The document's OWN base wins, untouched.
    assert_eq!(
        inject_base_href(
            "<html><head><base href=\"y\"></head></html>",
            "http://x.test/"
        ),
        "<html><head><base href=\"y\"></head></html>"
    );

    // The href is attribute-escaped: a `"` cannot close the attribute.
    assert_eq!(
        inject_base_href("<p>p</p>", "http://x.test/\"onerror=\"alert(1)"),
        "<base href=\"http://x.test/&quot;onerror=&quot;alert(1)\"><p>p</p>"
    );
}

// ---------------------------------------------------------------------------
// The capture pool's concurrency math
// ---------------------------------------------------------------------------

fn stub_options() -> BrowserOptions {
    BrowserOptions {
        executable: None,
        endpoint: None,
        headless: true,
        no_sandbox: false,
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: DEFAULT_BROWSER_MAX_TILES,
        timeout_ms: DEFAULT_BROWSER_TIMEOUT_MS,
        max_concurrency: DEFAULT_BROWSER_MAX_CONCURRENCY,
        max_instances: DEFAULT_BROWSER_MAX_INSTANCES,
    }
}

#[test]
fn the_launch_key_is_the_whole_identity() {
    assert_eq!(launch_key(None, None, true), "||true");
    assert_eq!(launch_key(None, None, false), "||false");
    assert_eq!(
        launch_key(Some("ws://x:9222"), None, true),
        "ws://x:9222||true"
    );
    assert_eq!(
        launch_key(None, Some("/usr/bin/chromium"), true),
        "|/usr/bin/chromium|true"
    );
    // Endpoint and executable are different browsers even with the same spelling.
    assert_ne!(
        launch_key(Some("ws://x:9222"), None, true),
        launch_key(None, Some("ws://x:9222"), true)
    );
}

#[tokio::test]
async fn the_pool_caps_concurrency_and_queues_the_rest() {
    let launches = Arc::new(AtomicUsize::new(0));
    let pool: CapturePool<StubBrowser> = CapturePool::new(PoolConfig {
        max_concurrency: 2,
        idle_timeout: Duration::ZERO,
    });

    let launch = {
        let launches = Arc::clone(&launches);

        move || {
            let launches = Arc::clone(&launches);

            done(Ok(Arc::new({
                launches.fetch_add(1, Ordering::SeqCst);

                StubBrowser::default()
            })))
        }
    };

    // Two acquires fill the cap and share ONE launch (single flight).
    let first = pool.acquire("key", &launch).await.expect("must acquire");
    let second = pool.acquire("key", &launch).await.expect("must acquire");

    assert_eq!(launches.load(Ordering::SeqCst), 1);
    assert_eq!(pool.size(), 1);

    // The third waits: the cap is 2. It runs as a DETACHED task — a timed-out future drops
    // its queued receiver, and the pool keeps the queue position (the TS behaviour).
    let pool = Arc::new(pool);

    let third = tokio::spawn({
        let launches = Arc::clone(&launches);
        let pool = Arc::clone(&pool);

        async move {
            let launch = move || {
                let launches = Arc::clone(&launches);

                done(Ok(Arc::new({
                    launches.fetch_add(1, Ordering::SeqCst);

                    StubBrowser::default()
                })))
            };

            pool.acquire("key", &launch)
                .await
                .map(|lease| Arc::clone(&lease.browser))
        }
    });

    // Still queued after 80 ms: the cap is 2.
    let queued = tokio::time::timeout(Duration::from_millis(80), async {
        tokio::time::sleep(Duration::from_millis(80)).await;
        third.is_finished()
    })
    .await
    .expect("the probe must run");
    assert!(!queued, "the third acquire must queue behind the cap");

    // Releasing a slot lets the queued acquirer through.
    drop(first);
    let browser = tokio::time::timeout(Duration::from_millis(500), third)
        .await
        .expect("the queued acquire must run")
        .expect("the task must not panic");

    assert_eq!(
        launches.load(Ordering::SeqCst),
        1,
        "the queued acquire joins the one launch"
    );
    drop(second);
    drop(browser);
}

#[tokio::test]
async fn launch_failures_are_not_memoised() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let pool: CapturePool<StubBrowser> = CapturePool::new(PoolConfig {
        max_concurrency: 1,
        idle_timeout: Duration::ZERO,
    });

    let launch = {
        let attempts = Arc::clone(&attempts);

        move || {
            let attempts = Arc::clone(&attempts);

            done(if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(EngineError::new("chromium is not installed"))
            } else {
                Ok(Arc::new(StubBrowser::default()))
            })
        }
    };

    let error = pool
        .acquire("key", &launch)
        .await
        .expect_err("the first launch must fail");
    assert_eq!(error.to_string(), "chromium is not installed");

    // A host that starts Chromium between the two calls succeeds on the second.
    let lease = pool
        .acquire("key", &launch)
        .await
        .expect("the retry must succeed");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    drop(lease);
}

#[tokio::test]
async fn idle_close_reaps_the_entry_and_close_all_reaps_everything() {
    let pool: CapturePool<StubBrowser> = CapturePool::new(PoolConfig {
        max_concurrency: 1,
        idle_timeout: Duration::from_millis(30),
    });

    let launch = || done(Ok(Arc::new(StubBrowser::default())));

    let lease = pool.acquire("a", &launch).await.expect("must acquire");
    assert_eq!(pool.size(), 1);

    drop(lease);

    // The idle close reaps the entry once the timeout passes with nothing active.
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(pool.size(), 0, "the idle entry must be reaped");

    // Two keys, then `close_all` reaps both.
    let first = pool.acquire("a", &launch).await.expect("must acquire");
    let second = pool.acquire("b", &launch).await.expect("must acquire");
    assert_eq!(pool.size(), 2);

    pool.close_all().await;
    assert_eq!(pool.size(), 0);

    drop(first);
    drop(second);
}

#[tokio::test]
async fn the_close_race_fails_a_launch_that_resolved_during_shutdown() {
    let pool: CapturePool<StubBrowser> = CapturePool::new(PoolConfig {
        max_concurrency: 1,
        idle_timeout: Duration::ZERO,
    });

    // A launch that resolves only AFTER `close_all` began: the entry is closed mid-launch,
    // so the launch side closes the browser it just made and fails the acquire.
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let rx = Mutex::new(Some(rx));

    let launch = move || {
        let rx = rx.lock().expect("receiver").take().expect("taken once");

        async move {
            let _ = rx.await;

            Ok(Arc::new(StubBrowser::default()))
        }
        .boxed()
    };

    let pool = Arc::new(pool);

    let acquiring = tokio::spawn({
        let launch = launch;
        let pool = Arc::clone(&pool);

        async move {
            pool.acquire("key", &launch)
                .await
                .map(|lease| Arc::clone(&lease.browser))
        }
    });

    // Give the acquire a moment to enter the launch, then shut the pool down.
    tokio::time::sleep(Duration::from_millis(30)).await;
    pool.close_all().await;
    let _ = tx.send(());

    let outcome = tokio::time::timeout(Duration::from_millis(500), acquiring)
        .await
        .expect("the acquire must settle")
        .expect("the task must not panic");

    assert!(
        outcome.is_err(),
        "the closing pool must fail the late launch"
    );
    assert_eq!(
        outcome.unwrap_err().to_string(),
        "screenshot is closing; retry the capture."
    );
}

// ---------------------------------------------------------------------------
// The instance registry
// ---------------------------------------------------------------------------

fn make_registry(
    launcher: Arc<StubLauncher>,
    max_instances: usize,
) -> BrowserRegistry<StubLauncher> {
    BrowserRegistry::new_legacy(launcher, offline_posture(), max_instances)
}

fn request() -> InstanceRequest {
    InstanceRequest::default()
}

#[tokio::test]
async fn ids_are_uuid_v4_and_never_reused() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new(Arc::clone(&launcher), offline_posture(), 4);

    let first = registry.start(request()).await.expect("must start");
    assert_eq!(registry.kill(&first.id).await.expect("must kill"), first.id);
    let second = registry.start(request()).await.expect("must start");

    // A restored harness is a NEW registry and cannot resurrect an earlier random id.
    let restored = BrowserRegistry::new(Arc::new(StubLauncher::default()), offline_posture(), 4);
    let fresh = restored.start(request()).await.expect("must start");

    for id in [&first.id, &second.id, &fresh.id] {
        let suffix = id.strip_prefix("browser-").expect("the browser prefix");
        let parsed = uuid::Uuid::parse_str(suffix).expect("the id suffix is a UUID");
        assert_eq!(parsed.get_version_num(), 4);
        assert_eq!(parsed.to_string(), suffix);
    }
    assert_ne!(first.id, second.id);
    assert_ne!(first.id, fresh.id);
    assert_ne!(second.id, fresh.id);
}

#[tokio::test]
async fn the_cap_counts_live_instances_and_refuses_the_overflow() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(launcher, 2);

    registry.start(request()).await.expect("must start");
    registry.start(request()).await.expect("must start");

    let error = registry.start(request()).await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser keeps at most 2 live instances; kill one with action \"kill\" or action \"killAll\" before starting another."
    );

    // After a kill, the cap admits one more.
    assert_eq!(registry.list().await.len(), 2);
    registry.kill("browser-1").await.expect("must kill");
    registry.start(request()).await.expect("must start");
}

#[tokio::test]
async fn start_takes_zero_or_one_source_and_gates_the_url() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);

    // No source: about:blank, no URL gate.
    let blank = registry.start(request()).await.expect("must start");
    assert_eq!(blank.url, "about:blank");
    assert_eq!(blank.title, "");

    // url + html: refused.
    let mut both = request();
    both.url = Some("http://example.com/".to_string());
    both.html = Some(("<p>p</p>".to_string(), None));
    let error = registry.start(both).await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser action \"start\" accepts either a \"url\" or a local page source, not both."
    );

    // A public URL passes the offline posture and reaches the launcher.
    let mut with_url = request();
    with_url.url = Some("http://example.com/page".to_string());
    let started = registry.start(with_url).await.expect("must start");
    assert_eq!(started.id, "browser-2");

    let spec = launcher
        .last_spec
        .lock()
        .expect("spec")
        .clone()
        .expect("a spec");
    assert_eq!(spec.url.as_deref(), Some("http://example.com/page"));

    // A private URL is refused BEFORE any browser is paid for.
    let mut private = request();
    private.url = Some("http://localhost:8800/".to_string());
    let error = registry.start(private).await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser refuses a private or loopback URL; allow the host with the harness `browser.allowedHosts` option."
    );
}

#[tokio::test]
async fn start_validates_the_local_source_policy_before_launching() {
    let fixture = Fixture::new("source-policy");
    let good = fixture.write("page/a.html", "<html></html>");

    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);

    // A readable .html file starts.
    let mut source = request();
    source.file = Some(good.clone());
    let started = registry.start(source).await.expect("must start");
    assert_eq!(started.id, "browser-1");

    // A refused extension never launches.
    let mut bad_extension = request();
    bad_extension.file = Some(fixture.write("page/b.txt", "text"));
    let error = registry
        .start(bad_extension)
        .await
        .expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        format!(
            "browser \"file\" must end in .html, .htm, .xhtml, or .svg: {}",
            fixture.path().join("page/b.txt").display()
        )
    );

    // A missing file never launches.
    let mut missing = request();
    missing.file = Some(fixture.path().join("page/missing.html"));
    let error = registry.start(missing).await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        format!(
            "browser \"file\" does not exist: {}",
            fixture.path().join("page/missing.html").display()
        )
    );

    // A NUL is refused.
    let mut nul = request();
    nul.file = Some(PathBuf::from("page\0.html"));
    let error = registry.start(nul).await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser \"file\" contains a NUL byte: page\0.html"
    );

    // Only the good start launched.
    assert_eq!(launcher.launches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn navigate_takes_exactly_one_source() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);

    registry.start(request()).await.expect("must start");

    // None: refused with the "needs exactly one" sentence.
    let error = registry
        .navigate("browser-1", request())
        .await
        .expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser action \"navigate\" needs exactly one page source: \"url\", \"html\", or \"file\"."
    );

    // Two: refused with the "only one" sentence.
    let mut two = request();
    two.url = Some("http://example.com/a".to_string());
    two.html = Some(("<p>p</p>".to_string(), None));
    let error = registry
        .navigate("browser-1", two)
        .await
        .expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser action \"navigate\" accepts only one page source: pass one of \"url\", \"html\", or \"file\"."
    );

    // One: the handle moves.
    let mut one = request();
    one.url = Some("http://example.com/b".to_string());
    let summary = registry
        .navigate("browser-1", one.clone())
        .await
        .expect("must navigate");
    assert_eq!(summary.id, "browser-1");
    assert_eq!(summary.url, "http://example.com/b");

    // An unknown id is a FAILURE, not a no-op.
    let error = registry
        .navigate("browser-9", one)
        .await
        .expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser has no live instance \"browser-9\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

#[tokio::test]
async fn list_is_insertion_ordered_and_titles_are_capped() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);

    registry.start(request()).await.expect("must start");
    registry.start(request()).await.expect("must start");

    // The second handle's title is 250 characters; the report caps at 200 + ellipsis.
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    *handle.title.lock().expect("title") = "t".repeat(250);

    let summaries = registry.list().await;
    assert_eq!(summaries.len(), 2);
    assert_eq!(summaries[0].id, "browser-1");
    assert_eq!(summaries[1].id, "browser-2");
    assert_eq!(summaries[1].title.chars().count(), 201);
    assert!(summaries[1].title.ends_with('…'));
    assert!(summaries.iter().all(|summary| summary.started_at > 0));
}

#[tokio::test]
async fn kill_kill_all_and_dispose_follow_the_documented_semantics() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);

    registry.start(request()).await.expect("must start");
    registry.start(request()).await.expect("must start");

    // killAll closes everything and reports the ids in order.
    assert_eq!(registry.kill_all().await, vec!["browser-1", "browser-2"]);
    assert_eq!(registry.list().await.len(), 0);

    // An unknown kill is a failure.
    let error = registry.kill("browser-7").await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser has no live instance \"browser-7\"; action \"start\" opens one, action \"list\" reports the live ids."
    );

    // dispose refuses future starts.
    registry.dispose().await;
    let error = registry.start(request()).await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser cannot start an instance: this harness is disposed, and a disposed harness does not re-spawn browsers."
    );
}

#[tokio::test]
async fn a_disconnected_chromium_evicts_its_entry() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);

    registry.start(request()).await.expect("must start");

    // The registry installed a disconnect listener; firing it evicts the entry, so the
    // next call reports the unknown-id sentence naming that id.
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    handle.disconnect();

    assert_eq!(registry.list().await.len(), 0);

    let error = registry.kill("browser-1").await.expect_err("must refuse");
    assert_eq!(
        error.to_string(),
        "browser has no live instance \"browser-1\"; action \"start\" opens one, action \"list\" reports the live ids."
    );
}

// ---------------------------------------------------------------------------
// The actionability pieces
// ---------------------------------------------------------------------------

#[test]
fn classification_reads_the_predicate_script_answers() {
    assert_eq!(
        classify_actionability(&serde_json::json!({ "status": "absent" })),
        classify_actionability(&serde_json::json!({ "status": "absent" }))
    );

    assert_eq!(
        classify_actionability(&serde_json::json!({ "status": "multiple", "count": 3 })),
        ActionabilityStatus::Multiple { count: Some(3) }
    );
    assert_eq!(
        classify_actionability(&serde_json::json!({ "status": "ready", "x": 12.5, "y": 40.0 })),
        ActionabilityStatus::Ready { x: 12.5, y: 40.0 }
    );
    assert_eq!(
        classify_actionability(
            &serde_json::json!({ "status": "waiting", "reason": "not-visible" })
        ),
        ActionabilityStatus::Waiting {
            reason: "not-visible".to_string()
        }
    );

    // The script embeds the selector as a JSON literal (quotes cannot lie about the end).
    let script = actionability_script("p[data-x=\"1\"]");
    assert!(
        script.contains("document.querySelectorAll(\"p[data-x=\\\"1\\\"]\")"),
        "{script}"
    );
    assert!(script.contains("elementFromPoint"), "{script}");
}

#[test]
fn the_interaction_sentences_are_the_ts_ones() {
    assert_eq!(
        strict_mode_sentence("userClick", "#p", "browser-1", Some(3)),
        "userClick \"#p\" matched 3 elements in browser-1; use a more specific selector."
    );
    assert_eq!(
        strict_mode_sentence("userType", "#p", "browser-2", None),
        "userType \"#p\" matched more than one element in browser-2; use a more specific selector."
    );
    assert_eq!(
        actionability_timeout_sentence("userClick", "#p", "browser-1", 30_000, None, false),
        "userClick timed out after 30000 ms waiting for \"#p\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );
}

#[tokio::test]
async fn polling_walks_absent_to_ready_and_reports_the_deadline() {
    // absent, absent, ready at (10, 20).
    let answers: Vec<serde_json::Value> = vec![
        serde_json::json!({ "status": "absent" }),
        serde_json::json!({ "status": "absent" }),
        serde_json::json!({ "status": "ready", "x": 10.0, "y": 20.0 }),
    ];

    let cursor = Arc::new(AtomicUsize::new(0));

    let point = poll_actionability(
        {
            let answers = answers.clone();
            let cursor = Arc::clone(&cursor);

            move |_script: String| {
                let index = cursor.fetch_add(1, Ordering::SeqCst);

                done(Ok(answers[index.min(answers.len() - 1)].clone()))
            }
        },
        "#p",
        2_000,
    )
    .await
    .expect("must become actionable");

    assert_eq!(point, (10.0, 20.0));
    assert_eq!(cursor.load(Ordering::SeqCst), 3);

    // A strict-mode violation is immediate — polling cannot fix it.
    let error = poll_actionability(
        |_script: String| done(Ok(serde_json::json!({ "status": "multiple", "count": 2 }))),
        "#p",
        2_000,
    )
    .await
    .expect_err("must report the violation");

    assert_eq!(error, ActionabilityFailure::Multiple { count: Some(2) });

    // An always-absent selector hits the deadline.
    let error = poll_actionability(
        |_script: String| done(Ok(serde_json::json!({ "status": "absent" }))),
        "#p",
        120,
    )
    .await
    .expect_err("must time out");

    assert_eq!(
        error,
        ActionabilityFailure::TimedOut {
            timeout_ms: 120,
            last: None,
            absent: true,
        }
    );
}

/// Drive the poll with a finite canned trace; the final answer repeats until Ready or the
/// deadline. Every assertion below therefore starts from an exact, deterministic trace.
async fn canned_poll(
    answers: Vec<serde_json::Value>,
    timeout_ms: u64,
) -> Result<(f64, f64), ActionabilityFailure> {
    let cursor = Arc::new(AtomicUsize::new(0));

    poll_actionability(
        move |_script: String| {
            let index = cursor.fetch_add(1, Ordering::SeqCst);

            done(Ok(answers[index.min(answers.len() - 1)].clone()))
        },
        "#p",
        timeout_ms,
    )
    .await
}

async fn canned_sentence(tool: &str, selector: &str, answers: Vec<serde_json::Value>) -> String {
    let failure = canned_poll(answers, 120)
        .await
        .expect_err("the canned trace must time out");

    match failure {
        ActionabilityFailure::TimedOut {
            timeout_ms,
            last,
            absent,
        } => actionability_timeout_sentence(
            tool,
            selector,
            "browser-1",
            timeout_ms,
            last.as_deref(),
            absent,
        ),
        other => panic!("expected a timeout, got {other:?}"),
    }
}

#[test]
fn frame_selector_grammar_splits_only_real_combinators() {
    assert_eq!(
        frame_selector_segments("#fr >> #fbtn"),
        vec!["#fr".to_string(), "#fbtn".to_string()]
    );
    assert_eq!(
        frame_selector_segments("#outer>>#inner >> #button"),
        vec![
            "#outer".to_string(),
            "#inner".to_string(),
            "#button".to_string(),
        ]
    );
    assert_eq!(
        frame_selector_segments("[data-x=\">>\"] >> #button"),
        vec!["[data-x=\">>\"]".to_string(), "#button".to_string()]
    );
    assert_eq!(
        frame_selector_segments("[data-x='a\\\' >> b']"),
        vec!["[data-x='a\\\' >> b']".to_string()]
    );
}

#[test]
fn actionability_and_focus_scripts_carry_scroll_and_frame_geometry() {
    let script = actionability_script("#fr >> #fbtn");

    assert!(
        script.contains("document.querySelectorAll(\"#fr\")"),
        "{script}"
    );
    assert!(script.contains("el.contentDocument"), "{script}");
    assert!(script.contains("el.clientLeft"), "{script}");
    assert!(script.contains("el.clientTop"), "{script}");
    assert!(
        script.contains("scrollIntoView({ block: 'center', inline: 'nearest' })"),
        "{script}"
    );
    assert!(script.contains("reason: 'scrolled'"), "{script}");
    assert!(
        script.contains("const x = resolved.offsetX + localX;"),
        "{script}"
    );
    assert!(
        script.contains("CDP expects MAIN-frame VIEWPORT coordinates"),
        "{script}"
    );

    let focus = actionability_focus_script("#fr >> #field");
    assert!(
        focus.contains("resolved.el.focus({ preventScroll: true })"),
        "{focus}"
    );
}

#[tokio::test]
async fn a_scrolled_poll_remeasures_to_ready() {
    let point = canned_poll(
        vec![
            serde_json::json!({ "status": "waiting", "reason": "scrolled" }),
            serde_json::json!({ "status": "ready", "x": 20.0, "y": 30.0 }),
        ],
        2_000,
    )
    .await
    .expect("the next poll must measure the scrolled element");

    assert_eq!(point, (20.0, 30.0));
}

#[tokio::test]
async fn timeout_preserves_the_last_reason_after_a_transient_absence() {
    let error = canned_poll(
        vec![
            serde_json::json!({ "status": "waiting", "reason": "not-hit-target" }),
            serde_json::json!({ "status": "absent" }),
        ],
        120,
    )
    .await
    .expect_err("the canned trace must time out");

    assert_eq!(
        error,
        ActionabilityFailure::TimedOut {
            timeout_ms: 120,
            last: Some("not-hit-target".into()),
            absent: false,
        }
    );
}

#[tokio::test]
async fn evaluator_failures_do_not_invent_an_absent_match() {
    let error = poll_actionability(
        |_script: String| done(Err("execution context destroyed".to_string())),
        "#p",
        120,
    )
    .await
    .expect_err("the evaluator never succeeded");

    assert_eq!(
        error,
        ActionabilityFailure::TimedOut {
            timeout_ms: 120,
            last: None,
            absent: false,
        }
    );
    assert_eq!(
        actionability_timeout_sentence(
            "userClick",
            "#p",
            "browser-1",
            120,
            error_last(&error),
            false,
        ),
        "userClick timed out after 120 ms waiting for \"#p\" in browser-1; raise \"timeoutMs\" or check the selector and the element's state."
    );
}

/// Borrow the retained reason without consuming the failure used by the adjacent assertion.
fn error_last(error: &ActionabilityFailure) -> Option<&str> {
    match error {
        ActionabilityFailure::TimedOut { last, .. } => last.as_deref(),
        other => panic!("expected a timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn a_stalled_evaluate_cannot_overrun_the_poll_deadline() {
    let error = tokio::time::timeout(
        Duration::from_millis(500),
        poll_actionability(
            |_script: String| std::future::pending::<Result<serde_json::Value, String>>().boxed(),
            "#p",
            20,
        ),
    )
    .await
    .expect("the evaluation must be bounded by the poll deadline")
    .expect_err("the pending evaluation must time out");

    assert_eq!(
        error,
        ActionabilityFailure::TimedOut {
            timeout_ms: 20,
            last: None,
            absent: false,
        }
    );
}

#[tokio::test]
async fn cross_origin_frame_fails_immediately_with_its_own_verdict() {
    let error = canned_poll(
        vec![serde_json::json!({
            "status": "waiting",
            "reason": CROSS_ORIGIN_FRAME_REASON,
        })],
        2_000,
    )
    .await
    .expect_err("a cross-origin frame is unsupported, not a timeout");

    assert_eq!(error, ActionabilityFailure::CrossOriginFrame);
    assert_eq!(
        InteractionFailure::from(error),
        InteractionFailure::CrossOriginFrame
    );
}

#[tokio::test]
async fn cross_origin_frame_carries_a_redacted_bounded_diagnostic() {
    let error = canned_poll(
        vec![serde_json::json!({
            "status": "waiting",
            "reason": CROSS_ORIGIN_FRAME_REASON,
            "frameUrl": "https://user:password@other.test:8443/child.html?token=query-secret#fragment-secret",
        })],
        2_000,
    )
    .await
    .expect_err("a cross-origin frame is unsupported, not a timeout");

    assert_eq!(
        error,
        ActionabilityFailure::CrossOriginFrameWithUrl {
            frame_url: "https://other.test:8443/child.html".to_string(),
        }
    );
    assert_eq!(
        InteractionFailure::from(error),
        InteractionFailure::CrossOriginFrameWithUrl {
            frame_url: "https://other.test:8443/child.html".to_string(),
        }
    );
}

#[tokio::test]
async fn canned_traces_pin_every_specialised_timeout_sentence() {
    assert_eq!(
        canned_sentence(
            "userClick",
            "#missing",
            vec![serde_json::json!({ "status": "absent" })],
        )
        .await,
        "userClick \"#missing\" did not match any element in browser-1 within 120 ms; check the selector, or the element may live in an iframe."
    );
    assert_eq!(
        canned_sentence(
            "userClick",
            "#hidden",
            vec![serde_json::json!({ "status": "waiting", "reason": "not-visible" })],
        )
        .await,
        "userClick \"#hidden\" is not visible in browser-1; it may be hidden behind a tab, a menu, or display:none."
    );
    assert_eq!(
        canned_sentence(
            "userClick",
            "#covered",
            vec![serde_json::json!({ "status": "waiting", "reason": "not-hit-target" })],
        )
        .await,
        "userClick \"#covered\" is covered by another element or outside the viewport in browser-1."
    );
    assert_eq!(
        canned_sentence(
            "userType",
            "#field",
            vec![serde_json::json!({ "status": "waiting", "reason": "disabled" })],
        )
        .await,
        "userType \"#field\" is disabled in browser-1."
    );
    assert_eq!(
        canned_sentence(
            "userClick",
            "#deep",
            vec![serde_json::json!({ "status": "waiting", "reason": "scrolled" })],
        )
        .await,
        "userClick \"#deep\" could not be scrolled into view in browser-1 within 120 ms."
    );
}

#[test]
fn cross_origin_sentence_is_distinct_from_the_generic_timeout() {
    assert_eq!(
        cross_origin_frame_sentence("userClick", "#cross >> #x", "browser-1"),
        "userClick \"#cross >> #x\" in browser-1: cross-origin frame not supported; use a same-origin iframe."
    );
    assert_eq!(
        actionability_timeout_sentence(
            "userClick",
            "#cross >> #x",
            "browser-1",
            30_000,
            Some(CROSS_ORIGIN_FRAME_REASON),
            false,
        ),
        cross_origin_frame_sentence("userClick", "#cross >> #x", "browser-1")
    );
    assert_eq!(
        cross_origin_frame_diagnostic_sentence(
            "userClick",
            "#cross >> #x",
            "browser-1",
            "https://user:password@other.test/child.html?token=query-secret#fragment-secret",
        ),
        "userClick \"#cross >> #x\" in browser-1: cross-origin frame not supported at \"https://other.test/child.html\"; navigate directly to the frame when appropriate, or use a same-origin iframe."
    );
    let long_url = format!(
        "https://other.test/{}?query=secret",
        "x".repeat(CROSS_ORIGIN_FRAME_URL_MAX_BYTES + 100)
    );
    let diagnostic =
        cross_origin_frame_diagnostic_sentence("userClick", "#cross >> #x", "browser-1", &long_url);
    let retained_path = "x".repeat(CROSS_ORIGIN_FRAME_URL_MAX_BYTES - "https://other.test/".len());
    assert_eq!(
        diagnostic,
        format!(
            "userClick \"#cross >> #x\" in browser-1: cross-origin frame not supported at \"https://other.test/{retained_path}\"; navigate directly to the frame when appropriate, or use a same-origin iframe."
        )
    );
}

#[tokio::test]
async fn the_registry_reshapes_cross_origin_without_a_timeout() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);
    registry.start(request()).await.expect("must start");

    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    handle.script_interaction_error(InteractionFailure::CrossOriginFrame);

    let error = registry
        .click(
            "browser-1",
            &ClickSpec {
                selector: "#cross >> #x".to_string(),
                button: MouseButton::Left,
                double_click: false,
                modifiers: Default::default(),
                timeout_ms: 1_000,
            },
        )
        .await
        .expect_err("the frame must be refused");

    assert_eq!(
        error.to_string(),
        "userClick \"#cross >> #x\" in browser-1: cross-origin frame not supported; use a same-origin iframe."
    );

    handle.script_interaction_error(InteractionFailure::CrossOriginFrameWithUrl {
        frame_url: "https://user:password@other.test/child.html?token=query-secret#fragment-secret"
            .to_string(),
    });
    let error = registry
        .click(
            "browser-1",
            &ClickSpec {
                selector: "#cross >> #x".to_string(),
                button: MouseButton::Left,
                double_click: false,
                modifiers: Default::default(),
                timeout_ms: 1_000,
            },
        )
        .await
        .expect_err("the frame must still be refused");
    assert_eq!(
        error.to_string(),
        "userClick \"#cross >> #x\" in browser-1: cross-origin frame not supported at \"https://other.test/child.html\"; navigate directly to the frame when appropriate, or use a same-origin iframe."
    );
}

// ---------------------------------------------------------------------------
// Per-operation dialog, popup, and navigation receipts
// ---------------------------------------------------------------------------

#[test]
fn dialog_policy_and_message_bounds_are_exact() {
    assert_eq!(
        DialogPolicy::parse("dismiss").expect("dismiss policy"),
        DialogPolicy::Dismiss
    );
    assert_eq!(
        DialogPolicy::parse("accept").expect("accept policy"),
        DialogPolicy::Accept
    );
    let prompt = DialogPolicy::parse("prompt:Ada").expect("prompt policy");
    assert_eq!(prompt, DialogPolicy::Prompt("Ada".to_string()));
    assert!(prompt.accepts());
    assert_eq!(prompt.prompt_text(), Some("Ada"));
    assert_eq!(prompt.as_spec_str(), "prompt:Ada");
    assert_eq!(
        DialogPolicy::parse("prompt:").expect("empty prompt response"),
        DialogPolicy::Prompt(String::new())
    );
    assert_eq!(
        DialogPolicy::parse("maybe")
            .expect_err("invalid policy")
            .to_string(),
        "browser dialog policy must be \"dismiss\", \"accept\", or \"prompt:text\"; received \"maybe\"."
    );

    let record = DialogRecord::new("prompt", "x".repeat(250), Some("prompt:Ada".to_string()));
    assert_eq!(record.r#type, "prompt");
    assert_eq!(record.message, "x".repeat(200));
    assert_eq!(record.message.chars().count(), 200);
    assert_eq!(record.responded_with.as_deref(), Some("prompt:Ada"));
}

fn click_spec(selector: &str) -> ClickSpec {
    ClickSpec {
        selector: selector.to_string(),
        button: MouseButton::Left,
        double_click: false,
        modifiers: Default::default(),
        timeout_ms: 1_000,
    }
}

fn reset_stub_counters(handle: &StubHandle) {
    handle.url_reads.store(0, Ordering::SeqCst);
    handle.title_reads.store(0, Ordering::SeqCst);
    handle.navigation_waits.store(0, Ordering::SeqCst);
    handle.reads_while_pending.store(0, Ordering::SeqCst);
}

#[tokio::test]
async fn stub_receipts_carry_dialog_popup_and_document_transition() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);
    registry.start(request()).await.expect("must start");
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    let page1 = "file:///fixtures/page1.html";
    let page2 = "file:///fixtures/page2.html";
    *handle.url.lock().expect("url") = page1.to_string();
    *handle.title.lock().expect("title") = "Probe One".to_string();
    reset_stub_counters(&handle);

    let events = OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "I am a modal dialog",
            Some("dismiss".to_string()),
        )],
        dialog_accepted: vec![
            DialogRecord::new("confirm", "ok?", Some("accept".to_string())),
            DialogRecord::new("prompt", "Name?", Some("prompt:Ada".to_string())),
        ],
        popup_closed: vec![page2.to_string()],
        download_attempts: Vec::new(),
    };
    handle.script_operation_events(events.clone());
    handle.script_document(page2, "Probe Two");
    handle.script_navigation(NavigationState {
        pending: false,
        committed: true,
        url: Some(page2.to_string()),
    });

    let report = registry
        .click_with_dialog("browser-1", &click_spec("#go"), DialogPolicy::Accept)
        .await
        .expect("the click must succeed");
    assert_eq!(report.id, "browser-1");
    assert_eq!(report.url, page2);
    assert_eq!(report.title, "Probe Two");
    assert_eq!(report.previous_url, page1);
    assert_eq!(report.url_changed, Some(true));
    assert!(!report.navigating);
    assert_eq!(report.dialog_dismissed, events.dialog_dismissed);
    assert_eq!(report.dialog_accepted, events.dialog_accepted);
    assert_eq!(report.popup_closed, vec![page2.to_string()]);
    assert_eq!(handle.navigation_waits.load(Ordering::SeqCst), 1);
    assert_eq!(handle.url_reads.load(Ordering::SeqCst), 2);
    assert_eq!(handle.title_reads.load(Ordering::SeqCst), 1);
    assert_eq!(handle.reads_while_pending.load(Ordering::SeqCst), 0);
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Accept
    );

    // A later operation clears both event news and the previous accept policy.
    let _ = handle.events_during.lock().expect("events").take();
    let _ = handle.navigation_during.lock().expect("navigation").take();
    let _ = handle.url_during.lock().expect("url").take();
    let _ = handle.title_during.lock().expect("title").take();
    let next = registry
        .click("browser-1", &click_spec("#again"))
        .await
        .expect("the next click must succeed");
    assert!(next.dialog_dismissed.is_empty());
    assert!(next.dialog_accepted.is_empty());
    assert!(next.popup_closed.is_empty());
    assert_eq!(next.previous_url, page2);
    assert_eq!(next.url_changed, Some(false));
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Dismiss
    );
}

#[tokio::test]
async fn pending_navigation_skips_post_report_reads() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);
    registry.start(request()).await.expect("must start");
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    let page1 = "file:///fixtures/page1.html";
    let page2 = "file:///fixtures/page2.html";
    *handle.url.lock().expect("url") = page1.to_string();
    *handle.title.lock().expect("title") = "Probe One".to_string();
    reset_stub_counters(&handle);
    handle.script_document(page2, "Probe Two");
    handle.script_navigation(NavigationState {
        pending: true,
        committed: false,
        url: Some(page2.to_string()),
    });

    let report = registry
        .click("browser-1", &click_spec("#slow"))
        .await
        .expect("the pending receipt is still a result");
    assert_eq!(report.url, page2);
    assert_eq!(report.title, "");
    assert_eq!(report.previous_url, page1);
    assert_eq!(report.url_changed, Some(true));
    assert!(report.navigating);
    assert_eq!(handle.navigation_waits.load(Ordering::SeqCst), 1);
    // Only the pre-op URL read happened; no URL/title read occurred while pending.
    assert_eq!(handle.url_reads.load(Ordering::SeqCst), 1);
    assert_eq!(handle.title_reads.load(Ordering::SeqCst), 0);
    assert_eq!(handle.reads_while_pending.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unchanged_url_keeps_blocked_reason_as_document_state() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);
    registry.start(request()).await.expect("must start");
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    let page1 = "file:///fixtures/page1.html";
    *handle.url.lock().expect("url") = page1.to_string();
    *handle.title.lock().expect("title") = "Probe One".to_string();
    reset_stub_counters(&handle);
    handle.script_blocked_during("private or loopback");

    let report = registry
        .click("browser-1", &click_spec("#priv"))
        .await
        .expect("the refused request still returns a receipt");
    assert_eq!(report.url, page1);
    assert_eq!(report.previous_url, page1);
    assert_eq!(report.url_changed, Some(false));
    assert!(!report.navigating);
    assert_eq!(
        report.blocked_navigation.as_deref(),
        Some("private or loopback")
    );
    assert_eq!(report.title, "Probe One");
}

#[tokio::test]
async fn navigate_summary_exposes_dialog_popup_and_transition_fields() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);
    let started = registry.start(request()).await.expect("must start");
    assert!(started.dialog_dismissed.is_empty());
    assert!(started.popup_closed.is_empty());

    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    let page2 = "http://example.test/page2";
    handle.script_operation_events(OperationEvents {
        dialog_dismissed: vec![DialogRecord::new(
            "alert",
            "startup dialog",
            Some("dismiss".to_string()),
        )],
        dialog_accepted: Vec::new(),
        popup_closed: vec![page2.to_string()],
        download_attempts: Vec::new(),
    });
    handle.script_document(page2, "Probe Two");
    handle.script_navigation(NavigationState {
        pending: false,
        committed: true,
        url: Some(page2.to_string()),
    });

    let mut input = request();
    input.url = Some(page2.to_string());
    let summary = registry
        .navigate("browser-1", input)
        .await
        .expect("must navigate");
    assert_eq!(summary.url, page2);
    assert_eq!(summary.title, "Probe Two");
    assert_eq!(summary.previous_url, "about:blank");
    assert_eq!(summary.url_changed, Some(true));
    assert!(!summary.navigating);
    assert_eq!(summary.dialog_dismissed.len(), 1);
    assert_eq!(summary.dialog_dismissed[0].message, "startup dialog");
    assert_eq!(summary.popup_closed, vec![page2.to_string()]);
}

#[tokio::test]
async fn type_policy_is_shared_with_the_enter_leg() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);
    registry.start(request()).await.expect("must start");
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    handle.script_operation_events(OperationEvents {
        dialog_dismissed: Vec::new(),
        dialog_accepted: vec![DialogRecord::new(
            "prompt",
            "Name?",
            Some("prompt:Ada".to_string()),
        )],
        popup_closed: Vec::new(),
        download_attempts: Vec::new(),
    });

    let report = registry
        .type_into_with_dialog(
            "browser-1",
            &TypeSpec {
                selector: "#field".to_string(),
                text: "x".to_string(),
                press_enter: true,
                timeout_ms: 1_000,
            },
            DialogPolicy::Prompt("Ada".to_string()),
        )
        .await
        .expect("typing and Enter must succeed");
    assert_eq!(report.dialog_accepted.len(), 1);
    assert_eq!(
        report.dialog_accepted[0].responded_with.as_deref(),
        Some("prompt:Ada")
    );
    assert_eq!(
        *handle.dialog_policy.lock().expect("policy"),
        DialogPolicy::Prompt("Ada".to_string())
    );
    assert_eq!(
        handle.entered.lock().expect("entered").clone(),
        vec!["#field".to_string()]
    );
}

// ---------------------------------------------------------------------------
// Read-only main-frame scroll origin for region capture
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stub_session_scroll_offset_is_finite_and_read_only() {
    let session = StubSession::new(OpenRequest {
        source: PageSource::Html {
            html: "<p>scroll origin</p>".to_string(),
            base_url: None,
        },
        viewport: ViewportSpec::default(),
        wait_until: WaitUntil::Load,
        delay_ms: 0,
        color_scheme: ColorScheme::Light,
        timeout_ms: 30_000,
    });
    session.script_scroll_offset(12.5, -40.25);

    assert_eq!(
        session.scroll_offset().await.expect("the offset read"),
        (12.5, -40.25)
    );
    // Reading the origin does not scroll or rewrite the scripted document state.
    assert_eq!(
        *session.scroll_offset.lock().expect("offset"),
        (12.5, -40.25)
    );

    session
        .scroll_to(7.0, 9.0)
        .await
        .expect("the explicit scroll mutation");
    assert_eq!(
        session.scroll_offset().await.expect("the moved offset"),
        (7.0, 9.0)
    );

    session.script_scroll_offset(f64::NAN, 1.0);
    assert_eq!(
        session
            .scroll_offset()
            .await
            .expect_err("non-finite offsets are refused")
            .to_string(),
        "browser could not read the stub session scroll offset (expected finite numeric scrollX/scrollY in CSS pixels)."
    );
}

#[tokio::test]
async fn live_handle_session_delegates_the_scroll_origin() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);
    registry.start(request()).await.expect("must start");
    let handle = launcher
        .last_handle
        .lock()
        .expect("handle")
        .clone()
        .expect("a handle");
    handle.script_scroll_offset(100.0, 200.0);

    let session = registry.session("browser-1").expect("the live session");
    assert_eq!(
        session.scroll_offset().await.expect("the delegated read"),
        (100.0, 200.0)
    );
    assert_eq!(
        *handle.scroll_offset.lock().expect("offset"),
        (100.0, 200.0)
    );

    session
        .scroll_to(3.0, 4.0)
        .await
        .expect("the delegated explicit scroll");
    assert_eq!(
        session.scroll_offset().await.expect("the moved origin"),
        (3.0, 4.0)
    );
}

// ---------------------------------------------------------------------------
// The trait seams and the chromiumoxide impl's constructibility
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_stub_engine_drives_the_session_contract() {
    let engine = StubEngine::new(None, None, true);

    // The stub's launch key mirrors the pool's key function exactly.
    assert_eq!(engine.key, launch_key(None, None, true));

    let session = engine
        .open(&OpenRequest {
            source: PageSource::Url("http://example.com/x".to_string()),
            viewport: ViewportSpec::default(),
            wait_until: WaitUntil::Load,
            delay_ms: 300,
            color_scheme: ColorScheme::Light,
            timeout_ms: 30_000,
        })
        .await
        .expect("must open");

    assert_eq!(engine.opens.load(Ordering::SeqCst), 1);

    // THE RUNG MODEL: two captures of the SAME session, exact canned bytes.
    let spec = CaptureSpec {
        kind: CaptureSpecKind::Png,
        scale: CaptureScale::Device,
        quality: None,
        clip: None,
        full_page: false,
    };

    let first = session.capture(&spec).await.expect("must capture");
    let second = session.capture(&spec).await.expect("must capture");

    assert_eq!(
        first.data,
        vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0]
    );
    assert_eq!(
        second.data,
        vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1]
    );
    assert_eq!(first.mime, "image/png");

    let jpeg_spec = CaptureSpec {
        kind: CaptureSpecKind::Jpeg,
        scale: CaptureScale::Css,
        quality: Some(80),
        clip: Some(Clip {
            x: 0.0,
            y: 0.0,
            width: 640.0,
            height: 480.0,
        }),
        full_page: false,
    };
    let jpeg = session.capture(&jpeg_spec).await.expect("must capture");
    assert_eq!(jpeg.mime, "image/jpeg");

    // The url answer is the source's (html/file answers stay honest).
    assert_eq!(
        session.url().await.expect("must read"),
        "http://example.com/x"
    );

    // close is idempotent and observable on the concrete stub (a `dyn` has no downcast,
    // so the counter is read from a directly built session).
    let direct = typecrate_harness::tools::browser::stub::StubSession::new(OpenRequest {
        source: PageSource::Html {
            html: "<p>p</p>".to_string(),
            base_url: None,
        },
        viewport: ViewportSpec::default(),
        wait_until: WaitUntil::Load,
        delay_ms: 0,
        color_scheme: ColorScheme::Light,
        timeout_ms: 30_000,
    });

    direct.close().await;
    direct.close().await;

    assert_eq!(direct.closes.load(Ordering::SeqCst), 2);
    assert_eq!(direct.captures.load(Ordering::SeqCst), 0);

    session.close().await;
}

#[tokio::test]
async fn the_chromium_impl_is_constructible_and_dormant() {
    // Construction touches no browser and no network: the engine exists, idle.
    let engine = ChromiumEngine::new(stub_options());

    assert_eq!(engine.launch_key(), "||true");
    assert!(!engine.posture().allow_private_hosts);
    assert!(engine.posture().allowed_hosts.is_empty());

    let launcher = ChromiumInstanceLauncher::new(stub_options());
    let _ = &launcher;

    // The posture mirrors the options.
    let options = BrowserOptions {
        allow_private_hosts: true,
        allowed_hosts: vec!["localhost".to_string()],
        ..stub_options()
    };
    let engine = ChromiumEngine::new(options);
    assert!(engine.posture().allow_private_hosts);
    assert_eq!(engine.posture().allowed_hosts, vec!["localhost"]);
    assert_eq!(engine.launch_key(), "||true");

    // With an endpoint, the key carries it (endpoint wins over executable at LAUNCH time;
    // the key records both).
    let options = BrowserOptions {
        endpoint: Some("ws://127.0.0.1:9222".to_string()),
        executable: Some("/usr/bin/chromium".to_string()),
        ..stub_options()
    };
    let engine = ChromiumEngine::new(options);
    assert_eq!(
        engine.launch_key(),
        "ws://127.0.0.1:9222|/usr/bin/chromium|true"
    );
}

/// `adopt_existing_targets` is the connect-path helper; with no browser there is nothing
/// to adopt, and the call must simply COMPILE against the seam (the real call needs a
/// Chromium — the ignored test below exercises the spine).
#[allow(dead_code)]
async fn the_adopt_targets_door_compiles(browser: &Arc<ChromiumBrowser>) {
    let _ = adopt_existing_targets(browser).await;
}

// ---------------------------------------------------------------------------
// The real-Chromium smoke test (opt-in; the suite stays green without a browser)
// ---------------------------------------------------------------------------

/// Find a Chromium/Chrome binary the way the spec's auto-detect list spells them.
fn detect_chromium() -> Option<PathBuf> {
    for candidate in ["chromium", "chromium-browser", "google-chrome", "chrome"] {
        if let Ok(output) = std::process::Command::new(candidate)
            .arg("--version")
            .output()
            && output.status.success()
        {
            return Some(PathBuf::from(candidate));
        }
    }

    None
}

fn live_required() -> bool {
    matches!(std::env::var("HARNESS_LIVE_BROWSER").as_deref(), Ok("1"))
}

/// Live tests stay ignored by default. Setting `HARNESS_LIVE_BROWSER=1` turns a missing
/// Chromium into an explicit failure instead of a silent return; an endpoint can supply
/// the browser instead, and `HARNESS_BROWSER_EXECUTABLE` selects a specific binary.
fn live_options() -> Option<BrowserOptions> {
    let required = live_required();
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| detect_chromium().map(|path| path.to_string_lossy().into_owned()));

    if endpoint.is_none() && executable.is_none() {
        if required {
            panic!(
                "HARNESS_LIVE_BROWSER=1 requires Chromium; install chromium/chrome or set HARNESS_BROWSER_EXECUTABLE / HARNESS_BROWSER_ENDPOINT"
            );
        }
        return None;
    }

    Some(BrowserOptions {
        endpoint,
        executable,
        no_sandbox: true,
        ..stub_options()
    })
}

async fn run_real_chromium_smoke(options: BrowserOptions) {
    let engine = ChromiumEngine::new(options);

    let session = engine
        .open(&OpenRequest {
            source: PageSource::Html {
                html: "<html><body><p>hello</p></body></html>".to_string(),
                base_url: None,
            },
            viewport: ViewportSpec::default(),
            wait_until: WaitUntil::Load,
            delay_ms: 0,
            color_scheme: ColorScheme::Light,
            timeout_ms: 30_000,
        })
        .await
        .expect("the render must succeed");

    let image = session
        .capture(&CaptureSpec {
            kind: CaptureSpecKind::Png,
            scale: CaptureScale::Device,
            quality: None,
            clip: None,
            full_page: false,
        })
        .await
        .expect("the capture must succeed");

    // The PNG signature and a non-zero body — never pixels across OS/font stacks.
    assert_eq!(
        &image.data[..8],
        &[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]
    );
    assert!(image.data.len() > 8);
    assert_eq!(image.mime, "image/png");

    session.close().await;
    engine.shutdown().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn a_real_chromium_renders_html_and_captures_png() {
    let Some(options) = live_options() else {
        return;
    };

    run_real_chromium_smoke(options).await;
}

/// The non-ignored opt-in runner executes the real Chromium checks when requested. Without
/// the environment variable it returns immediately, keeping the default suite browser-free.
#[tokio::test]
async fn live_chromium_runner() {
    if !live_required() {
        return;
    }

    let options = live_options().expect("the live runner must have Chromium options");
    run_real_chromium_smoke(options.clone()).await;
    run_live_depth_buttons(options.clone()).await;
    run_live_overlay(options.clone()).await;
    run_live_frame(options.clone()).await;
    run_live_http_frames(options.clone()).await;
    run_live_cross_origin(options.clone()).await;
    run_live_dialogs(options.clone()).await;
    run_live_popup_and_html_swap(options.clone()).await;
    run_live_navigation(options.clone()).await;
    run_live_delayed_navigation(options).await;
}

/// Launch the real instance seam against one repository fixture. The registry's local
/// source path installs the file gate before navigation, just like `browser start`.
async fn launch_live_fixture(options: BrowserOptions, fixture: &str) -> Box<dyn InstanceHandle> {
    let launcher = ChromiumInstanceLauncher::new(options);
    let handle = launcher
        .launch(&LaunchSpec {
            url: None,
            viewport: ViewportSpec {
                width: 800,
                height: 600,
                device_scale_factor: 1.0,
            },
            timeout_ms: 10_000,
        })
        .await
        .expect("the live instance must launch");
    let path = std::fs::canonicalize(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/browser")
            .join(fixture),
    )
    .expect("the browser fixture must exist");

    handle
        .navigate_source(&PageSource::File(path), 10_000)
        .await
        .expect("the fixture must navigate");

    handle
}

async fn wait_live_marker(handle: &dyn InstanceHandle, selector: &str) {
    handle
        .settle(&SettleRequest {
            wait_for_selector: Some(selector.to_string()),
            delay_ms: 0,
        })
        .await
        .unwrap_or_else(|error| panic!("marker {selector} must appear: {error}"));
}

fn live_fixture_path(fixture: &str) -> PathBuf {
    std::fs::canonicalize(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/browser")
            .join(fixture),
    )
    .expect("the browser fixture must exist")
}

fn live_viewport() -> ViewportSpec {
    ViewportSpec {
        width: 800,
        height: 600,
        device_scale_factor: 1.0,
    }
}

async fn start_live_registry(
    options: BrowserOptions,
    fixture: &str,
) -> BrowserRegistry<ChromiumInstanceLauncher> {
    let launcher = Arc::new(ChromiumInstanceLauncher::new(options));
    let registry = BrowserRegistry::new_legacy(launcher, offline_posture(), 4);
    let mut input = InstanceRequest::default();
    input.file = Some(live_fixture_path(fixture));
    input.viewport = live_viewport();
    input.timeout_ms = 10_000;
    registry
        .start(input)
        .await
        .expect("the live fixture must start");
    registry
}

async fn wait_live_session_marker(session: &dyn BrowserSession, selector: &str) {
    session
        .settle(&SettleRequest {
            wait_for_selector: Some(selector.to_string()),
            delay_ms: 0,
        })
        .await
        .unwrap_or_else(|error| panic!("marker {selector} must appear: {error}"));
}

async fn run_live_dialogs(options: BrowserOptions) {
    let registry = start_live_registry(options, "page3.html").await;
    let alert = registry
        .click("browser-1", &click_spec("#alertbtn"))
        .await
        .expect("the alert click must succeed");
    assert_eq!(
        alert.dialog_dismissed,
        vec![DialogRecord::new(
            "alert",
            "I am a modal dialog",
            Some("dismiss".to_string()),
        )]
    );
    assert!(alert.dialog_accepted.is_empty());
    let session = registry.session("browser-1").expect("the live session");
    wait_live_session_marker(session.as_ref(), "#alert-returned").await;

    let dismissed = registry
        .click("browser-1", &click_spec("#confbtn"))
        .await
        .expect("the dismissed confirm click must succeed");
    assert_eq!(
        dismissed.dialog_dismissed,
        vec![DialogRecord::new(
            "confirm",
            "ok?",
            Some("dismiss".to_string()),
        )]
    );
    wait_live_session_marker(session.as_ref(), "#confirm-false").await;

    let accepted = registry
        .click_with_dialog("browser-1", &click_spec("#confbtn"), DialogPolicy::Accept)
        .await
        .expect("the accepted confirm click must succeed");
    assert_eq!(
        accepted.dialog_accepted,
        vec![DialogRecord::new(
            "confirm",
            "ok?",
            Some("accept".to_string()),
        )]
    );
    wait_live_session_marker(session.as_ref(), "#confirm-true").await;

    let prompted = registry
        .click_with_dialog(
            "browser-1",
            &click_spec("#promptbtn"),
            DialogPolicy::Prompt("Ada".to_string()),
        )
        .await
        .expect("the prompt click must succeed");
    assert_eq!(
        prompted.dialog_accepted,
        vec![DialogRecord::new(
            "prompt",
            "Name?",
            Some("prompt:Ada".to_string()),
        )]
    );
    wait_live_session_marker(session.as_ref(), "#prompt-Ada").await;

    // The next operation is dismiss-by-default again, not a forgotten accept/prompt policy.
    let next = registry
        .click("browser-1", &click_spec("#alertbtn"))
        .await
        .expect("the next alert must use the default policy");
    assert_eq!(next.dialog_dismissed.len(), 1);
    assert!(next.dialog_accepted.is_empty());
    registry.dispose().await;
}

async fn run_live_popup_and_html_swap(options: BrowserOptions) {
    let registry = start_live_registry(options.clone(), "page3.html").await;
    let report = registry
        .click("browser-1", &click_spec("#pop"))
        .await
        .expect("the popup click must succeed");
    let popup_url = file_url_of(&live_fixture_path("page2.html"));
    assert_eq!(report.popup_closed, vec![popup_url]);
    registry.dispose().await;

    // Starting an HTML source swaps in a fresh internal target; it is not a popup receipt.
    let launcher = Arc::new(ChromiumInstanceLauncher::new(options));
    let registry = BrowserRegistry::new_legacy(launcher, offline_posture(), 4);
    let mut input = InstanceRequest::default();
    input.html = Some((
        "<html><head><title>Internal</title></head><body>ok</body></html>".to_string(),
        None,
    ));
    input.viewport = live_viewport();
    input.timeout_ms = 10_000;
    let summary = registry
        .start(input)
        .await
        .expect("the HTML source must start");
    assert!(summary.popup_closed.is_empty());
    registry.dispose().await;
}

async fn run_live_navigation(options: BrowserOptions) {
    let registry = start_live_registry(options, "page1.html").await;
    let report = registry
        .click("browser-1", &click_spec("#link2"))
        .await
        .expect("the page1 to page2 click must succeed");
    assert_eq!(report.url, file_url_of(&live_fixture_path("page2.html")));
    assert_eq!(report.title, "Probe Two");
    assert_eq!(
        report.previous_url,
        file_url_of(&live_fixture_path("page1.html"))
    );
    assert_eq!(report.url_changed, Some(true));
    assert!(!report.navigating);
    registry.dispose().await;
}

async fn run_live_delayed_navigation(options: BrowserOptions) {
    let registry = start_live_registry(options, "navigation-delay.html").await;
    let report = registry
        .click("browser-1", &click_spec("#slow"))
        .await
        .expect("the delayed navigation click must succeed");
    assert!(report.navigating);
    assert_eq!(report.title, "");
    assert_eq!(
        report.previous_url,
        file_url_of(&live_fixture_path("navigation-delay.html"))
    );
    assert_eq!(
        report.url,
        file_url_of(&live_fixture_path("navigation-slow.html"))
    );
    assert_eq!(report.url_changed, Some(true));
    registry.dispose().await;
}

async fn run_live_depth_buttons(options: BrowserOptions) {
    let handle = launch_live_fixture(options, "depth.html").await;

    // The fixture records the scroll state in each marker id. The first button is in view;
    // every deeper button must have caused a non-zero scroll before its click handler ran.
    for (selector, marker) in [
        ("#at150", "#clicked-at150-unscrolled"),
        ("#at700", "#clicked-at700-scrolled"),
        ("#at1250", "#clicked-at1250-scrolled"),
        ("#at3100", "#clicked-at3100-scrolled"),
    ] {
        handle
            .click(selector, MouseButton::Left, 1, 5_000)
            .await
            .unwrap_or_else(|error| panic!("click {selector} must succeed: {error}"));
        wait_live_marker(handle.as_ref(), marker).await;
    }

    handle
        .type_into("#deep-input", "ok", 5_000)
        .await
        .expect("the below-fold input must accept keystrokes");
    wait_live_marker(handle.as_ref(), "#typed-ok").await;
    wait_live_marker(handle.as_ref(), "#clicked-deep-input-scrolled").await;

    // The second input event moved focus to #deep-other. Enter must refocus #deep-input
    // without letting either actionability or focus() introduce another viewport scroll.
    handle
        .press_enter("#deep-input", 5_000)
        .await
        .expect("Enter must reach the focused field");
    wait_live_marker(handle.as_ref(), "#clicked-enter-same-y").await;

    handle.close().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_depth_buttons_type_and_enter_scroll_into_view() {
    let Some(options) = live_options() else {
        return;
    };

    run_live_depth_buttons(options).await;
}

async fn run_live_overlay(options: BrowserOptions) {
    let handle = launch_live_fixture(options, "actionability-overlay.html").await;

    let error = handle
        .click("#covered", MouseButton::Left, 1, 1_000)
        .await
        .expect_err("the overlay must prevent the click");

    assert_eq!(
        error,
        InteractionFailure::TimedOut {
            timeout_ms: 1_000,
            last: Some("not-hit-target".into()),
            absent: false,
        }
    );
    let InteractionFailure::TimedOut {
        timeout_ms,
        last,
        absent,
    } = &error
    else {
        panic!("expected a timeout, got {error:?}");
    };
    assert_eq!(
        actionability_timeout_sentence(
            "userClick",
            "#covered",
            "browser-1",
            *timeout_ms,
            last.as_deref(),
            *absent,
        ),
        "userClick \"#covered\" is covered by another element or outside the viewport in browser-1."
    );

    handle.close().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_overlay_keeps_a_distinct_hit_target_reason() {
    let Some(options) = live_options() else {
        return;
    };

    run_live_overlay(options).await;
}

async fn run_live_frame(options: BrowserOptions) {
    let handle = launch_live_fixture(options, "page3.html").await;

    handle
        .click("#fr >> #fbtn", MouseButton::Left, 1, 5_000)
        .await
        .expect("the same-origin frame button must click");
    // frame.html creates this top-level marker only after changing its own #fstat text.
    wait_live_marker(handle.as_ref(), "#frame-button-clicked").await;

    // The focus leg must resolve the field in the frame too, not just the click leg.
    handle
        .type_into("#fr >> #ffield", "ok", 5_000)
        .await
        .expect("the same-origin frame input must accept keystrokes");
    wait_live_marker(handle.as_ref(), "#frame-typed-ok").await;

    handle.close().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_same_origin_frame_click_uses_main_viewport_coordinates() {
    let Some(options) = live_options() else {
        return;
    };

    run_live_frame(options).await;
}

/// Serve same-origin and cross-origin HTTP frame documents from two loopback ports. The second
/// port makes the origin distinction explicit instead of relying on a data: opaque origin.
fn spawn_http_frame_server(
    listener: tokio::net::TcpListener,
    cross_base: Option<String>,
) -> tokio::task::JoinHandle<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let cross_base = cross_base.clone();
            tokio::spawn(async move {
                let mut buffer = [0_u8; 4096];
                let Ok(read) = socket.read(&mut buffer).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&buffer[..read]);
                let path = request.split_whitespace().nth(1).unwrap_or("/child.html");
                let body = match (path, cross_base.as_deref()) {
                    ("/same.html", _) => {
                        "<!doctype html><iframe id=\"same\" src=\"/child.html\"></iframe>"
                            .to_string()
                    }
                    ("/cross.html", Some(cross_base)) => format!(
                        "<!doctype html><iframe id=\"cross\" src=\"{cross_base}/child.html?token=frame-query-secret#frame-fragment-secret\"></iframe>"
                    ),
                    _ => "<!doctype html><button id=\"x\" onclick=\"parent.document.body.setAttribute('data-frame-click','yes')\">x</button>"
                        .to_string(),
                };
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(header.as_bytes()).await;
                let _ = socket.write_all(body.as_bytes()).await;
            });
        }
    })
}

async fn run_live_http_frames(options: BrowserOptions) {
    let same_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("same-origin HTTP listener");
    let cross_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("cross-origin HTTP listener");
    let same_base = format!(
        "http://{}",
        same_listener.local_addr().expect("same-origin address")
    );
    let cross_base = format!(
        "http://{}",
        cross_listener.local_addr().expect("cross-origin address")
    );
    let same_server = spawn_http_frame_server(same_listener, Some(cross_base.clone()));
    let cross_server = spawn_http_frame_server(cross_listener, None);

    let mut options = options;
    options.allow_private_hosts = true;
    let launcher = ChromiumInstanceLauncher::new(options);
    let handle = launcher
        .launch(&LaunchSpec {
            url: None,
            viewport: live_viewport(),
            timeout_ms: 10_000,
        })
        .await
        .expect("HTTP frame live instance");

    handle
        .navigate_url(&format!("{same_base}/same.html"), 10_000)
        .await
        .expect("same-origin HTTP parent");
    handle
        .click("#same >> #x", MouseButton::Left, 1, 5_000)
        .await
        .expect("same-origin HTTP frame click");
    wait_live_marker(handle.as_ref(), "[data-frame-click=\"yes\"]").await;

    handle
        .navigate_url(&format!("{same_base}/cross.html"), 10_000)
        .await
        .expect("cross-origin HTTP parent");
    let error = handle
        .click("#cross >> #x", MouseButton::Left, 1, 5_000)
        .await
        .expect_err("a different HTTP origin remains unsupported");
    assert_eq!(
        error,
        InteractionFailure::CrossOriginFrameWithUrl {
            frame_url: format!("{cross_base}/child.html"),
        }
    );

    handle.close_instance().await;
    same_server.abort();
    cross_server.abort();
}

async fn run_live_cross_origin(options: BrowserOptions) {
    let handle = launch_live_fixture(options, "actionability-cross-origin.html").await;

    let error = handle
        .click("#cross >> #x", MouseButton::Left, 1, 5_000)
        .await
        .expect_err("the opaque data: origin must be refused");

    assert_eq!(
        error,
        InteractionFailure::CrossOriginFrameWithUrl {
            frame_url: "<redacted>".to_string(),
        }
    );
    assert_eq!(
        cross_origin_frame_diagnostic_sentence(
            "userClick",
            "#cross >> #x",
            "browser-1",
            "<redacted>",
        ),
        "userClick \"#cross >> #x\" in browser-1: cross-origin frame not supported at \"<redacted>\"; navigate directly to the frame when appropriate, or use a same-origin iframe."
    );

    handle.close().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_http_frames_keep_same_and_cross_origin_distinct() {
    let Some(options) = live_options() else {
        return;
    };

    run_live_http_frames(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_cross_origin_frame_is_not_a_generic_timeout() {
    let Some(options) = live_options() else {
        return;
    };

    run_live_cross_origin(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_dialog_reporting_accept_and_prompt() {
    let Some(options) = live_options() else {
        return;
    };
    run_live_dialogs(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_popup_url_and_internal_html_swap() {
    let Some(options) = live_options() else {
        return;
    };
    run_live_popup_and_html_swap(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_navigation_receipt_has_committed_url_and_title() {
    let Some(options) = live_options() else {
        return;
    };
    run_live_navigation(options).await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_delayed_navigation_marks_navigating() {
    let Some(options) = live_options() else {
        return;
    };
    run_live_delayed_navigation(options).await;
}
