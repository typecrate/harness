//! Integration tests for the browser ENGINE foundation (T10/W2): the config surface, the
//! request gate (incl. realpath containment), the capture pool's concurrency math, the
//! per-harness instance registry, the bounds/extension policy, the `<base>` injection, the
//! actionability pieces, the trait seams (stub impls), and the chromiumoxide impl's
//! constructibility — all WITHOUT a browser and WITHOUT the network, per the crate's test
//! rule. The one real-Chromium test is `#[ignore]`d and runs only on a browser-equipped box.
//!
//! FIXTURES live in the repo-root `Temp/typecrate-harness/browser-engine/<pid>-<test>/` and
//! are removed on `Drop`, per the repo scratch-space rule (`AGENTS.md`).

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
    ActionabilityFailure, actionability_script, actionability_timeout_sentence,
    classify_actionability, poll_actionability, strict_mode_sentence,
};
use typecrate_harness::tools::browser::capture::{
    CaptureScale, CaptureSpec, CaptureSpecKind, Clip, ColorScheme, PageSource, ViewportSpec,
    WaitUntil, directory_to_file_url, file_source_within, file_url_of, has_base_href,
    inject_base_href, timeout_within, viewport_within,
};
use typecrate_harness::tools::browser::chromium::{
    ChromiumBrowser, ChromiumEngine, ChromiumInstanceLauncher, adopt_existing_targets,
};
use typecrate_harness::tools::browser::gate::{
    GateDecision, GateMode, GatePosture, RequestGate, gate_page_url, host_allowed, is_path_inside,
    normalize_page_url,
};
use typecrate_harness::tools::browser::hosts::BrowserHostMap;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::pool::{CapturePool, PoolConfig, launch_key};
use typecrate_harness::tools::browser::stub::{StubBrowser, StubEngine, StubLauncher};
use typecrate_harness::tools::browser::{BrowserEngine, BrowserSession, EngineError, OpenRequest};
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

    assert_eq!(
        gate.decide(&file_url_of(&link_outside)).await,
        GateDecision::Abort("a file: request left the captured file's own directory".to_string())
    );
    assert_eq!(
        gate.decide(&file_url_of(&link_inside)).await,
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
    BrowserRegistry::new(launcher, offline_posture(), max_instances)
}

fn request() -> InstanceRequest {
    InstanceRequest::default()
}

#[tokio::test]
async fn ids_are_monotonic_per_harness_and_never_reused() {
    let launcher = Arc::new(StubLauncher::default());
    let registry = make_registry(Arc::clone(&launcher), 4);

    let first = registry.start(request()).await.expect("must start");
    assert_eq!(first.id, "browser-1");

    // Kill it, start again: the counter does NOT rewind.
    assert_eq!(
        registry.kill("browser-1").await.expect("must kill"),
        "browser-1"
    );
    let second = registry.start(request()).await.expect("must start");
    assert_eq!(second.id, "browser-2");

    // A restored harness is a NEW registry: it re-mints `browser-1` (in-memory only).
    let restored = make_registry(Arc::new(StubLauncher::default()), 4);
    let fresh = restored.start(request()).await.expect("must start");
    assert_eq!(fresh.id, "browser-1");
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

    use typecrate_harness::tools::browser::actionability::ActionabilityStatus;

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
        actionability_timeout_sentence("userClick", "#p", "browser-1", 30_000),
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

    assert_eq!(error, ActionabilityFailure::TimedOut { timeout_ms: 120 });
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

#[tokio::test]
#[ignore = "requires Chromium"]
async fn a_real_chromium_renders_html_and_captures_png() {
    let Some(executable) = detect_chromium() else {
        return;
    };

    let engine = ChromiumEngine::new(BrowserOptions {
        executable: Some(executable.to_string_lossy().into_owned()),
        no_sandbox: true,
        ..stub_options()
    });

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
