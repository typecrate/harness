//! Opt-in Chromium S8/S10 contract: console + pageerror + failed/normal requests, then a
//! credential-bearing save -> fresh instance -> load -> authenticated navigation. Run with
//! `HARNESS_LIVE_BROWSER=1 cargo test --test browser_state_live -- --ignored`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::capture::{
    PageSource, ViewportSpec, directory_to_file_url, file_url_of,
};
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::logs::{BrowserLogEntry, LogKind};
use typecrate_harness::tools::browser::snapshot::{SnapshotMode, SnapshotSpec};
use typecrate_harness::tools::browser::{
    InstanceHandle, InstanceLauncher, LaunchSpec, MouseButton,
};

static FIXTURE_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        // Live tests share a process; unique roots prevent parallel fixtures from removing each
        // other's documents while retaining the lexical `..` used by the path-gate regression.
        let sequence = FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/A43/live-state")
            .join(format!("{}-{sequence}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("live fixture root");
        std::fs::write(
            root.join("login.html"),
            br#"<!doctype html><title>login</title><script>
                localStorage.setItem('token', 'local-secret');
                console.log('login-console');
                fetch('/data.json?token=query-secret').catch(() => {});
                fetch('/fail?token=failed-secret').catch(() => {});
                setTimeout(() => { throw new Error('login-pageerror'); }, 0);
            </script>"#,
        )
        .expect("login fixture");
        std::fs::write(root.join("data.json"), b"{}").expect("data fixture");
        std::fs::write(root.join("file.html"), b"<title>file</title>").expect("file fixture");
        std::fs::write(
            root.join("authenticated.html"),
            br#"<!doctype html><title>authenticated</title><pre id="auth">pending</pre><script>
                const cookie = document.cookie.split('; ').includes('session=cookie-secret');
                const local = localStorage.getItem('token') === 'local-secret';
                document.getElementById('auth').textContent = cookie && local ? 'authenticated' : 'anonymous';
            </script>"#,
        )
        .expect("authenticated fixture");
        Self { root }
    }

    fn state_path(&self) -> PathBuf {
        self.root.join("login-state.json")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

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

fn live_options() -> Option<BrowserOptions> {
    let required = matches!(std::env::var("HARNESS_LIVE_BROWSER").as_deref(), Ok("1"));
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| detect_chromium().map(|path| path.to_string_lossy().into_owned()));
    if endpoint.is_none() && executable.is_none() {
        if required {
            panic!("HARNESS_LIVE_BROWSER=1 requires Chromium or an endpoint");
        }
        return None;
    }
    Some(BrowserOptions {
        endpoint,
        executable,
        headless: true,
        no_sandbox: true,
        allow_private_hosts: true,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    })
}

async fn serve_fixtures(root: PathBuf) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener");
    let address = listener.local_addr().expect("listener address");
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let root = root.clone();
            tokio::spawn(async move {
                let mut buffer = [0_u8; 4096];
                let Ok(read) = socket.read(&mut buffer).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&buffer[..read]);
                let path = request
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/login.html")
                    .split('?')
                    .next()
                    .unwrap_or("/login.html");
                if path == "/fail" {
                    // Closing without an HTTP response produces a real Network.loadingFailed event.
                    return;
                }
                let relative = path.trim_start_matches('/');
                if relative.is_empty() || relative.contains("..") {
                    return;
                }
                let Ok(body) = tokio::fs::read(root.join(relative)).await else {
                    return;
                };
                let cookie = if path == "/login.html" {
                    "Set-Cookie: session=cookie-secret; Path=/; SameSite=Lax\r\n"
                } else {
                    ""
                };
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\n{cookie}Connection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(header.as_bytes()).await;
                let _ = socket.write_all(&body).await;
            });
        }
    });
    (format!("http://{address}"), server)
}

async fn drain_into(handle: &dyn InstanceHandle, kind: LogKind, output: &mut Vec<BrowserLogEntry>) {
    let receipt = handle.drain_logs(kind, None).await.expect("live log drain");
    output.extend(receipt.entries);
}

/// Wait for the Fetch gate's refusal event without confusing event timing with a missing gate.
async fn wait_for_blocked(handle: &dyn InstanceHandle) -> Option<String> {
    for _ in 0..100 {
        if let Some(reason) = handle.blocked_navigation() {
            return Some(reason);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle.blocked_navigation()
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn logs_and_login_state_survive_a_fresh_instance_without_receipt_credentials() {
    if !matches!(std::env::var("HARNESS_LIVE_BROWSER").as_deref(), Ok("1")) {
        return;
    }
    let Some(options) = live_options() else {
        return;
    };
    let fixture = Fixture::new();
    let (base, server) = serve_fixtures(fixture.root.clone()).await;

    let first_launcher = ChromiumInstanceLauncher::new(options.clone());
    let first = first_launcher
        .launch(&LaunchSpec {
            url: Some(format!("{base}/login.html")),
            viewport: ViewportSpec::default(),
            timeout_ms: 10_000,
        })
        .await
        .expect("first live instance");

    let mut console = Vec::new();
    let mut errors = Vec::new();
    let mut requests = Vec::new();
    for _ in 0..100 {
        drain_into(first.as_ref(), LogKind::Console, &mut console).await;
        drain_into(first.as_ref(), LogKind::Errors, &mut errors).await;
        drain_into(first.as_ref(), LogKind::Requests, &mut requests).await;
        let complete = console
            .iter()
            .any(|entry| entry.message.contains("login-console"))
            && errors
                .iter()
                .any(|entry| entry.message.contains("login-pageerror"))
            && errors
                .iter()
                .any(|entry| entry.url.as_deref() == Some(format!("{base}/fail").as_str()))
            && requests
                .iter()
                .any(|entry| entry.url.as_deref() == Some(format!("{base}/data.json").as_str()));
        if complete {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert!(
        console
            .iter()
            .any(|entry| entry.message == "log: login-console")
    );
    assert!(
        errors
            .iter()
            .any(|entry| entry.message.contains("login-pageerror"))
    );
    assert!(
        errors
            .iter()
            .any(|entry| { entry.url.as_deref() == Some(format!("{base}/fail").as_str()) })
    );
    assert!(
        requests
            .iter()
            .any(|entry| { entry.url.as_deref() == Some(format!("{base}/data.json").as_str()) })
    );
    let log_receipts = serde_json::to_string(&(console, errors, requests)).expect("log receipts");
    for secret in [
        "query-secret",
        "failed-secret",
        "cookie-secret",
        "local-secret",
    ] {
        assert!(!log_receipts.contains(secret));
    }

    first
        .open_page(&PageSource::File(fixture.root.join("file.html")), 10_000)
        .await
        .expect("file page for honest localStorage exclusion");

    let path = fixture.state_path();
    let saved = first.save_state(&path).await.expect("live state save");
    assert_eq!(saved.cookie_count, 1);
    assert_eq!(saved.origin_count, 1);
    assert_eq!(saved.local_storage_count, 1);
    assert_eq!(saved.pages_read, 1);
    assert_eq!(saved.pages_skipped, 1);
    assert_eq!(saved.file_pages_skipped, 1);
    let saved_receipt = serde_json::to_string(&saved).expect("save receipt");
    for secret in ["cookie-secret", "local-secret"] {
        assert!(!saved_receipt.contains(secret));
    }
    let document: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).expect("credential state file"))
            .expect("Playwright storageState JSON");
    assert!(document["cookies"].as_array().is_some_and(|cookies| {
        cookies
            .iter()
            .any(|cookie| cookie["name"] == "session" && cookie["value"] == "cookie-secret")
    }));
    assert!(
        document["origins"][0]["localStorage"]
            .as_array()
            .is_some_and(|entries| {
                entries
                    .iter()
                    .any(|entry| entry["name"] == "token" && entry["value"] == "local-secret")
            })
    );
    first.close_instance().await;

    let second_launcher = ChromiumInstanceLauncher::new(options);
    let second = second_launcher
        .launch(&LaunchSpec {
            url: None,
            viewport: ViewportSpec::default(),
            timeout_ms: 10_000,
        })
        .await
        .expect("fresh live instance");
    let loaded = second.load_state(&path).await.expect("live state load");
    assert_eq!(loaded.cookie_count, 1);
    assert_eq!(loaded.origin_count, 1);
    assert_eq!(loaded.local_storage_count, 1);
    assert_eq!(loaded.pages_applied, 0);
    let loaded_receipt = serde_json::to_string(&loaded).expect("load receipt");
    assert!(!loaded_receipt.contains("cookie-secret"));
    assert!(!loaded_receipt.contains("local-secret"));

    second
        .navigate_url(&format!("{base}/authenticated.html"), 10_000)
        .await
        .expect("authenticated navigation");
    let authenticated = second
        .snapshot(&SnapshotSpec {
            selector: Some("#auth".to_string()),
            mode: SnapshotMode::Text,
            max_bytes: 100,
            offset: 0,
        })
        .await
        .expect("authenticated snapshot");
    assert_eq!(authenticated.content, "authenticated");
    assert!(!authenticated.truncated);
    second.close_instance().await;
    server.abort();
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn file_dot_segments_snapshot_and_outside_directory_gate() {
    if !matches!(std::env::var("HARNESS_LIVE_BROWSER").as_deref(), Ok("1")) {
        return;
    }
    let Some(options) = live_options() else {
        return;
    };
    let fixture = Fixture::new();
    std::fs::create_dir(fixture.root.join("nested")).expect("nested file grant");
    std::fs::write(
        fixture.root.join("nested/file.html"),
        br#"<!doctype html><title>nested</title><p id="file-page">local file</p>
            <button id="subresource" type="button">outside frame</button><a id="escape" href="../outside.html">escape</a>
            <script>document.getElementById('subresource').onclick = () => {
                const frame = document.createElement('iframe');
                frame.src = '../outside.html';
                document.body.appendChild(frame);
            };</script>"#,
    )
    .expect("nested file fixture");
    std::fs::write(
        fixture.root.join("outside.html"),
        b"<title>outside</title><p>outside</p>",
    )
    .expect("outside file fixture");

    // Fixture::new deliberately retains lexical `..`; the source and grant must both canonicalize.
    let dotted_directory = fixture.root.join("nested/../nested");
    let dotted_file = dotted_directory.join("file.html");
    assert!(dotted_file.to_string_lossy().contains("/../"));
    let canonical_file = std::fs::canonicalize(&dotted_file).expect("canonical nested file");
    let expected_url = file_url_of(&canonical_file);
    let source_url = file_url_of(&dotted_file);
    let grant_url = directory_to_file_url(&dotted_directory);
    assert!(
        source_url.starts_with(&grant_url),
        "source={source_url} grant={grant_url}"
    );
    assert_eq!(source_url, expected_url);

    let launcher = ChromiumInstanceLauncher::new(options);
    let handle = launcher
        .launch(&LaunchSpec {
            url: None,
            viewport: ViewportSpec::default(),
            timeout_ms: 10_000,
        })
        .await
        .expect("file gate live instance");
    handle
        .navigate_source(&PageSource::File(dotted_file), 10_000)
        .await
        .expect("dotted file source must navigate");
    assert_eq!(handle.url().await.expect("source URL"), expected_url);

    let snapshot = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#file-page".to_string()),
            mode: SnapshotMode::Text,
            max_bytes: 100,
            offset: 0,
        })
        .await
        .expect("dotted file snapshot");
    assert_eq!(snapshot.content, "local file");
    assert!(!snapshot.truncated);
    assert_eq!(snapshot.next_offset, 10);
    // Add the outside iframe after the main load so its refusal is observed as subresource news.
    handle
        .click("#subresource", MouseButton::Left, 1, 5_000)
        .await
        .expect("the subresource trigger click succeeds");
    assert_eq!(
        wait_for_blocked(handle.as_ref()).await.as_deref(),
        Some("a file: request left the active file's own directory"),
        "the outside iframe subresource must remain gated"
    );

    // A top-level link to the same outside file is refused too; the granted document stays live.
    handle
        .click("#escape", MouseButton::Left, 1, 5_000)
        .await
        .expect("the click itself succeeds before the gated navigation");
    assert_eq!(
        wait_for_blocked(handle.as_ref()).await.as_deref(),
        Some("a file: request left the active file's own directory")
    );
    assert_eq!(handle.url().await.expect("unchanged URL"), expected_url);
    let after = handle
        .snapshot(&SnapshotSpec {
            selector: Some("#file-page".to_string()),
            mode: SnapshotMode::Text,
            max_bytes: 100,
            offset: 0,
        })
        .await
        .expect("granted document survives refused navigation");
    assert_eq!(after.content, "local file");
    handle.close_instance().await;
}
