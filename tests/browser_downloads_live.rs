//! Opt-in real-Chromium T6 coverage for per-context download denial and attempt receipts.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, ClickSpec, InstanceRequest};
use typecrate_harness::tools::browser::{MouseButton, PageSource};
use typecrate_harness::tools::ssrf::Resolver;
use typecrate_harness::tools::surface::insert_interaction_extras;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = typecrate_harness::package_root::repo_root()
            .join("Temp/T6")
            .join(format!("downloads-live-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("approved T6 download directory");
        Self(root)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn live_options() -> Option<BrowserOptions> {
    if std::env::var("HARNESS_LIVE_BROWSER").as_deref() != Ok("1") {
        return None;
    }
    Some(BrowserOptions {
        endpoint: std::env::var("HARNESS_BROWSER_ENDPOINT").ok(),
        executable: Some(
            std::env::var("HARNESS_BROWSER_EXECUTABLE").unwrap_or_else(|_| "chrome".to_string()),
        ),
        headless: true,
        no_sandbox: true,
        allow_private_hosts: true,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 2,
    })
}

fn click_spec(selector: &str) -> ClickSpec {
    ClickSpec {
        selector: selector.to_string(),
        button: MouseButton::Left,
        double_click: false,
        modifiers: Default::default(),
        timeout_ms: 5_000,
    }
}

fn projected_attempts(report: &typecrate_harness::tools::browser::InteractionReport) -> Value {
    let mut object = json!({}).as_object().expect("receipt object").clone();
    insert_interaction_extras(&mut object, report);
    object
        .get("downloadAttempts")
        .cloned()
        .unwrap_or(Value::Null)
}

fn assert_no_file_named(root: &Path, name: &str) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_dir() && !kind.is_symlink() {
            if matches!(
                entry.file_name().to_string_lossy().as_ref(),
                ".git" | ".rust" | "node_modules" | "Temp"
            ) {
                continue;
            }
            assert_no_file_named(&path, name);
        } else {
            assert_ne!(
                entry.file_name().to_string_lossy(),
                name,
                "unexpected downloaded file outside the approved empty T6 directory: {}",
                path.display()
            );
        }
    }
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn live_denied_downloads_are_attributed_without_saving_files() {
    let Some(options) = live_options() else {
        return;
    };
    let scratch = Scratch::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("T6 HTTP listener");
    let address = listener.local_addr().expect("T6 HTTP address");
    let base = format!("http://{address}");
    let first_name = format!("t6-denied-{}.txt", std::process::id());
    let second_name = format!("t6-second-{}.txt", std::process::id());

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let first_html = format!(
        "<!doctype html><a id=\"download\" href=\"http://user:password@{address}/payload.txt?token=download-secret#fragment-secret\" download=\"{first_name}\">download</a><button id=\"noop\">noop</button>"
    );
    let second_html = format!(
        "<!doctype html><a id=\"download\" href=\"{base}/second.txt?token=second-secret#second-fragment\" download=\"{second_name}\">download</a>"
    );
    let server_first_name = first_name.clone();
    let server_second_name = second_name.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let first_html = first_html.clone();
            let second_html = second_html.clone();
            let first_name = server_first_name.clone();
            let second_name = server_second_name.clone();
            tokio::spawn(async move {
                let mut buffer = [0_u8; 4096];
                let Ok(read) = socket.read(&mut buffer).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&buffer[..read]);
                let path = request.split_whitespace().nth(1).unwrap_or("/");
                let (content_type, body, disposition) = if path.starts_with("/page1.html") {
                    ("text/html", first_html.into_bytes(), None)
                } else if path.starts_with("/page2.html") {
                    ("text/html", second_html.into_bytes(), None)
                } else if path.starts_with("/payload.txt") {
                    (
                        "text/plain",
                        b"denied probe bytes".to_vec(),
                        Some(format!("attachment; filename=\"{first_name}\"")),
                    )
                } else if path.starts_with("/second.txt") {
                    (
                        "text/plain",
                        b"denied probe bytes".to_vec(),
                        Some(format!("attachment; filename=\"{second_name}\"")),
                    )
                } else {
                    ("text/plain", b"not found".to_vec(), None)
                };
                let mut header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
                    body.len()
                );
                if let Some(disposition) = disposition {
                    header.push_str(&format!("Content-Disposition: {disposition}\r\n"));
                }
                header.push_str("\r\n");
                let _ = socket.write_all(header.as_bytes()).await;
                let _ = socket.write_all(&body).await;
            });
        }
    });

    let launcher = Arc::new(ChromiumInstanceLauncher::new(options));
    let registry = BrowserRegistry::new_legacy(
        launcher,
        GatePosture {
            allow_private_hosts: true,
            allowed_hosts: Vec::new(),
            resolver: Resolver::unavailable(),
        },
        2,
    );
    registry
        .start(InstanceRequest {
            url: Some(format!(
                "{base}/page1.html?token=parent-secret#parent-fragment"
            )),
            timeout_ms: 10_000,
            ..InstanceRequest::default()
        })
        .await
        .expect("start first live page");
    let second = registry
        .open_page(
            "browser-1",
            PageSource::Url(format!("{base}/page2.html")),
            10_000,
        )
        .await
        .expect("open second live page");

    let first = registry
        .click("browser-1", &click_spec("#download"))
        .await
        .expect("denied first-page download click");
    assert_eq!(
        projected_attempts(&first),
        json!([{
            "state": "cancelled",
            "denied": true,
            "url": format!("{base}/payload.txt"),
            "suggestedFilename": first_name.clone(),
            "receivedBytes": 0,
            "totalBytes": 18
        }])
    );

    let second_report = registry
        .click_page("browser-1", &second.id, &click_spec("#download"))
        .await
        .expect("denied second-page download click");
    assert_eq!(
        projected_attempts(&second_report),
        json!([{
            "state": "cancelled",
            "denied": true,
            "url": format!("{base}/second.txt"),
            "suggestedFilename": second_name.clone(),
            "receivedBytes": 0,
            "totalBytes": 18
        }])
    );

    let clean = registry
        .click("browser-1", &click_spec("#noop"))
        .await
        .expect("clean operation after downloads");
    assert!(clean.download_attempts.is_empty());

    // Deny writes no bytes anywhere. The approved directory remains empty, and unique suggested
    // names are absent from the repository and standard per-user download locations.
    assert_eq!(
        std::fs::read_dir(&scratch.0)
            .expect("approved T6 directory")
            .count(),
        0
    );
    let repo = typecrate_harness::package_root::repo_root();
    assert_no_file_named(&repo, &first_name);
    assert_no_file_named(&repo, &second_name);
    assert_no_file_named(&repo.join("Temp/T6"), &first_name);
    assert_no_file_named(&repo.join("Temp/T6"), &second_name);
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        for directory in [home.join("Downloads"), home.join(".local/share/downloads")] {
            assert!(!directory.join(&first_name).exists());
            assert!(!directory.join(&second_name).exists());
        }
    }

    registry.dispose().await;
    server.abort();
}
