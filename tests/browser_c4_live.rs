//! Opt-in real-Chromium C4 identity and Keep-mode cleanup evidence.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::chromium::ChromiumInstanceLauncher;
use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::{PageSource, PopupPosture};
use typecrate_harness::tools::ssrf::Resolver;

fn options() -> Option<BrowserOptions> {
    let endpoint = std::env::var("HARNESS_BROWSER_ENDPOINT").ok();
    let executable = std::env::var("HARNESS_BROWSER_EXECUTABLE")
        .ok()
        .or_else(|| {
            ["chromium", "chromium-browser", "google-chrome", "chrome"]
                .into_iter()
                .find(|candidate| {
                    std::process::Command::new(candidate)
                        .arg("--version")
                        .output()
                        .map(|output| output.status.success())
                        .unwrap_or(false)
                })
                .map(PathBuf::from)
                .map(|path| path.to_string_lossy().into_owned())
        });
    if endpoint.is_none() && executable.is_none() {
        return None;
    }
    Some(BrowserOptions {
        endpoint,
        executable,
        headless: true,
        no_sandbox: true,
        allow_private_hosts: true,
        allowed_hosts: vec![],
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 30_000,
        max_concurrency: 2,
        max_instances: 4,
    })
}

fn registry(options: BrowserOptions) -> Arc<BrowserRegistry<ChromiumInstanceLauncher>> {
    Arc::new(BrowserRegistry::new_legacy(
        Arc::new(ChromiumInstanceLauncher::new(options)),
        GatePosture {
            allow_private_hosts: true,
            allowed_hosts: vec![],
            resolver: Resolver::unavailable(),
        },
        4,
    ))
}

async fn start_keep(options: BrowserOptions) -> Arc<BrowserRegistry<ChromiumInstanceLauncher>> {
    let registry = registry(options);
    registry
        .start_with_popup_posture(InstanceRequest::default(), PopupPosture::Keep)
        .await
        .expect("Keep-mode blank start");
    registry
}

fn blank() -> PageSource {
    PageSource::Html {
        html: String::new(),
        base_url: None,
    }
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn keep_mode_cap_and_open_page_cleanup_leave_no_internal_popup() {
    let Some(options) = options() else { return };
    let registry = start_keep(options).await;

    let pending_registry = Arc::clone(&registry);
    let pending = tokio::spawn(async move {
        pending_registry
            .open_page("browser-1", blank(), 10_000)
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    pending.abort();
    let _ = pending.await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 1);
    assert!(
        registry
            .popup_opened("browser-1")
            .await
            .expect("opened")
            .is_empty()
    );

    while registry.pages("browser-1").await.expect("pages").len() < 8 {
        registry
            .open_page("browser-1", blank(), 5_000)
            .await
            .expect("fill Keep-mode page cap");
    }
    let error = registry
        .open_page("browser-1", blank(), 5_000)
        .await
        .expect_err("Keep-mode cap refusal");
    assert!(error.to_string().contains("at most 8 pages"), "{error}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 8);
    assert!(
        registry
            .popup_opened("browser-1")
            .await
            .expect("opened")
            .is_empty()
    );

    // A real popup cannot be adopted into a full ledger; its detached registration/close work must
    // finish without adding a page or a popupOpened receipt.
    registry
        .navigate(
            "browser-1",
            InstanceRequest {
                html: Some((
                    "<!doctype html><script>window.open('about:blank')</script>".to_string(),
                    None,
                )),
                timeout_ms: 5_000,
                ..InstanceRequest::default()
            },
        )
        .await
        .expect("popup at cap navigation");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 8);
    assert!(
        registry
            .popup_opened("browser-1")
            .await
            .expect("opened")
            .is_empty()
    );

    let pages = registry.pages("browser-1").await.expect("pages");
    let removable = pages.last().expect("nonprimary page").id.clone();
    registry
        .kill_page("browser-1", &removable)
        .await
        .expect("free cap slot");
    registry
        .open_page("browser-1", blank(), 5_000)
        .await
        .expect("open after Keep-mode cleanup");
    assert_eq!(registry.pages("browser-1").await.expect("pages").len(), 8);
    registry.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn keep_mode_preserves_a_normal_popup() {
    let Some(options) = options() else { return };
    let registry = start_keep(options).await;
    registry
        .navigate(
            "browser-1",
            InstanceRequest {
                html: Some((
                    "<!doctype html><script>window.open('about:blank')</script>".to_string(),
                    None,
                )),
                timeout_ms: 5_000,
                ..InstanceRequest::default()
            },
        )
        .await
        .expect("normal popup navigation");

    for _ in 0..100 {
        if registry.pages("browser-1").await.expect("pages").len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let pages = registry.pages("browser-1").await.expect("pages");
    assert_eq!(
        pages.len(),
        2,
        "normal Keep-mode popup was not adopted: {pages:?}"
    );
    let opened = registry.popup_opened("browser-1").await.expect("opened");
    assert_eq!(
        opened.len(),
        1,
        "expected one normal popup receipt: {opened:?}"
    );
    let popup = pages.iter().find(|page| !page.primary).expect("popup page");
    assert_eq!(opened[0].page_id, popup.id);
    assert_eq!(opened[0].url, "about:blank");
    registry.dispose().await;
}

#[tokio::test]
#[ignore = "requires Chromium; opt in with HARNESS_LIVE_BROWSER=1"]
async fn short_open_page_deadlines_reconcile_before_response_publication() {
    let Some(options) = options() else { return };
    let registry = start_keep(options).await;
    for _ in 0..6 {
        let _ = registry.open_page("browser-1", blank(), 1).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            registry.pages("browser-1").await.expect("pages").len(),
            1,
            "lost createTarget response left an internal page"
        );
        assert!(
            registry
                .popup_opened("browser-1")
                .await
                .expect("opened")
                .is_empty()
        );
    }
    registry.dispose().await;
}
