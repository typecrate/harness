//! Regression tests for the unbounded Chromium launch/connect wait.
//!
//! A TCP peer that accepts the connection but never writes an HTTP response models the
//! failure mode in `chromiumoxide`: `Browser::connect` has no timeout of its own. The
//! harness must bound that await with the caller's launch/operation timeout.

use std::time::Duration;

use typecrate_harness::config::BrowserOptions;
use typecrate_harness::tools::browser::capture::{
    ColorScheme, PageSource, ViewportSpec, WaitUntil,
};
use typecrate_harness::tools::browser::chromium::{ChromiumEngine, ChromiumInstanceLauncher};
use typecrate_harness::tools::browser::{BrowserEngine, InstanceLauncher, LaunchSpec, OpenRequest};

fn options(endpoint: String) -> BrowserOptions {
    BrowserOptions {
        executable: None,
        endpoint: Some(endpoint),
        headless: true,
        no_sandbox: false,
        allow_private_hosts: true,
        allowed_hosts: Vec::new(),
        max_bytes: 0,
        max_tiles: 4,
        timeout_ms: 100,
        max_concurrency: 1,
        max_instances: 1,
    }
}

async fn silent_http_endpoint() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("address").port();
    let server = tokio::spawn(async move {
        let (_socket, _) = listener.accept().await.expect("accept");
        tokio::time::sleep(Duration::from_secs(60)).await;
    });

    (format!("http://127.0.0.1:{port}"), server)
}

#[tokio::test]
async fn capture_open_times_out_when_the_endpoint_never_answers() {
    let (endpoint, server) = silent_http_endpoint().await;
    let engine = ChromiumEngine::new(options(endpoint));
    let request = OpenRequest {
        source: PageSource::Html {
            html: "<p>probe</p>".to_owned(),
            base_url: None,
        },
        viewport: ViewportSpec::default(),
        wait_until: WaitUntil::Load,
        delay_ms: 0,
        color_scheme: ColorScheme::Light,
        timeout_ms: 100,
    };

    let result = tokio::time::timeout(Duration::from_secs(2), engine.open(&request)).await;
    server.abort();

    let error = match result {
        Ok(Err(error)) => error,
        Ok(Ok(_)) => panic!("the non-responding endpoint unexpectedly opened a session"),
        Err(_) => panic!("open remained pending beyond the probe bound"),
    };
    assert!(error.0.contains("100 ms"), "unexpected error: {}", error.0);
}

#[tokio::test]
async fn instance_launch_times_out_when_the_endpoint_never_answers() {
    let (endpoint, server) = silent_http_endpoint().await;
    let launcher = ChromiumInstanceLauncher::new(options(endpoint));
    let spec = LaunchSpec {
        url: None,
        viewport: ViewportSpec::default(),
        timeout_ms: 100,
    };

    let result = tokio::time::timeout(Duration::from_secs(2), launcher.launch(&spec)).await;
    server.abort();

    let error = match result {
        Ok(Err(error)) => error,
        Ok(Ok(_)) => panic!("the non-responding endpoint unexpectedly launched an instance"),
        Err(_) => panic!("instance launch remained pending beyond the probe bound"),
    };
    assert!(error.0.contains("100 ms"), "unexpected error: {}", error.0);
}
