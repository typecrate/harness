//! A29-addendum: memory tool paths and runtime-identity lifecycle.
//!
//! This is one sequential integration test because the runtime and tool-settings registries are
//! process-static. Each Cargo integration-test binary has its own process, so the exact cache counts
//! below cannot be moved by another test binary.

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::json;
use tokio_util::sync::CancellationToken;

use typecrate_harness::config::ServerConfig;
use typecrate_harness::package_root;
use typecrate_harness::persistence;
use typecrate_harness::ports::{
    ToolCallOrigin, ToolExecCtx, ToolExecOutcome, ToolPolicy, ToolRuntime,
};
use typecrate_harness::runtime::{self, RuntimeRoot};
use typecrate_harness::server;
use typecrate_harness::tools::{self, ToolRegistry, web};

/// Removes the scratch tree even when an assertion fails.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = package_root::repo_root()
            .join("Temp")
            .join("A29-addendum")
            .join(format!("memory-tool-lifecycle-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("the A29 scratch root is creatable");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Writes a valid durable document with one disabled tool at a memory root's naming hint. The
/// memory runtime must not restore or rewrite this fixture.
fn write_durable_settings_fixture(root: &Path) {
    let mut database = persistence::HarnessDatabase {
        version: persistence::HARNESS_DATABASE_VERSION,
        ..Default::default()
    };
    database.extra.insert(
        persistence::TOOL_SETTINGS_MEMBER.to_owned(),
        persistence::tool_settings_member_value(&["fetch".to_owned()])
            .expect("a non-empty deny list has a document member"),
    );
    persistence::write_harness_database(root, &database, "a29-memory-lifecycle")
        .expect("the durable settings fixture is writable");
}

/// Executes the download door without a network: a missing downloads root must refuse before the
/// destination or transfer can create an artifact.
async fn download_without_destination(registry: &ToolRegistry) -> ToolExecOutcome {
    registry
        .execute(ToolExecCtx {
            run_options: None,
            agent: Default::default(),
            thread_id: String::new(),
            run_depth: 0,
            agent_runs: None,
            name: "download".to_owned(),
            arguments: json!({ "url": "http://127.0.0.1:9/download.bin" }),
            call_id: "a29-download".to_owned(),
            session_id: Some("memory-session".to_owned()),
            cwd: package_root::repo_root().join("Temp"),
            signal: CancellationToken::new(),
            policy: ToolPolicy::default(),
            action_host: None,
            task_host: None,
            browser: None,
            ledger: None,
            origin: ToolCallOrigin::Manual,
            discovery: None,
            delegation: None,
            run_scope: String::new(),
        })
        .await
}

#[tokio::test]
async fn memory_tools_and_identities_leave_no_durable_artifacts() {
    let scratch = Scratch::new();
    runtime::clear_runtime_cache();

    let first = RuntimeRoot::memory_with_hint(scratch.0.join("shared-hint"));
    let second = RuntimeRoot::memory_with_hint(scratch.0.join("shared-hint"));
    assert_ne!(first.path(), second.path());
    assert!(!first.path().exists());
    assert!(!second.path().exists());

    let first_runtime = runtime::runtime_for_with_root(&first, ServerConfig::default())
        .expect("the first memory runtime builds");
    let second_runtime = runtime::runtime_for_with_root(&second, ServerConfig::default())
        .expect("the second memory runtime builds");
    assert_eq!(runtime::cached_runtimes().len(), 2);

    // Tool-settings reads and writes use memory-only state. The two UUID identities never share a
    // deny list, revision counter, or filesystem directory.
    assert!(tools::settings::enabled(first.path(), "shell"));
    assert_eq!(tools::settings::revision(first.path()), 0);
    assert_eq!(
        tools::settings::set_enabled(first.path(), "shell", false),
        (vec!["shell".to_owned()], 1)
    );
    assert!(!tools::settings::enabled(first.path(), "shell"));
    assert!(tools::settings::enabled(second.path(), "shell"));
    assert_eq!(tools::settings::revision(second.path()), 0);
    assert!(!first.path().exists());
    assert!(!second.path().exists());

    let outcome = download_without_destination(&first_runtime.tools).await;
    assert!(!outcome.ok);
    let expected = format!(
        "Tool \"download\" failed: {}",
        web::DOWNLOAD_SESSION_REQUIRED
    );
    assert_eq!(outcome.error.as_deref(), Some(expected.as_str()));
    assert!(!first.path().join("harness/sessions").exists());
    assert!(!second.path().exists());

    // A durable document at a memory hint is invisible to the memory settings reader, but the
    // durable handle can still read it. Memory construction and reads leave that document intact.
    let fixture = RuntimeRoot::memory_with_hint(scratch.0.join("durable-fixture"));
    write_durable_settings_fixture(fixture.path());
    let index = persistence::index_file_path(fixture.path());
    let before = fs::read(&index).expect("the durable index fixture is readable");
    let fixture_runtime = runtime::runtime_for_with_root(&fixture, ServerConfig::default())
        .expect("the memory runtime ignores the durable fixture");
    assert!(tools::settings::enabled(fixture.path(), "fetch"));
    assert!(!tools::settings::ToolSettings::at(fixture.path()).enabled("fetch"));
    assert_eq!(
        fs::read(&index).expect("the index remains readable"),
        before
    );
    assert!(!fixture.path().join("harness/sessions").exists());
    assert!(!fixture.path().join("harness/agents.json").exists());
    assert_eq!(runtime::cached_runtimes().len(), 3);

    runtime::evict_runtime_root(&fixture);
    drop(fixture_runtime);
    assert_eq!(runtime::cached_runtimes().len(), 2);
    fs::remove_dir_all(fixture.path()).expect("the durable fixture is removable");

    // Explicit eviction removes only the selected cache entry and leaves the other memory runtime
    // and the in-flight Arc usable. Rebuilding reactivates the same memory identity.
    runtime::evict_runtime_root(&first);
    assert_eq!(runtime::cached_runtimes().len(), 1);
    assert!(runtime::cached_runtime_root(&second).is_some());
    first_runtime
        .save_agents()
        .expect("the in-flight memory Arc remains usable");
    assert!(!first.path().exists());
    let rebuilt = runtime::runtime_for_with_root(&first, ServerConfig::default())
        .expect("the evicted memory identity rebuilds");
    drop(rebuilt);
    assert_eq!(runtime::cached_runtimes().len(), 2);

    // Host close drains every cached memory root and prunes the active cache. Durable flush behavior
    // is untouched; the Arc handles themselves remain valid for the duration of this test.
    server::begin_shutdown_all();
    assert_eq!(runtime::cached_runtimes().len(), 0);
    server::flush_all().expect("the final memory flush succeeds");
    assert_eq!(runtime::cached_runtimes().len(), 0);
    first_runtime
        .save_agents()
        .expect("the in-flight Arc survives cache eviction");
    second_runtime
        .save_agents()
        .expect("the second in-flight Arc survives cache eviction");
    assert!(!first.path().exists());
    assert!(!second.path().exists());

    // Dropping the last root handles and runtime Arcs prunes the weak lookup identities too. A later
    // path-only lookup therefore cannot resurrect a closed memory root as a durable default.
    let first_path = first.path().to_path_buf();
    let second_path = second.path().to_path_buf();
    drop(first_runtime);
    drop(second_runtime);
    drop(first);
    drop(second);
    drop(fixture);
    assert!(matches!(
        RuntimeRoot::from_path(&first_path),
        RuntimeRoot::Durable(_)
    ));
    assert!(matches!(
        RuntimeRoot::from_path(&second_path),
        RuntimeRoot::Durable(_)
    ));
}
