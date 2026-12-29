//! S10 deterministic storageState JSON, bounded filesystem, symlink/mode, script-escaping, and
//! fresh-stub-instance round trips. Every fixture is rooted at repo `Temp/A43`; no OS temp is used.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use typecrate_harness::tools::browser::gate::GatePosture;
use typecrate_harness::tools::browser::instances::{BrowserRegistry, InstanceRequest};
use typecrate_harness::tools::browser::logs::LogKind;
use typecrate_harness::tools::browser::state::{
    BrowserStorageState, STATE_JSON_MAX_BYTES, STATE_MAX_COOKIES, STATE_MAX_ENTRIES_PER_ORIGIN,
    STATE_MAX_ORIGINS, STATE_PATH_MAX_BYTES, StateCookie, StateEntry, StateOrigin, StateSameSite,
    read_storage_state, storage_initialization_script, storage_origin_for_url, write_storage_state,
};
use typecrate_harness::tools::browser::stub::StubLauncher;
use typecrate_harness::tools::browser::{InstanceLauncher, LaunchSpec, PageSource};
use typecrate_harness::tools::ssrf::Resolver;

static FIXTURE_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let sequence = FIXTURE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/A43/state")
            .join(format!("{}-{sequence}", std::process::id()));
        std::fs::create_dir_all(&root).expect("fixture root");
        Self { root }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }

    fn write(&self, name: &str, contents: &[u8]) -> PathBuf {
        let path = self.path(name);
        std::fs::write(&path, contents).expect("fixture write");
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn cookie(name: &str, value: &str) -> StateCookie {
    StateCookie {
        name: name.to_string(),
        value: value.to_string(),
        domain: "example.test".to_string(),
        path: "/".to_string(),
        expires: 1_893_456_000.0,
        http_only: true,
        secure: true,
        same_site: Some(StateSameSite::Lax),
    }
}

fn sample_state() -> BrowserStorageState {
    BrowserStorageState {
        cookies: vec![cookie("session", "cookie-secret")],
        origins: vec![StateOrigin {
            origin: "https://example.test".to_string(),
            local_storage: vec![
                StateEntry {
                    name: "token".to_string(),
                    value: "local-secret".to_string(),
                },
                StateEntry {
                    name: "quote\"\\\n\u{2028}__proto__".to_string(),
                    value: "value-secret'\u{2029}".to_string(),
                },
            ],
        }],
    }
}

fn posture() -> GatePosture {
    GatePosture {
        allow_private_hosts: false,
        allowed_hosts: Vec::new(),
        resolver: Resolver::unavailable(),
    }
}

#[test]
fn playwright_json_round_trip_and_initializer_escaping_are_exact() {
    let fixture = Fixture::new();
    let path = fixture.path("state.json");
    let state = sample_state();
    write_storage_state(&path, &state).expect("save state");
    let decoded = read_storage_state(&path).expect("read state");
    assert_eq!(decoded, state);

    let document: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).expect("state bytes")).expect("JSON value");
    assert_eq!(document["cookies"].as_array().map(Vec::len), Some(1));
    assert_eq!(document["origins"].as_array().map(Vec::len), Some(1));
    assert_eq!(document["cookies"][0]["name"], "session");
    assert_eq!(document["cookies"][0]["value"], "cookie-secret");
    assert_eq!(document["cookies"][0]["sameSite"], "Lax");
    assert_eq!(document["origins"][0]["localStorage"][0]["name"], "token");
    assert_eq!(
        document["origins"][0]["localStorage"][0]["value"],
        "local-secret"
    );

    let script = storage_initialization_script(&state).expect("initializer");
    assert!(script.contains("JSON.parse"));
    assert!(script.contains("__proto__"));
    assert!(!script.contains('\u{2028}'));
    assert!(!script.contains('\u{2029}'));
    assert_eq!(
        storage_origin_for_url("https://user:password@example.test:444/a/path?q=secret#fragment"),
        Some("https://example.test:444".to_string())
    );
    assert_eq!(storage_origin_for_url("file:///tmp/private.html"), None);
}

#[test]
fn filesystem_rejects_directories_nul_non_utf8_oversize_and_long_paths() {
    let fixture = Fixture::new();
    assert!(read_storage_state(&fixture.root).is_err());
    assert!(write_storage_state(&fixture.root, &sample_state()).is_err());

    let non_utf8 = fixture.write("non-utf8.json", &[0xff, 0xfe]);
    assert!(read_storage_state(&non_utf8).is_err());
    let nul = fixture.write("nul.json", b"{\0}");
    assert!(read_storage_state(&nul).is_err());
    let oversized = fixture.write("oversized.json", &vec![b' '; STATE_JSON_MAX_BYTES + 1]);
    assert!(read_storage_state(&oversized).is_err());

    let long = PathBuf::from("x".repeat(STATE_PATH_MAX_BYTES + 1));
    assert!(read_storage_state(&long).is_err());
    assert!(write_storage_state(&long, &sample_state()).is_err());
    let nul_path = PathBuf::from("bad\0path.json");
    assert!(read_storage_state(&nul_path).is_err());
}

#[cfg(unix)]
#[test]
fn symlink_files_and_parent_directories_are_rejected() {
    use std::os::unix::fs::symlink;

    let fixture = Fixture::new();
    let real = fixture.path("real.json");
    write_storage_state(&real, &sample_state()).expect("real state");
    let link = fixture.path("link.json");
    symlink(&real, &link).expect("file symlink");
    assert!(read_storage_state(&link).is_err());
    assert!(write_storage_state(&link, &sample_state()).is_err());
    assert!(
        std::fs::symlink_metadata(&link)
            .expect("link metadata")
            .file_type()
            .is_symlink()
    );

    let real_directory = fixture.path("real-directory");
    std::fs::create_dir(&real_directory).expect("real directory");
    let directory_link = fixture.path("directory-link");
    symlink(&real_directory, &directory_link).expect("directory symlink");
    let nested = directory_link.join("state.json");
    assert!(read_storage_state(&nested).is_err());
    assert!(write_storage_state(&nested, &sample_state()).is_err());
}

#[cfg(unix)]
#[test]
fn atomic_save_uses_0600_for_new_files_and_preserves_existing_mode() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = Fixture::new();
    let path = fixture.path("state.json");
    write_storage_state(&path, &sample_state()).expect("new state");
    assert_eq!(
        std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).expect("chmod");
    let mut updated = sample_state();
    updated.cookies[0].value = "updated-secret".to_string();
    write_storage_state(&path, &updated).expect("replace state");
    assert_eq!(
        std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777,
        0o640
    );
    assert_eq!(read_storage_state(&path).expect("updated state"), updated);
    let temporary_files = std::fs::read_dir(&fixture.root)
        .expect("fixture directory")
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with(".browser-state-")
        })
        .count();
    assert_eq!(temporary_files, 0);
}

#[test]
fn cookie_origin_and_entry_count_bounds_are_enforced_on_write_and_read() {
    let fixture = Fixture::new();
    let path = fixture.path("bounded.json");

    let mut too_many_cookies = sample_state();
    too_many_cookies.cookies = (0..=STATE_MAX_COOKIES)
        .map(|index| cookie(&format!("cookie-{index}"), "secret"))
        .collect();
    assert!(write_storage_state(&path, &too_many_cookies).is_err());
    let encoded = serde_json::to_vec(&too_many_cookies).expect("cookie JSON");
    let input = fixture.write("too-many-cookies.json", &encoded);
    assert!(read_storage_state(&input).is_err());

    let mut too_many_origins = sample_state();
    too_many_origins.origins = (0..=STATE_MAX_ORIGINS)
        .map(|index| StateOrigin {
            origin: format!("http://origin-{index}.test"),
            local_storage: Vec::new(),
        })
        .collect();
    assert!(write_storage_state(&path, &too_many_origins).is_err());

    let mut too_many_entries = sample_state();
    too_many_entries.origins[0].local_storage = (0..=STATE_MAX_ENTRIES_PER_ORIGIN)
        .map(|index| StateEntry {
            name: format!("key-{index}"),
            value: "secret".to_string(),
        })
        .collect();
    assert!(write_storage_state(&path, &too_many_entries).is_err());
}

#[tokio::test]
async fn stub_save_load_round_trips_into_a_fresh_instance_without_receipt_credentials() {
    let fixture = Fixture::new();
    let path = fixture.path("round-trip.json");
    let state = sample_state();

    let first_launcher = StubLauncher::default();
    let first = first_launcher
        .launch(&LaunchSpec {
            url: Some("https://example.test/login".to_string()),
            ..LaunchSpec::default()
        })
        .await
        .expect("first stub");
    let first_handle = first_launcher
        .last_handle
        .lock()
        .expect("last handle")
        .clone()
        .expect("first handle");
    first_handle.script_storage_state(state.clone());
    let saved = first.save_state(&path).await.expect("stub save");
    assert_eq!(saved.cookie_count, 1);
    assert_eq!(saved.origin_count, 1);
    assert_eq!(saved.local_storage_count, 2);
    assert_eq!(saved.pages_read, 1);
    assert_eq!(saved.pages_skipped, 0);
    assert_eq!(saved.file_pages_skipped, 0);
    let saved_receipt = serde_json::to_string(&saved).expect("save receipt");
    for secret in ["cookie-secret", "local-secret", "value-secret"] {
        assert!(!saved_receipt.contains(secret));
    }
    first.close_instance().await;

    let second_launcher = StubLauncher::default();
    let second = second_launcher
        .launch(&LaunchSpec {
            url: Some("https://example.test/authenticated".to_string()),
            ..LaunchSpec::default()
        })
        .await
        .expect("fresh stub");
    let loaded = second.load_state(&path).await.expect("fresh load");
    assert_eq!(loaded.cookie_count, 1);
    assert_eq!(loaded.origin_count, 1);
    assert_eq!(loaded.local_storage_count, 2);
    assert_eq!(loaded.pages_applied, 1);
    let loaded_receipt = serde_json::to_string(&loaded).expect("load receipt");
    assert!(!loaded_receipt.contains("cookie-secret"));
    assert!(!loaded_receipt.contains("local-secret"));
    let second_handle = second_launcher
        .last_handle
        .lock()
        .expect("last handle")
        .clone()
        .expect("second handle");
    assert_eq!(second_handle.storage_state(), state);
    second.close_instance().await;
}

#[tokio::test]
async fn registry_page_selection_shares_instance_logs_and_context_state() {
    let fixture = Fixture::new();
    let path = fixture.path("selection.json");
    let launcher = Arc::new(StubLauncher::default());
    let registry = BrowserRegistry::new_legacy(launcher.clone(), posture(), 2);
    registry
        .start(InstanceRequest {
            url: Some("https://example.test/login".to_string()),
            ..InstanceRequest::default()
        })
        .await
        .expect("registry start");
    let stub = launcher
        .last_handle
        .lock()
        .expect("last handle")
        .clone()
        .expect("root stub");
    stub.script_storage_state(sample_state());
    stub.record_log(LogKind::Console, "selected-console", None);

    let saved = registry
        .state_save_page("browser-1", "page-1", &path)
        .await
        .expect("selected save");
    assert_eq!(saved.origin_count, 1);
    let loaded = registry
        .state_load_page("browser-1", "page-1", &path)
        .await
        .expect("selected load");
    assert_eq!(loaded.pages_applied, 1);
    assert_eq!(stub.storage_state(), sample_state());

    let logs = registry
        .logs_page("browser-1", "page-1", LogKind::Console, None)
        .await
        .expect("selected logs");
    assert_eq!(logs.entries.len(), 1);
    assert_eq!(logs.entries[0].message, "selected-console");

    let second = registry
        .open_page(
            "browser-1",
            PageSource::Url("https://example.test/second".to_string()),
            1000,
        )
        .await
        .expect("second page");
    assert_eq!(second.id, "page-2");
    let pages = registry.pages("browser-1").await.expect("pages");
    assert_eq!(pages.len(), 2);
    assert!(pages[0].primary);
    assert!(!pages[1].primary);
    registry.dispose().await;
}
