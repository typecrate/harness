//! T26/W13 — the persistence v2 pins: the shard layout, the ordered commit and its failure
//! prefix, the erase recursion, the path grammar, the v1 coexistence stance, the `rollback`
//! journal record, and the `agents.json` document shape.
//!
//! SHAPE AUTHORITY: `packages/underload/harness/src/server/persistence.ts` (v2, `:1-3608`) and
//! `src/server/journal.ts` (the rollback record, `:130-171`, `:343-406`, `:546-556`, `:256-265`).
//!
//! FIXTURE NOTE (stated, per the brief): the repo's vendored recorded-TS fixtures contain NO v2
//! tree - `tests/fixtures/lane-compaction/durable/state.json` is a v1 single-file document
//! (`"version": 1` at its root, captured 2026-11-11, before the shard split), and no other
//! fixture carries `index.json`. The v2 shape authority is therefore `persistence.ts` itself;
//! the v1 fixture still proves the coexistence stance end to end through `tests/context_lane.rs`
//! (a v1-era document fed through the v2 reader).
//!
//! Every fixture lives under the repo `Temp/typecrate-harness/persistence-v2/<pid>-<n>-<test>/`
//! (repo rule: scratch stays inside the repository) and is removed when the guard drops.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use typecrate_harness::{
    journal::{
        HarnessJournal, JournalEventRecord, JournalProblem, JournalProblemKind,
        JournalRollbackEntry, JournalRollbackRecord, journal_line,
    },
    persistence,
};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// One disposable fixture directory, removed on `Drop`.
struct Fixture {
    directory: PathBuf,
}

impl Fixture {
    /// `<repo-root>/Temp/typecrate-harness/persistence-v2/<pid>-<n>-<test>`.
    fn new(name: &str) -> Self {
        let sequence = FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let directory = typecrate_harness::package_root::repo_root()
            .join("Temp")
            .join("typecrate-harness")
            .join("persistence-v2")
            .join(format!("{}-{sequence}-{name}", std::process::id()));

        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("a fixture directory is creatable");

        Self { directory }
    }

    fn root(&self) -> &Path {
        &self.directory
    }

    /// One readable file inside the tree, as `Value`.
    fn read_json(&self, path: &Path) -> Value {
        serde_json::from_str(
            &std::fs::read_to_string(path)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display())),
        )
        .unwrap_or_else(|error| panic!("{} is JSON: {error}", path.display()))
    }

    /// One session record the writer accepts and the reader's gates pass: `idle`, no turns, and a
    /// `core` whose `threads[]` row carries a transcript to split.
    fn session(id: &str, thread: Option<(&str, Value)>) -> persistence::HarnessSessionRecord {
        let core = match thread {
            Some((thread_id, messages)) => json!({
                "version": 3,
                "threads": [{ "id": thread_id, "messages": messages }],
            }),
            None => json!({ "version": 3 }),
        };

        persistence::HarnessSessionRecord {
            id: id.to_string(),
            status: "idle".to_string(),
            core,
            ..persistence::HarnessSessionRecord::default()
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

// ---------------------------------------------------------------------------
// 1. The layout: index + session record + thread shards + the co-located journal
// ---------------------------------------------------------------------------

/// The on-disk tree matches the reference's v2 layout exactly, and the reader reassembles the
/// one graph the store consumes (`persistence.ts:11-24`).
#[test]
fn the_tree_is_the_reference_v2_layout_and_boot_reassembles_it() {
    let fixture = Fixture::new("layout");
    let transcript = json!([{ "role": "user", "content": "hi" }]);

    let mut database = persistence::HarnessDatabase::default();
    database.sessions.push(Fixture::session(
        "session-layout",
        Some(("thread-1", transcript.clone())),
    ));

    persistence::write_harness_database(fixture.root(), &database, "layout-test")
        .expect("the commit succeeds");

    // THE HEADER: the fixed member set, the session list as `{ id, ordinal }` entries, and the
    // version the writer stamps.
    let index = fixture.read_json(&persistence::index_file_path(fixture.root()));

    assert_eq!(
        index["version"],
        json!(persistence::HARNESS_DATABASE_VERSION)
    );
    assert_eq!(index["version"], json!(2));
    assert!(index["savedAt"].is_number());
    assert_eq!(
        index["sessions"],
        json!([{ "id": "session-layout", "ordinal": 1 }])
    );

    // THE SESSION RECORD: every `core.threads[]` row carries NO `messages` (`persistence.ts:15-19`).
    let session = fixture.read_json(&persistence::session_file_path(
        fixture.root(),
        "session-layout",
    ));

    assert_eq!(session["id"], json!("session-layout"));
    assert_eq!(session["core"]["threads"][0]["id"], json!("thread-1"));
    assert!(
        session["core"]["threads"][0].get("messages").is_none(),
        "the transcript left the session record for its own shard"
    );

    // THE TRANSCRIPT SHARD: `{ version, sessionId, id, messages }` (`persistence.ts:20-21`).
    let shard = fixture.read_json(&persistence::thread_file_path(
        fixture.root(),
        "session-layout",
        "thread-1",
    ));

    assert_eq!(
        shard,
        json!({
            "version": 2,
            "sessionId": "session-layout",
            "id": "thread-1",
            "messages": transcript,
        })
    );

    // THE CO-LOCATION: the journal's directory for a session IS the session shard directory
    // (`persistence.ts:236-246`, `HARNESS_SESSION_DIRECTORY = HARNESS_JOURNAL_DIRECTORY`), so the
    // session's shards, transcripts and `events.jsonl` live in one footprint.
    let journal = HarnessJournal::open(
        &persistence::sessions_dir(fixture.root()),
        "session-layout",
        None,
    )
    .expect("the journal opens");

    assert_eq!(
        journal.directory(),
        persistence::session_dir_path(fixture.root(), "session-layout")
    );

    // BOOT: the reader puts the transcript back on the row that indexes it.
    let loaded = persistence::read_harness_database(fixture.root())
        .expect("the tree loads")
        .expect("the index exists");

    assert_eq!(loaded.sessions.len(), 1);
    assert_eq!(
        loaded.sessions[0].core["threads"][0]["messages"], transcript,
        "the transcript re-attaches to its row verbatim"
    );
}

// ---------------------------------------------------------------------------
// 2. The ordered commit: shards, session record, index LAST - and the failure prefix
// ---------------------------------------------------------------------------

/// A mid-sequence failure leaves the committed prefix consistent with NO index bump, and the
/// next boot reads the prefix cleanly (`persistence.ts:78-89`: the index is the commit point).
///
/// The injection is deterministic and permission-independent: `sessions/<B>/threads` is made a
/// regular FILE, so the first syscall of B's first shard - the shard directory's own creation -
/// fails, after A's shards have committed.
#[test]
fn a_mid_sequence_failure_leaves_the_prefix_consistent_and_no_index_bump() {
    let fixture = Fixture::new("ordered-commit");

    let mut first = persistence::HarnessDatabase::default();
    first.sessions.push(Fixture::session(
        "session-a",
        Some(("thread-1", json!([{ "role": "user", "content": "a" }]))),
    ));

    persistence::write_harness_database(fixture.root(), &first, "commit-test")
        .expect("the first commit succeeds");

    let index_before = fixture.read_json(&persistence::index_file_path(fixture.root()));

    // THE INJECTION: a file where B's thread directory must be.
    let blocked = persistence::threads_dir_path(fixture.root(), "session-b");
    std::fs::create_dir_all(blocked.parent().expect("a session directory"))
        .expect("the session directory is creatable");
    std::fs::write(&blocked, "not a directory").expect("the blocker is writable");

    let mut second = persistence::HarnessDatabase::default();
    second.sessions.push(Fixture::session(
        "session-a",
        Some((
            "thread-1",
            json!([{ "role": "user", "content": "a-prime" }]),
        )),
    ));
    second.sessions.push(Fixture::session(
        "session-b",
        Some(("thread-1", json!([{ "role": "user", "content": "b" }]))),
    ));

    let refused = persistence::write_harness_database(fixture.root(), &second, "commit-test")
        .expect_err("the blocked shard directory refuses the commit");

    assert_eq!(refused.status, 500);
    assert!(
        refused
            .message
            .contains("Could not create the harness database directory"),
        "{}",
        refused.message
    );

    // NO INDEX BUMP: the header is still the first commit's, byte for byte on its members.
    let index_after = fixture.read_json(&persistence::index_file_path(fixture.root()));

    assert_eq!(index_after["savedAt"], index_before["savedAt"]);
    assert_eq!(
        index_after["sessions"],
        json!([{ "id": "session-a", "ordinal": 1 }]),
        "the failed commit named no session the header does not list"
    );

    // THE PREFIX READS CLEANLY: every file the un-bumped header names exists and parses - which
    // is the whole torn-set invariant. Session A's shards committed BEFORE the failure (the order
    // is shards, then the header), so the boot reads the second commit's transcript for A under
    // the first commit's header: the header is the COMMIT POINT, and A was already committed.
    let loaded = persistence::read_harness_database(fixture.root())
        .expect("the prefix loads")
        .expect("the index exists");

    assert_eq!(loaded.sessions.len(), 1);
    assert_eq!(loaded.sessions[0].id, "session-a");
    assert_eq!(
        loaded.sessions[0].core["threads"][0]["messages"],
        json!([{ "role": "user", "content": "a-prime" }]),
        "A's shard committed before the failure; the header never learned about B"
    );
}

// ---------------------------------------------------------------------------
// 3. eraseVanishedShards: the recursion, and what it deliberately keeps
// ---------------------------------------------------------------------------

/// A vanished session loses its `session.json` and its whole `threads/` tree - recursively - while
/// its directory and `events.jsonl` SURVIVE (v1's outcome, `persistence.ts:3492-3495`); a
/// transcript a live session stopped naming loses its file; live shards are untouched.
#[test]
fn erase_removes_vanished_shards_recursively_and_keeps_live_ones() {
    let fixture = Fixture::new("erase");

    let mut first = persistence::HarnessDatabase::default();
    first.sessions.push(Fixture::session(
        "session-a",
        Some(("thread-1", json!([{ "role": "user", "content": "a" }]))),
    ));
    first.sessions.push(Fixture::session(
        "session-b",
        Some(("thread-1", json!([{ "role": "user", "content": "b" }]))),
    ));

    persistence::write_harness_database(fixture.root(), &first, "erase-test")
        .expect("the first commit succeeds");

    // A journal marker inside B's directory: the footprint delete must NOT take the directory
    // itself, because `events.jsonl` lives in it.
    let marker = persistence::session_dir_path(fixture.root(), "session-b").join("events.jsonl");
    std::fs::write(&marker, "journal").expect("the marker is writable");

    let mut second = persistence::HarnessDatabase::default();
    second.sessions.push(Fixture::session(
        "session-a",
        Some(("thread-1", json!([{ "role": "user", "content": "a" }]))),
    ));

    persistence::write_harness_database(fixture.root(), &second, "erase-test")
        .expect("the second commit succeeds");

    // THE VANISHED SESSION: record gone, tree gone, directory + journal kept.
    assert!(
        !persistence::session_file_path(fixture.root(), "session-b").exists(),
        "the vanished session's record is erased"
    );
    assert!(
        !persistence::thread_file_path(fixture.root(), "session-b", "thread-1").exists(),
        "the vanished session's threads tree goes with it"
    );
    assert!(
        !persistence::threads_dir_path(fixture.root(), "session-b").exists(),
        "the recursion removed the tree itself"
    );
    assert!(
        marker.exists(),
        "the session directory and its journal outlive the record"
    );

    // THE LIVE SESSION: untouched, transcript intact.
    assert_eq!(
        fixture.read_json(&persistence::thread_file_path(
            fixture.root(),
            "session-a",
            "thread-1"
        ))["messages"],
        json!([{ "role": "user", "content": "a" }])
    );

    // A transcript a live session STOPPED naming loses its file (the 256-record-cap shape).
    let mut third = persistence::HarnessDatabase::default();
    third.sessions.push(Fixture::session("session-a", None));

    persistence::write_harness_database(fixture.root(), &third, "erase-test")
        .expect("the third commit succeeds");

    assert!(
        !persistence::thread_file_path(fixture.root(), "session-a", "thread-1").exists(),
        "the retired transcript is erased"
    );
    assert!(
        persistence::session_file_path(fixture.root(), "session-a").exists(),
        "the live session's record stands"
    );
}

// ---------------------------------------------------------------------------
// 4. Path grammar: hostile ids never become paths
// ---------------------------------------------------------------------------

/// The two grammars, the two shard-name functions' sentences, and the read/write doors that
/// refuse a traversal id (`persistence.ts:252-274`, `:2638-2665`, `:3227-3242`).
#[test]
fn hostile_ids_are_refused_by_both_grammars() {
    // THE THREAD GRAMMAR: `thread-[1-9][0-9]*`.
    for ok in ["thread-1", "thread-9", "thread-10", "thread-999999"] {
        assert!(
            persistence::thread_id_is_grammar_ok(ok),
            "{ok} is a generated id"
        );
    }

    for bad in [
        "../escape",
        "thread-0",
        "thread-01",
        "thread-",
        "thread-1a",
        "Thread-1",
        "thread-1/2",
        "",
    ] {
        assert!(
            !persistence::thread_id_is_grammar_ok(bad),
            "{bad:?} is not a generated id"
        );
    }

    assert_eq!(
        persistence::thread_shard_name("thread-7").unwrap(),
        "thread-7.json"
    );

    let thread_refusal = persistence::thread_shard_name("../../x").unwrap_err();

    assert_eq!(
        thread_refusal.message,
        "../../x: A thread shard name must be a generated host thread id (\"thread-<n>\"); \
         \"../../x\" cannot be stored as a file."
    );

    // THE SESSION GRAMMAR: `[A-Za-z0-9][A-Za-z0-9._-]*`.
    for ok in [
        "session-1",
        "9lives",
        "a.b_c-d",
        "550e8400-e29b-41d4-a716-446655440000",
    ] {
        assert!(
            persistence::session_id_is_grammar_ok(ok),
            "{ok} is one segment"
        );
    }

    for bad in [
        "../escape",
        ".hidden",
        "-leading",
        "a/b",
        "a\\b",
        "",
        " leading",
    ] {
        assert!(
            !persistence::session_id_is_grammar_ok(bad),
            "{bad:?} is not one safe segment"
        );
    }

    assert_eq!(
        persistence::session_shard_name("session-1").unwrap(),
        "session-1"
    );

    let session_refusal = persistence::session_shard_name("../..").unwrap_err();

    assert_eq!(
        session_refusal.message,
        "../..: A session directory name must be one safe path segment \
         (\"[A-Za-z0-9][A-Za-z0-9._-]*\"); \"../..\" cannot be stored as a file."
    );

    // THE READ DOOR: an index entry naming a traversal id is refused fatally, naming
    // `index.json` (`persistence.ts:3237-3242`).
    let fixture = Fixture::new("grammar-read");
    let state = persistence::state_dir(fixture.root());
    std::fs::create_dir_all(&state).expect("the state directory is creatable");

    std::fs::write(
        persistence::index_file_path(fixture.root()),
        json!({
            "version": 2,
            "savedAt": 0,
            "registry": [],
            "sessions": [{ "id": "../escape", "ordinal": 1 }],
        })
        .to_string(),
    )
    .expect("the index is writable");

    let refusal = persistence::read_harness_database(fixture.root()).unwrap_err();

    assert_eq!(
        refusal.message,
        format!(
            "{}: The harness database has an invalid shape or version: sessions[0] names \
             session \"../escape\", which is not one safe path segment \
             (\"[A-Za-z0-9][A-Za-z0-9._-]*\") and so has no shard directory.",
            persistence::index_file_path(fixture.root()).display()
        )
    );

    // THE WRITE DOOR: the backstop refuses a document the store was handed a traversal id in.
    let mut database = persistence::HarnessDatabase::default();
    database.sessions.push(Fixture::session("../escape", None));

    let refusal = persistence::write_harness_database(fixture.root(), &database, "grammar-write")
        .unwrap_err();

    assert_eq!(
        refusal.message,
        "../escape: A session directory name must be one safe path segment \
         (\"[A-Za-z0-9][A-Za-z0-9._-]*\"); \"../escape\" cannot be stored as a file."
    );
}

// ---------------------------------------------------------------------------
// 5. The v1 stance: a root carrying v1 files starts empty beside them, untouched
// ---------------------------------------------------------------------------

/// v1 `state.json` / `agents.json` are never read, migrated, rewritten, renamed or deleted; the
/// v2 store starts empty beside them and the version reads 2 (`persistence.ts:30-33`).
#[test]
fn a_v1_root_starts_empty_beside_untouched_v1_files() {
    let fixture = Fixture::new("v1-coexistence");

    let state_text = "{\n  \"version\": 1,\n  \"savedAt\": 1700000000000,\n  \"registry\": [],\n  \"sessions\": []\n}\n";
    let agents_text = "{\n  \"version\": 1,\n  \"records\": [{ \"name\": \"research\" }]\n}\n";

    std::fs::create_dir_all(persistence::state_dir(fixture.root())).expect("the state directory");
    std::fs::write(persistence::state_file_path(fixture.root()), state_text)
        .expect("the v1 checkpoint is writable");
    std::fs::write(persistence::agent_file_path(fixture.root()), agents_text)
        .expect("the v1 overlay is writable");

    // EMPTY: no index means first run - the v1 file is not a database here.
    assert_eq!(
        persistence::read_harness_database(fixture.root()).unwrap(),
        None
    );

    // REPORTED once, in the reference's sentence (`noteLegacyHarnessDatabase`).
    let note = persistence::legacy_database_note(fixture.root()).expect("the v1 store is named");

    assert!(
        note.contains(
            "the single-file v1 store, which this build (database version 2) cannot read"
        ),
        "{note}"
    );
    assert!(
        note.contains("not read, rewritten, renamed or deleted"),
        "{note}"
    );

    // UNTOUCHED: a v2 commit and a second read leave both v1 files byte-identical.
    let mut database = persistence::HarnessDatabase::default();
    database
        .sessions
        .push(Fixture::session("session-after-v1", None));

    persistence::write_harness_database(fixture.root(), &database, "v1-test")
        .expect("the v2 commit succeeds");

    assert_eq!(
        std::fs::read_to_string(persistence::state_file_path(fixture.root())).unwrap(),
        state_text,
        "the v1 checkpoint is byte-untouched"
    );
    assert_eq!(
        std::fs::read_to_string(persistence::agent_file_path(fixture.root())).unwrap(),
        agents_text,
        "the v1 overlay is byte-untouched"
    );

    // VERSION 2: the v2 tree this build wrote beside them.
    let index = fixture.read_json(&persistence::index_file_path(fixture.root()));

    assert_eq!(index["version"], json!(2));
    assert_eq!(persistence::HARNESS_DATABASE_VERSION, 2);

    let loaded = persistence::read_harness_database(fixture.root())
        .expect("the v2 tree loads")
        .expect("the index exists");

    assert_eq!(loaded.sessions[0].id, "session-after-v1");
}

// ---------------------------------------------------------------------------
// 6. The rollback journal record: kind, byte key order, reader rules
// ---------------------------------------------------------------------------

/// The `rollback` line's exact bytes in BOTH writers (`journal.ts:256-265` + `:555`: `type`/`v`
/// FIRST for a rollback, unlike an event's rewrite arm), the reader's separation from events, and
/// every refusal sentence.
#[test]
fn the_rollback_record_is_the_reference_kind_and_byte_order() {
    let record = JournalRollbackRecord {
        turn_id: "turn-a".to_string(),
        at: 7,
        boundary: -1,
        reason: Some("boom".to_string()),
        events: vec![JournalRollbackEntry {
            index: 2,
            at: 5,
            event: json!({ "type": "error", "message": "x" }),
        }],
    };

    // THE LINE: one key order, both writers (`appendRollback` spreads after its stamps;
    // `rewriteLine`'s rollback branch restamps them first).
    let line = journal_line(&typecrate_harness::journal::journal_rollback_line(&record));

    assert_eq!(
        line,
        "{\"type\":\"rollback\",\"v\":1,\"turnId\":\"turn-a\",\"at\":7,\"boundary\":-1,\"reason\":\"boom\",\"events\":[{\"index\":2,\"at\":5,\"event\":{\"type\":\"error\",\"message\":\"x\"}}]}\n"
    );

    // An abandoned attempt WITHOUT a reason omits the key (the older-writer shape).
    let mut without_reason = record.clone();
    without_reason.reason = None;

    assert_eq!(
        journal_line(&typecrate_harness::journal::journal_rollback_line(
            &without_reason
        )),
        "{\"type\":\"rollback\",\"v\":1,\"turnId\":\"turn-a\",\"at\":7,\"boundary\":-1,\"events\":[{\"index\":2,\"at\":5,\"event\":{\"type\":\"error\",\"message\":\"x\"}}]}\n"
    );

    // THE FILE: append writes the line verbatim; the read keeps it SEPARATE from events (it is
    // evidence, never a step), never joins the per-turn sequence, and a header-plus-rollback log
    // is NOT empty.
    let fixture = Fixture::new("rollback-journal");
    let mut journal = HarnessJournal::open(
        &persistence::sessions_dir(fixture.root()),
        "session-rb",
        None,
    )
    .expect("the journal opens");

    journal
        .append_rollback(&record, false)
        .expect("the rollback appends");

    let tail = std::fs::read_to_string(journal.path()).expect("the journal is readable");
    let lines: Vec<&str> = tail.lines().collect();

    assert_eq!(lines.len(), 2);
    assert_eq!(lines[1], line.trim_end());

    let read = journal.read();

    assert_eq!(read.events.len(), 0, "a rollback never folds as an event");
    assert_eq!(read.rollbacks, vec![record.clone()]);
    assert!(!read.empty, "evidence alone is not an empty log");
    assert_eq!(read.problems.len(), 0);

    // THE REWRITE: the compaction re-emits the rollback line with its OWN kind beside the events.
    journal
        .rewrite(&[
            JournalEventRecord {
                turn_id: "turn-a".to_string(),
                index: 0,
                at: 1,
                event: json!({ "type": "start", "agent": "general" }),
            }
            .into(),
            record.clone().into(),
        ])
        .expect("the rewrite succeeds");

    let rewritten = std::fs::read_to_string(journal.path()).expect("the journal is readable");
    let lines: Vec<&str> = rewritten.lines().collect();

    assert_eq!(lines.len(), 3);
    assert!(lines[0].starts_with("{\"type\":\"header\""), "{}", lines[0]);
    assert_eq!(
        lines[1],
        "{\"turnId\":\"turn-a\",\"index\":0,\"at\":1,\"event\":{\"type\":\"start\",\"agent\":\"general\"},\"type\":\"event\",\"v\":1}",
        "the EVENT arm keeps its `type`/`v` LAST key order"
    );
    assert_eq!(
        lines[2],
        line.trim_end(),
        "the ROLLBACK arm keeps `type`/`v` FIRST"
    );

    let read = journal.read();

    assert_eq!(read.events.len(), 1);
    assert_eq!(read.rollbacks, vec![record]);
}

/// The reader's refusal sentences for a malformed rollback line (`journal.ts:352-389`), and the
/// shape rule for one before any header.
#[test]
fn a_malformed_rollback_line_reports_the_reference_sentences() {
    let header = json!({ "type": "header", "v": 1, "sessionId": "session-rb2", "createdAt": 1 });
    let entry = json!({ "index": 0, "at": 1, "event": { "type": "start" } });

    let cases: Vec<(Value, &str)> = vec![
        (
            json!({ "type": "rollback", "v": 1, "at": 1, "boundary": 0, "events": [] }),
            "rollback turnId is missing",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "boundary": 0, "events": [] }),
            "rollback at is missing",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": -2, "events": [] }),
            "rollback boundary is missing or not an integer >= -1",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0.5, "events": [] }),
            "rollback boundary is missing or not an integer >= -1",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0, "reason": 5, "events": [] }),
            "rollback reason is not a string",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0, "events": {} }),
            "rollback events is missing or not an array",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0, "events": [5] }),
            "rollback event entry is not a JSON object",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0, "events": [{ "index": -1, "at": 1, "event": { "type": "start" } }] }),
            "rollback event index is missing or not a non-negative integer",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0, "events": [{ "index": 0, "event": { "type": "start" } }] }),
            "rollback event at is missing",
        ),
        (
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0, "events": [{ "index": 0, "at": 1, "event": { "noType": 1 } }] }),
            "rollback event payload is missing",
        ),
    ];

    for (index, (line, reason)) in cases.iter().enumerate() {
        let fixture = Fixture::new(&format!("rollback-refusal-{index}"));
        let file = persistence::sessions_dir(fixture.root())
            .join("session-rb2")
            .join("events.jsonl");

        std::fs::create_dir_all(file.parent().expect("a session directory"))
            .expect("the session directory is creatable");
        std::fs::write(&file, format!("{}\n{line}\n", header)).expect("the case is writable");

        let mut journal = HarnessJournal::open(
            &persistence::sessions_dir(fixture.root()),
            "session-rb2",
            Some("events.jsonl"),
        )
        .expect("the journal opens");

        let read = journal.read();

        assert_eq!(
            read.problems,
            vec![JournalProblem {
                line: 2,
                kind: JournalProblemKind::Malformed,
                reason: (*reason).to_string(),
                tail: false,
            }],
            "case {index}: {line}"
        );
        assert_eq!(read.rollbacks.len(), 0);
    }

    // A rollback BEFORE any header is a shape problem, and the record is kept anyway
    // (`journal.ts:675-681`).
    let fixture = Fixture::new("rollback-shape");
    let file = persistence::sessions_dir(fixture.root())
        .join("session-rb3")
        .join("events.jsonl");

    std::fs::create_dir_all(file.parent().expect("a session directory"))
        .expect("the session directory is creatable");
    std::fs::write(
        &file,
        format!(
            "{}\n",
            json!({ "type": "rollback", "v": 1, "turnId": "t", "at": 1, "boundary": 0, "events": [entry] })
        ),
    )
    .expect("the case is writable");

    let mut journal = HarnessJournal::open(
        &persistence::sessions_dir(fixture.root()),
        "session-rb3",
        Some("events.jsonl"),
    )
    .expect("the journal opens");

    let read = journal.read();

    assert_eq!(
        read.problems,
        vec![JournalProblem {
            line: 1,
            kind: JournalProblemKind::Shape,
            reason: "rollback before header".to_string(),
            tail: false,
        }]
    );
    assert_eq!(read.rollbacks.len(), 1);
}

// ---------------------------------------------------------------------------
// 7. agents.json: the TS document shape, both ways
// ---------------------------------------------------------------------------

/// The overlay is a BARE ARRAY on disk (`JSON.stringify([...records], null, 2)`,
/// `persistence.ts:3663`) and the reader refuses the `{ version, records }` envelope an earlier
/// build of this crate wrote - the same stance `state.json` takes (`:3630-3632`).
#[test]
fn the_agent_overlay_is_a_bare_array_and_the_envelope_is_refused() {
    let fixture = Fixture::new("agents-shape");

    let records = vec![persistence::HarnessAgentRecord {
        name: "research".to_string(),
        instruction: Some("Investigate first.".to_string()),
        retired: Some(true),
        ..persistence::HarnessAgentRecord::default()
    }];

    persistence::write_harness_agent_records(fixture.root(), &records)
        .expect("the overlay commits");

    // THE BYTES: a bare, two-space pretty-printed array - the reference's spelling.
    assert_eq!(
        std::fs::read_to_string(persistence::agent_file_path(fixture.root())).expect("readable"),
        "[\n  {\n    \"name\": \"research\",\n    \"instruction\": \"Investigate first.\",\n    \"retired\": true\n  }\n]"
    );

    // THE ROUND TRIP.
    assert_eq!(
        persistence::read_harness_agent_records(fixture.root()).expect("the overlay reads"),
        records
    );

    // THE ENVELOPE: loud, naming the file, with the reference's sentence.
    std::fs::write(
        persistence::agent_file_path(fixture.root()),
        "{ \"version\": 1, \"records\": [] }",
    )
    .expect("the envelope is writable");

    let refusal = persistence::read_harness_agent_records(fixture.root()).unwrap_err();

    assert_eq!(
        refusal.message,
        format!(
            "{}: The harness agent overlay must be an array of agent records.",
            persistence::agent_file_path(fixture.root()).display()
        )
    );
}

// ---------------------------------------------------------------------------
// 8. The torn transcript: a row whose shard file is gone keeps the session
// ---------------------------------------------------------------------------

/// A `core.threads[]` row whose transcript file is MISSING takes the marker string and the session
/// survives the boot (`persistence.ts:2737-2755`, `:3349-3358`); an unparseable shard hands back
/// its RAW TEXT.
#[test]
fn a_missing_or_broken_thread_shard_is_tolerated_not_fatal() {
    let fixture = Fixture::new("torn-transcript");

    let mut database = persistence::HarnessDatabase::default();
    database.sessions.push(Fixture::session(
        "session-torn",
        Some(("thread-1", json!([{ "role": "user", "content": "kept" }]))),
    ));
    database.sessions.push(Fixture::session(
        "session-gone",
        Some(("thread-2", json!([]))),
    ));

    persistence::write_harness_database(fixture.root(), &database, "torn-test")
        .expect("the commit succeeds");

    // THE MISSING FILE: deleted after the commit, so the header still names the row.
    std::fs::remove_file(persistence::thread_file_path(
        fixture.root(),
        "session-gone",
        "thread-2",
    ))
    .expect("the shard is removable");

    let loaded = persistence::read_harness_database(fixture.root())
        .expect("the torn tree loads")
        .expect("the index exists");

    let gone = loaded
        .sessions
        .iter()
        .find(|record| record.id == "session-gone")
        .expect("the session survived");

    assert_eq!(
        gone.core["threads"][0]["messages"],
        json!(persistence::HARNESS_MISSING_THREAD_TRANSCRIPT),
        "the row takes the marker string"
    );

    // THE BROKEN FILE: raw text, verbatim - the C4 rule applied to a file.
    std::fs::write(
        persistence::thread_file_path(fixture.root(), "session-torn", "thread-1"),
        "not json at all",
    )
    .expect("the shard is writable");

    let loaded = persistence::read_harness_database(fixture.root())
        .expect("the broken tree loads")
        .expect("the index exists");

    let torn = loaded
        .sessions
        .iter()
        .find(|record| record.id == "session-torn")
        .expect("the session survived");

    assert_eq!(
        torn.core["threads"][0]["messages"],
        json!("not json at all"),
        "the raw bytes survive as the transcript"
    );
}
