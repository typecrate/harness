//! Real-HTTP coverage for the Typecrate native knowledge control API.
//!
//! Every route is exercised through `server::serve_on` and a loopback TCP socket. Fixtures use
//! independent durable roots (and independent memory identities) below `Temp/orchestrator-t16/`, so
//! parallel tests never share a runtime, knowledge directory, or ownership scope.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::future::join_all;
use reqwest::header::HeaderMap;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use typecrate_harness::package_root;
use typecrate_harness::runtime::{self, RuntimeRoot};
use typecrate_harness::server;

static FIXTURE: AtomicUsize = AtomicUsize::new(0);

const A: &str = "10000000-0000-4000-8000-000000000001";
const B: &str = "10000000-0000-4000-8000-000000000002";
const P1: &str = "10000000-0000-4000-8000-000000000011";
const P2: &str = "10000000-0000-4000-8000-000000000012";
const P3: &str = "10000000-0000-4000-8000-000000000013";
const P4: &str = "10000000-0000-4000-8000-000000000014";
const C: &str = "10000000-0000-4000-8000-000000000003";
const P5: &str = "10000000-0000-4000-8000-000000000015";
const OWNER_ONE: &str = "storyline:story-one";
const OWNER_TWO: &str = "storyline:story-two";

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .pool_max_idle_per_host(0)
        .build()
        .expect("the loopback client builds")
}

struct Reply {
    status: reqwest::StatusCode,
    body: Value,
    headers: HeaderMap,
}

impl Reply {
    async fn send(request: reqwest::RequestBuilder) -> Self {
        let response = request.send().await.expect("the HTTP request completes");
        let status = response.status();
        let headers = response.headers().clone();
        let text = response
            .text()
            .await
            .expect("the response body is readable");
        let body = if text.is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).expect("the response is exact JSON")
        };

        Self {
            status,
            body,
            headers,
        }
    }
}

struct TestServer {
    base: String,
    shutdown: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}

impl TestServer {
    async fn stop(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(task) = self.task.take() {
            task.await.expect("the listener stops cleanly");
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct Fixture {
    root: RuntimeRoot,
    client: reqwest::Client,
    server: Option<TestServer>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let directory = Self::directory(name);
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).expect("the durable fixture root is creatable");

        Self {
            root: RuntimeRoot::durable(directory),
            client: client(),
            server: None,
        }
    }

    fn memory(name: &str) -> Self {
        let directory = Self::directory(name);
        let _ = std::fs::remove_dir_all(&directory);

        Self {
            // The naming hint is deliberately NOT created: memory mode must perform no knowledge IO.
            root: RuntimeRoot::memory_with_hint(directory),
            client: client(),
            server: None,
        }
    }

    fn directory(name: &str) -> PathBuf {
        let sequence = FIXTURE.fetch_add(1, Ordering::Relaxed);

        package_root::repo_root()
            .join("Temp")
            .join("orchestrator-t16")
            .join("knowledge-http")
            .join(format!("{}-{sequence}-{name}", std::process::id()))
    }

    fn path(&self) -> PathBuf {
        self.root.path().to_path_buf()
    }

    fn knowledge_directory(&self) -> PathBuf {
        self.path().join("harness").join("knowledge")
    }

    async fn start(&mut self) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("an ephemeral loopback port is available");
        let local = listener.local_addr().expect("the bound address");
        let path = self.root.clone().into_path();
        let (shutdown, receiver) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            server::serve_on(listener, path, async move {
                let _ = receiver.await;
            })
            .await
            .expect("the knowledge listener serves");
        });
        let base = format!("http://{local}");

        // Prove the real socket accepts before any route assertion runs.
        let probe = self
            .client
            .get(format!("{base}/v1/harness/health"))
            .send()
            .await
            .expect("the health probe connects");
        assert_eq!(probe.status(), reqwest::StatusCode::OK);

        self.server = Some(TestServer {
            base,
            shutdown: Some(shutdown),
            task: Some(task),
        });
    }

    async fn stop(&mut self) {
        if let Some(server) = self.server.take() {
            server.stop().await;
        }
    }

    async fn restart(&mut self) {
        self.stop().await;
        runtime::evict_runtime_root(&self.root);
        self.start().await;
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.server.as_ref().expect("started").base)
    }

    async fn post(&self, path: &str, body: &Value) -> Reply {
        Reply::send(self.client.post(self.url(path)).json(body)).await
    }

    async fn get(&self, path: &str) -> Reply {
        Reply::send(self.client.get(self.url(path))).await
    }

    async fn knowledge_call(&self, operation: Value, owner: Option<&str>) -> Reply {
        self.post("/v1/harness/knowledge/call", &call_body(operation, owner))
            .await
    }

    async fn snapshot(&self, query: &str) -> Reply {
        self.get(&format!("/v1/harness/knowledge/snapshot{query}"))
            .await
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            drop(server);
        }
        runtime::evict_runtime_root(&self.root);
        let _ = std::fs::remove_dir_all(self.path());
    }
}

fn call_body(operation: Value, owner: Option<&str>) -> Value {
    let mut body = json!({ "operation": operation });
    if let Some(owner) = owner {
        body["context"] = json!({ "owner": owner });
    }

    body
}

fn call_response(result: Value, store_rev: u64, persistent: bool) -> Value {
    json!({
        "result": result,
        "store_rev": store_rev,
        "persistent": persistent,
        "pending": false,
        "diagnostics": [],
    })
}

fn snapshot_response(snapshot: Value, store_rev: u64, persistent: bool) -> Value {
    json!({
        "snapshot": snapshot,
        "store_rev": store_rev,
        "persistent": persistent,
        "pending": false,
        "diagnostics": [],
    })
}

fn summary(article: &Value) -> Value {
    let mut row = article.as_object().expect("an article").clone();
    row.remove("content");
    row.insert(
        "paragraphCount".to_owned(),
        json!(article["content"].as_array().map_or(0, Vec::len)),
    );

    Value::Object(row)
}

fn read_projection(article: &Value) -> Value {
    let mut row = article.as_object().expect("an article").clone();
    let content = row.remove("content").expect("article content");
    row.insert(
        "paragraphCount".to_owned(),
        json!(content.as_array().map_or(0, Vec::len)),
    );
    row.insert("paragraphs".to_owned(), content);

    Value::Object(row)
}

fn native_snapshot(store_rev: u64, articles: Vec<Value>) -> Value {
    json!({ "storeRev": store_rev, "articles": articles })
}

#[tokio::test]
async fn every_six_verb_route_uses_stable_ids_and_exact_native_dtos() {
    let mut fixture = Fixture::new("six-verbs");
    fixture.start().await;

    let created = fixture
        .knowledge_call(
            json!({
                "verb": "create",
                "id": A,
                "title": "Alpha",
                "tags": ["story:one", "alpha"],
                "content": [
                    { "id": P1, "text": "one" },
                    { "id": P2, "text": "two" }
                ]
            }),
            Some("  storyline:story-one  "),
        )
        .await;
    assert_eq!(created.status, reqwest::StatusCode::OK);

    let at = created.body["result"]["article"]["createdAt"]
        .as_str()
        .expect("the create timestamp")
        .to_owned();
    assert_eq!(created.body["result"]["article"]["updatedAt"], json!(at));
    let paragraph = |id: &str, text: &str| {
        json!({
            "id": id,
            "text": text,
            "rev": 1,
            "createdAt": at,
            "updatedAt": at,
        })
    };
    let article = json!({
        "id": A,
        "title": "Alpha",
        "createdAt": at,
        "updatedAt": at,
        "tags": ["story:one", "alpha"],
        "content": [paragraph(P1, "one"), paragraph(P2, "two")],
        "rev": 1,
        "harness": OWNER_ONE,
    });
    assert_eq!(created.body["result"]["article"], article);
    assert_eq!(
        created.body,
        call_response(
            json!({ "article": article.clone(), "createdIds": [P1, P2] }),
            1,
            true,
        )
    );

    let listed = fixture
        .knowledge_call(json!({ "verb": "list" }), Some(OWNER_ONE))
        .await;
    let page = json!({
        "articles": [summary(&article)],
        "counts": { "total": 1 },
        "page": { "offset": 0, "limit": 20, "hasMore": false },
    });
    assert_eq!(listed.status, reqwest::StatusCode::OK);
    assert_eq!(listed.body, call_response(page.clone(), 1, true));

    let searched = fixture
        .knowledge_call(
            json!({ "verb": "search", "query": "Alpha" }),
            Some(OWNER_ONE),
        )
        .await;
    let mut search_page = page.as_object().expect("the list page").clone();
    search_page.insert("matchedIn".to_owned(), json!("title"));
    assert_eq!(
        searched.body,
        call_response(Value::Object(search_page), 1, true)
    );

    let read = fixture
        .knowledge_call(json!({ "verb": "read", "id": A }), Some(OWNER_ONE))
        .await;
    assert_eq!(read.body, call_response(read_projection(&article), 1, true));

    let modified = fixture
        .knowledge_call(
            json!({
                "verb": "modify",
                "id": A,
                "expects": [{ "id": A, "rev": 1 }],
                "setParagraphs": [{ "id": P1, "text": "edited" }],
                "addContent": [{ "id": P3, "text": "three" }],
                "addTags": ["beta"]
            }),
            Some(OWNER_ONE),
        )
        .await;
    assert_eq!(modified.status, reqwest::StatusCode::OK);
    let modified_at = modified.body["result"]["article"]["updatedAt"]
        .as_str()
        .expect("the modify timestamp")
        .to_owned();
    let modified_article = json!({
        "id": A,
        "title": "Alpha",
        "createdAt": at,
        "updatedAt": modified_at,
        "tags": ["story:one", "alpha", "beta"],
        "content": [
            {
                "id": P1,
                "text": "edited",
                "rev": 2,
                "createdAt": at,
                "updatedAt": modified_at,
            },
            paragraph(P2, "two"),
            {
                "id": P3,
                "text": "three",
                "rev": 1,
                "createdAt": modified_at,
                "updatedAt": modified_at,
            }
        ],
        "rev": 2,
        "harness": OWNER_ONE,
    });
    let modified_result = json!({
        "article": modified_article.clone(),
        "noop": false,
        "createdIds": [P3],
        "changedIds": [P1],
        "articleFields": ["tags"],
    });
    assert_eq!(modified.body["result"], modified_result);
    assert_eq!(modified.body, call_response(modified_result, 2, true));

    let beta = fixture
        .knowledge_call(
            json!({
                "verb": "create",
                "id": B,
                "title": "Beta",
                "tags": ["story:one"],
                "content": [{ "id": P4, "text": "beta" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    let beta_article = beta.body["result"]["article"].clone();
    assert_eq!(beta_article["id"], json!(B));
    assert_eq!(beta.body["store_rev"], json!(3));

    let removed = fixture
        .knowledge_call(
            json!({
                "verb": "remove",
                "id": B,
                "expects": [{ "id": B, "rev": 1 }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    assert_eq!(
        removed.body,
        call_response(
            json!({ "removed": summary(&beta_article), "danglingRefs": [] }),
            4,
            true,
        )
    );

    let snapshot = fixture.snapshot("").await;
    assert_eq!(
        snapshot.body,
        snapshot_response(native_snapshot(4, vec![modified_article]), 4, true)
    );

    fixture.stop().await;
}

#[tokio::test]
async fn owner_scope_tag_filters_and_id_conflicts_are_exact() {
    let mut fixture = Fixture::new("owners");
    fixture.start().await;

    let first = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": A, "title": "Alpha",
                "tags": ["story:one"],
                "content": [{ "id": P1, "text": "one" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    let second = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": B, "title": "Beta",
                "tags": ["story:two"],
                "content": [{ "id": P2, "text": "two" }]
            }),
            Some(OWNER_TWO),
        )
        .await;
    let first_article = first.body["result"]["article"].clone();
    let second_article = second.body["result"]["article"].clone();

    let one_list = fixture
        .knowledge_call(json!({ "verb": "list" }), Some(OWNER_ONE))
        .await;
    assert_eq!(
        one_list.body["result"],
        json!({
            "articles": [summary(&first_article)],
            "counts": { "total": 1 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
        })
    );
    let two_list = fixture
        .knowledge_call(json!({ "verb": "list" }), Some(OWNER_TWO))
        .await;
    assert_eq!(
        two_list.body["result"],
        json!({
            "articles": [summary(&second_article)],
            "counts": { "total": 1 },
            "page": { "offset": 0, "limit": 20, "hasMore": false },
        })
    );

    let conflict = fixture
        .knowledge_call(
            json!({ "verb": "modify", "id": A, "title": "illegal" }),
            Some(OWNER_TWO),
        )
        .await;
    assert_eq!(conflict.status, reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        conflict.body,
        json!({"error":{"message":format!(
            "EKNOWLEDGE_INPUT: knowledge \"modify\" refused article \"{A}\" owned by \"{OWNER_ONE}\"; the trusted caller owner is \"{OWNER_TWO}\". Use the article's owner or a separate story root; ownership is never reassigned."
        )}})
    );

    let duplicate = fixture
        .knowledge_call(
            json!({ "verb": "create", "id": A, "title": "duplicate", "content": [] }),
            Some(OWNER_TWO),
        )
        .await;
    assert_eq!(duplicate.status, reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        duplicate.body,
        json!({"error":{"message":format!(
            "EKNOWLEDGE_ID: knowledge \"create\" refused article id \"{A}\", which the store already uses as an article or paragraph id; choose a fresh uuid."
        )}})
    );

    let malformed = fixture
        .knowledge_call(
            json!({ "verb": "create", "id": "not-a-uuid", "title": "bad", "content": [] }),
            None,
        )
        .await;
    assert_eq!(
        malformed.body,
        json!({"error":{"message":
            "EKNOWLEDGE_ID: knowledge \"create\" \"id\" is \"not-a-uuid\", which is not a uuid; pin a fresh uuid, or omit \"id\" and let the engine assign one.".to_string()
        }})
    );

    let cross_type = fixture
        .knowledge_call(
            json!({ "verb": "create", "id": P1, "title": "bad", "content": [] }),
            None,
        )
        .await;
    assert_eq!(
        cross_type.body["error"]["message"],
        json!(format!(
            "EKNOWLEDGE_ID: knowledge \"create\" refused article id \"{P1}\", which the store already uses as an article or paragraph id; choose a fresh uuid."
        ))
    );

    let same_call_collision = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": P3, "title": "bad",
                "content": [{ "id": P3, "text": "collision" }]
            }),
            None,
        )
        .await;
    assert_eq!(
        same_call_collision.body["error"]["message"],
        json!(format!(
            "EKNOWLEDGE_ID: knowledge \"create\" refused article id \"{P3}\", which this call also uses as a paragraph id; article and paragraph ids must be unique across the whole store."
        ))
    );

    let article_as_paragraph = fixture
        .knowledge_call(
            json!({
                "verb": "create", "title": "bad",
                "content": [{ "id": A, "text": "collision" }]
            }),
            None,
        )
        .await;
    assert_eq!(
        article_as_paragraph.body["error"]["message"],
        json!(format!(
            "EKNOWLEDGE_ID: knowledge \"create\" \"content\" item 0 pinned paragraph id \"{A}\", which the store already uses. Drop \"id\" and let the engine assign one, or choose a uuid of your own that nothing uses."
        ))
    );

    let payload_owner = fixture
        .knowledge_call(
            json!({
                "verb": "create", "title": "bad", "content": [],
                "harness": "storyline:not-metadata"
            }),
            Some(OWNER_ONE),
        )
        .await;
    assert_eq!(
        payload_owner.body,
        json!({"error":{"message":
            "EKNOWLEDGE_INPUT: knowledge \"create\" has no field \"harness\"; it takes \"verb\", \"id\", \"title\", \"tags\", \"content\" — fix the name or drop it.".to_string()
        }})
    );

    let top_level_owner = fixture
        .post(
            "/v1/harness/knowledge/call",
            &json!({ "owner": OWNER_ONE, "operation": { "verb": "list" } }),
        )
        .await;
    assert_eq!(
        top_level_owner.body,
        json!({"error":{"message":"Unknown field \"owner\". Allowed fields: context, operation."}})
    );

    let modified = fixture
        .knowledge_call(
            json!({ "verb": "modify", "id": A, "title": "Alpha edited" }),
            Some(OWNER_ONE),
        )
        .await;
    let modified_at = modified.body["result"]["article"]["updatedAt"]
        .as_str()
        .expect("the modify timestamp");
    let mut modified_article = first_article
        .as_object()
        .expect("the first article")
        .clone();
    modified_article.insert("title".to_owned(), json!("Alpha edited"));
    modified_article.insert("updatedAt".to_owned(), json!(modified_at));
    modified_article.insert("rev".to_owned(), json!(2));
    let modified_article = Value::Object(modified_article);
    assert_eq!(modified.body["result"]["article"], modified_article);
    assert_eq!(modified.body["store_rev"], json!(3));

    let complete = fixture.snapshot("").await;
    assert_eq!(
        complete.body,
        snapshot_response(
            native_snapshot(3, vec![modified_article.clone(), second_article.clone()]),
            3,
            true,
        )
    );

    let owner_filtered = fixture.snapshot("?owner=storyline%3Astory-one").await;
    assert_eq!(
        owner_filtered.body,
        snapshot_response(native_snapshot(3, vec![modified_article]), 3, true)
    );
    let tag_filtered = fixture.snapshot("?tag=story%3Atwo").await;
    assert_eq!(
        tag_filtered.body,
        snapshot_response(native_snapshot(3, vec![second_article]), 3, true)
    );
    let intersection = fixture
        .snapshot("?owner=storyline%3Astory-one&tag=story%3Atwo")
        .await;
    assert_eq!(
        intersection.body,
        snapshot_response(native_snapshot(3, vec![]), 3, true)
    );

    fixture.stop().await;
}

#[tokio::test]
async fn owner_and_tag_filtered_deletion_leave_the_other_story_untouched() {
    let mut fixture = Fixture::new("filtered-delete");
    fixture.start().await;

    let first = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": A, "title": "Owned one",
                "tags": ["story:one"], "content": [{ "id": P1, "text": "one" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    let second = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": B, "title": "Owned two",
                "tags": ["story:two"], "content": [{ "id": P2, "text": "two" }]
            }),
            Some(OWNER_TWO),
        )
        .await;
    let projected = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": C, "title": "Projection two",
                "tags": ["story:two"], "content": [{ "id": P5, "text": "projected" }]
            }),
            None,
        )
        .await;
    let second_article = second.body["result"]["article"].clone();
    let projected_article = projected.body["result"]["article"].clone();
    assert_eq!(first.body["store_rev"], json!(1));

    // The owner-filtered input selects A only; removing it cannot remove B or the projection.
    let owned = fixture.snapshot("?owner=storyline%3Astory-one").await;
    assert_eq!(
        owned.body["snapshot"]["articles"],
        json!([first.body["result"]["article"].clone()])
    );
    let removed_owner = fixture
        .knowledge_call(json!({ "verb": "remove", "id": A }), Some(OWNER_ONE))
        .await;
    assert_eq!(removed_owner.status, reqwest::StatusCode::OK);
    assert_eq!(removed_owner.body["store_rev"], json!(4));

    // The tag-filtered input selects B + the unowned projection. Story two may remove that
    // deployment projection without claiming it; B remains owned and unchanged.
    let tagged = fixture.snapshot("?tag=story%3Atwo").await;
    assert_eq!(
        tagged.body["snapshot"]["articles"],
        json!([second_article.clone(), projected_article.clone()])
    );
    let removed_projection = fixture
        .knowledge_call(json!({ "verb": "remove", "id": C }), Some(OWNER_TWO))
        .await;
    assert_eq!(removed_projection.status, reqwest::StatusCode::OK);
    assert_eq!(removed_projection.body["store_rev"], json!(5));

    let remaining = fixture.snapshot("").await;
    assert_eq!(
        remaining.body,
        snapshot_response(native_snapshot(5, vec![second_article]), 5, true)
    );

    fixture.stop().await;
}

#[tokio::test]
async fn two_story_roots_isolate_the_same_process_and_same_stable_id() {
    let mut one = Fixture::new("story-root-one");
    let mut two = Fixture::new("story-root-two");
    one.start().await;
    two.start().await;

    let first = one
        .knowledge_call(
            json!({
                "verb": "create", "id": A, "title": "One",
                "content": [{ "id": P1, "text": "one" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    let second = two
        .knowledge_call(
            json!({
                "verb": "create", "id": A, "title": "Two",
                "content": [{ "id": P1, "text": "two" }]
            }),
            Some(OWNER_TWO),
        )
        .await;
    let first_article = first.body["result"]["article"].clone();
    let second_article = second.body["result"]["article"].clone();
    assert_eq!(
        one.snapshot("").await.body,
        snapshot_response(native_snapshot(1, vec![first_article.clone()]), 1, true)
    );
    assert_eq!(
        two.snapshot("").await.body,
        snapshot_response(native_snapshot(1, vec![second_article.clone()]), 1, true)
    );

    two.knowledge_call(
        json!({ "verb": "modify", "id": A, "title": "Two edited" }),
        Some(OWNER_TWO),
    )
    .await;
    let one_after = one
        .knowledge_call(json!({ "verb": "read", "id": A }), Some(OWNER_ONE))
        .await;
    assert_eq!(
        one_after.body,
        call_response(read_projection(&first_article), 1, true)
    );
    assert_eq!(
        one.snapshot("").await.body,
        snapshot_response(native_snapshot(1, vec![first_article]), 1, true)
    );

    // Dispose is client-local: root one closes while root two keeps serving the same process.
    let disposed = one
        .post(
            "/v1/harness/knowledge/dispose",
            &json!({ "context": { "owner": OWNER_ONE } }),
        )
        .await;
    assert_eq!(disposed.status, reqwest::StatusCode::OK);
    let two_list = two
        .knowledge_call(json!({ "verb": "list" }), Some(OWNER_TWO))
        .await;
    assert_eq!(two_list.body["result"]["counts"]["total"], json!(1));

    one.stop().await;
    two.stop().await;
}

#[tokio::test]
async fn flush_dispose_are_concurrent_idempotent_and_reopen_durable_state() {
    let mut fixture = Fixture::new("lifecycle");
    fixture.start().await;

    fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": A, "title": "Durable",
                "content": [{ "id": P1, "text": "saved" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    let flush_body = json!({ "context": { "owner": OWNER_ONE } });
    let expected_flush = json!({
        "ok": true,
        "store_rev": 1,
        "persistent": true,
        "pending": false,
        "diagnostics": [],
    });
    for _ in 0..2 {
        let flushed = fixture
            .post("/v1/harness/knowledge/flush", &flush_body)
            .await;
        assert_eq!(flushed.status, reqwest::StatusCode::OK);
        assert_eq!(flushed.body, expected_flush);
    }
    let expected_dispose = json!({
        "ok": true,
        "disposed": true,
        "store_rev": 1,
        "persistent": true,
        "pending": false,
        "diagnostics": [],
    });
    for _ in 0..2 {
        let disposed = fixture
            .post("/v1/harness/knowledge/dispose", &flush_body)
            .await;
        assert_eq!(disposed.status, reqwest::StatusCode::OK);
        assert_eq!(disposed.body, expected_dispose);
    }

    // Six writers and eight barriers share one deployment mutex; no response can lose a commit.
    let creates = join_all((0..6_u64).map(|index| {
        let client = fixture.client.clone();
        let url = fixture.url("/v1/harness/knowledge/call");
        async move {
            let article = format!("30000000-0000-4000-8000-{index:012}");
            let paragraph = format!("31000000-0000-4000-8000-{index:012}");
            let body = call_body(
                json!({
                    "verb": "create", "id": article, "title": format!("Concurrent {index}"),
                    "content": [{ "id": paragraph, "text": index.to_string() }]
                }),
                Some(OWNER_ONE),
            );
            Reply::send(client.post(url).json(&body)).await
        }
    }));
    let barriers = join_all((0..8_u64).map(|index| {
        let client = fixture.client.clone();
        let verb = if index % 2 == 0 { "flush" } else { "dispose" };
        let url = fixture.url(&format!("/v1/harness/knowledge/{verb}"));
        async move {
            Reply::send(
                client
                    .post(url)
                    .json(&json!({ "context": { "owner": OWNER_ONE } })),
            )
            .await
        }
    }));
    let (created, barrier_replies) = tokio::join!(creates, barriers);
    let mut revisions: Vec<u64> = created
        .iter()
        .map(|reply| {
            assert_eq!(reply.status, reqwest::StatusCode::OK);
            reply.body["store_rev"].as_u64().expect("a commit revision")
        })
        .collect();
    revisions.sort_unstable();
    assert_eq!(revisions, vec![2, 3, 4, 5, 6, 7]);
    assert!(
        barrier_replies
            .iter()
            .all(|reply| reply.status == reqwest::StatusCode::OK)
    );

    let before_restart = fixture.snapshot("").await.body;
    assert_eq!(before_restart["snapshot"]["storeRev"], json!(7));
    assert_eq!(
        before_restart["snapshot"]["articles"]
            .as_array()
            .map(Vec::len),
        Some(7)
    );
    assert!(fixture.knowledge_directory().join("index.json").is_file());
    assert!(
        fixture
            .knowledge_directory()
            .join(format!("{A}.json"))
            .is_file()
    );

    fixture.restart().await;
    let after_restart = fixture.snapshot("").await;
    // Article files are the record and reload in UUID filename order; compare the complete DTO
    // after canonicalizing that documented disk order rather than weakening any article field.
    let mut expected_restart = before_restart;
    expected_restart["snapshot"]["articles"]
        .as_array_mut()
        .expect("the saved articles")
        .sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
    let mut actual_restart = after_restart.body;
    actual_restart["snapshot"]["articles"]
        .as_array_mut()
        .expect("the reopened articles")
        .sort_by(|left, right| left["id"].as_str().cmp(&right["id"].as_str()));
    assert_eq!(actual_restart, expected_restart);

    fixture.stop().await;
}

#[tokio::test]
async fn memory_mode_and_http_conventions_stay_honest() {
    let mut fixture = Fixture::memory("memory");
    fixture.start().await;

    let created = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": A, "title": "Memory",
                "content": [{ "id": P1, "text": "volatile" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    assert_eq!(created.body["persistent"], json!(false));
    assert_eq!(created.body["store_rev"], json!(1));
    assert!(!fixture.knowledge_directory().exists());

    let flushed = fixture
        .post("/v1/harness/knowledge/flush", &json!({}))
        .await;
    assert_eq!(
        flushed.body,
        json!({
            "ok": true, "store_rev": 1, "persistent": false,
            "pending": false, "diagnostics": []
        })
    );
    let disposed = fixture
        .post("/v1/harness/knowledge/dispose", &json!({}))
        .await;
    assert_eq!(disposed.body["disposed"], json!(true));
    assert_eq!(disposed.body["persistent"], json!(false));
    assert!(!fixture.knowledge_directory().exists());
    let listed = fixture
        .knowledge_call(json!({ "verb": "list" }), Some(OWNER_ONE))
        .await;
    assert_eq!(listed.body["result"]["counts"]["total"], json!(1));

    let preflight = Reply::send(
        fixture
            .client
            .request(
                reqwest::Method::OPTIONS,
                fixture.url("/v1/harness/knowledge/call"),
            )
            .header("origin", "http://storyline.test")
            .header("access-control-request-method", "POST"),
    )
    .await;
    assert_eq!(preflight.status, reqwest::StatusCode::NO_CONTENT);
    assert_eq!(preflight.headers["access-control-allow-origin"], "*");

    let wrong_method = fixture.get("/v1/harness/knowledge/call").await;
    assert_eq!(wrong_method.status, reqwest::StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        wrong_method.body,
        json!({"error":{"message":"Use POST for /v1/harness/knowledge/call."}})
    );

    let media = Reply::send(
        fixture
            .client
            .post(fixture.url("/v1/harness/knowledge/call"))
            .header("content-type", "text/plain")
            .body("{}"),
    )
    .await;
    assert_eq!(media.status, reqwest::StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(
        media.body,
        json!({"error":{"message":"A request body must be application/json (content-type \"text/plain\" is not supported)."}})
    );

    let malformed = Reply::send(
        fixture
            .client
            .post(fixture.url("/v1/harness/knowledge/flush"))
            .header("content-type", "application/json")
            .body("not-json"),
    )
    .await;
    assert_eq!(malformed.status, reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        malformed.body,
        json!({"error":{"message":"The request body must be valid JSON."}})
    );

    let missing_operation = fixture.post("/v1/harness/knowledge/call", &json!({})).await;
    assert_eq!(
        missing_operation.body,
        json!({"error":{"message":"The knowledge call body requires an \"operation\" object."}})
    );
    let blank_owner = fixture
        .knowledge_call(json!({ "verb": "list" }), Some("   "))
        .await;
    assert_eq!(
        blank_owner.body,
        json!({"error":{"message":"\"body.context.owner\" must not be blank when provided."}})
    );

    // GET bodies are drained, never parsed, matching every existing body-less verb.
    let ignored_body = Reply::send(
        fixture
            .client
            .get(fixture.url("/v1/harness/knowledge/snapshot"))
            .header("content-type", "text/plain")
            .body("not-json"),
    )
    .await;
    assert_eq!(ignored_body.status, reqwest::StatusCode::OK);

    fixture.stop().await;
}

#[tokio::test]
async fn snapshot_and_flush_report_native_boot_diagnostics() {
    let mut fixture = Fixture::new("boot-diagnostics");
    let knowledge = fixture.knowledge_directory();
    std::fs::create_dir_all(&knowledge).expect("the knowledge directory");
    let index = knowledge.join("index.json");
    std::fs::write(&index, "{").expect("the malformed native index");
    let parse_error = serde_json::from_str::<Value>("{")
        .expect_err("the fixture index is malformed")
        .to_string();
    let diagnostic = format!(
        "{}: knowledge index could not be parsed: {parse_error}; the base stayed empty.",
        index.display()
    );

    fixture.start().await;
    let snapshot = fixture.snapshot("").await;
    assert_eq!(snapshot.status, reqwest::StatusCode::OK);
    assert_eq!(snapshot.body["store_rev"], json!(0));
    assert_eq!(snapshot.body["pending"], json!(false));
    assert_eq!(snapshot.body["diagnostics"], json!([diagnostic.clone()]));

    let flushed = fixture
        .post("/v1/harness/knowledge/flush", &json!({}))
        .await;
    assert_eq!(flushed.status, reqwest::StatusCode::OK);
    assert_eq!(flushed.body["diagnostics"], json!([diagnostic]));

    fixture.stop().await;
}

#[tokio::test]
async fn flush_reports_pending_failures_and_shutdown_retries_them() {
    let mut fixture = Fixture::new("flush-errors");
    fixture.start().await;

    let knowledge = fixture.knowledge_directory();
    std::fs::create_dir_all(knowledge.parent().expect("the harness directory"))
        .expect("the harness parent");
    std::fs::write(&knowledge, "not a directory").expect("the blocking file");
    let io_message = std::fs::create_dir_all(&knowledge)
        .expect_err("the file blocks directory creation")
        .to_string();

    let created = fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": A, "title": "Pending",
                "content": [{ "id": P1, "text": "carried" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    let article_file = knowledge.join(format!("{A}.json"));
    let diagnostic = format!(
        "{}: Could not write the knowledge article: {io_message}",
        article_file.display()
    );
    assert_eq!(created.status, reqwest::StatusCode::OK);
    assert_eq!(created.body["pending"], json!(true));
    assert_eq!(created.body["diagnostics"], json!([diagnostic.clone()]));

    for _ in 0..2 {
        let flushed = fixture
            .post("/v1/harness/knowledge/flush", &json!({}))
            .await;
        assert_eq!(flushed.status, reqwest::StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            flushed.body,
            json!({"error":{"message":diagnostic.clone()}})
        );
    }
    let disposed = fixture
        .post("/v1/harness/knowledge/dispose", &json!({}))
        .await;
    assert_eq!(disposed.status, reqwest::StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        disposed.body,
        json!({"error":{"message":diagnostic.clone()}})
    );

    // Repairing the native path lets the SAME carried commit flush; diagnostics clear honestly.
    std::fs::remove_file(&knowledge).expect("the blocking file is removed");
    std::fs::create_dir_all(&knowledge).expect("the knowledge directory is repaired");
    let flushed = fixture
        .post("/v1/harness/knowledge/flush", &json!({}))
        .await;
    assert_eq!(flushed.status, reqwest::StatusCode::OK);
    assert_eq!(flushed.body["pending"], json!(false));
    assert_eq!(flushed.body["diagnostics"], json!([]));
    assert!(article_file.is_file());

    // A second failed write proves the NORMAL runtime shutdown checkpoint also owns knowledge.
    std::fs::remove_dir_all(&knowledge).expect("the repaired directory is removed");
    std::fs::write(&knowledge, "blocked again").expect("the second blocking file");
    fixture
        .knowledge_call(
            json!({
                "verb": "create", "id": B, "title": "Shutdown",
                "content": [{ "id": P2, "text": "checkpoint" }]
            }),
            Some(OWNER_ONE),
        )
        .await;
    std::fs::remove_file(&knowledge).expect("the second blocking file is removed");
    std::fs::create_dir_all(&knowledge).expect("the second repair");

    let active = runtime::cached_runtime(&fixture.path()).expect("the live runtime");
    active
        .shutdown()
        .expect("the host checkpoint flushes knowledge");
    assert!(knowledge.join(format!("{B}.json")).is_file());
    assert_eq!(active.store.knowledge().snapshot()["storeRev"], json!(2));

    fixture.stop().await;
}
