//! The ONE session store engine (W9a/T19) — the port of
//! `packages/underload/harness/src/engine/core/records.ts` (5,402 lines).
//!
//! WHAT THIS MODULE IS
//! -------------------
//! Every record the session keeps lives in this one store: the task list, the chapters,
//! the profiles, the locations, and any collection an agent registers at runtime with
//! `define`. `tasks`, `chapters`, `profiles` and `locations` are thin WRAPPERS over it
//! (Decision E): they carry a schema and a response shape, and hold no state and no logic
//! of their own. `records` is the low-level surface an agent escalates to when a wrapper's
//! schema refuses a request (R4/R6).
//!
//! THE RULES THIS ENGINE OWNS (records.ts:20-63)
//! --------------------------------------------
//!   - ONE store, ONE id counter (F3): ids are globally unique ACROSS collections.
//!   - per-collection `storeRev` + per-collection FIFO change window (Decision B): a
//!     shared log would turn unrelated chapter writes into holes that silently degrade a
//!     provable merge to "usually refused".
//!   - NO locks, NO claims (Decision P): every patch is accepted unless it is stale.
//!   - the CAS token (`expects: [{ id, rev }]`) is the ONLY conflict control, and its
//!     rejection CARRIES THE CURRENT ENTRY (R9) — one round trip, not two.
//!   - attribution is an immutable fact (Decision L): `updatedBy`/`updatedThreadId`/
//!     `updatedAt` are read from the caller identity, never from arguments.
//!   - store-level bounds are engine-owned (Decision G / F13): 200 entries per collection
//!     by default, the configured `responseBudgetBytes` trims pages at the producer, and
//!     `clamp_to_delivery_cap` trims the finished answer to the 32,768-byte delivery cap.
//!   - collections are permanent once non-empty and their DEFINITIONS persist in the
//!     snapshot (Decision M).
//!   - every rejection carries a stable machine CODE (Decision O): the code is the first
//!     token of the message, so every surface quotes one identifiable name.
//!
//! APPLY ORDER: **patches → removals → additions**. Every validation step only READS, so
//! a rejection anywhere leaves items, the id counter, every `storeRev` and every change
//! log exactly as they were — including a rejected CAS, which burns no id.
//!
//! WHERE THE STORE SIDE LIVES: one [`RecordsStore`] per session, on [`SessionState`]
//! (the TS engine is one per harness — `harness.ts:5040-5047` — and this crate serves
//! each conversation through its own session). Persistence is the ONE `core.records`
//! key of the session snapshot (`harness.ts:19629-19631`), restored by
//! [`RecordsStore::restore`] (`harness.ts:20124`) and cleared by reset
//! (`harness.ts:21439`). The four doors (`src/tools/{records,profiles,chapters,locations}.rs`)
//! reach it through the `AgentRuns` seam; the W9b route consumes the same snapshot.
//!
//! THE FOUR WRAPPER SPECS are ported from `core/task.ts:42-77`, `core/chapter.ts:39-70`,
//! `core/profile.ts:37-59` and `core/location.ts:21-35`; the engine bounds from
//! `records.ts:209-267`; the codes from `records.ts:283-337`.

use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize, ser::SerializeMap};
use serde_json::{Map, Value, json};

use crate::contract::MODEL_TOOL_RESULT_BUDGET_BYTES;
use crate::payload;

// ---------------------------------------------------------------------------
// Engine bounds (records.ts:209-267)
// ---------------------------------------------------------------------------

/// `RECORD_MAX_RECORDS` (records.ts:209): the default per-collection store bound, and the
/// ceiling a `define` may name.
pub const MAX_RECORDS: u64 = 200;
/// `RECORD_MIN_RECORDS` (records.ts:210).
pub const MIN_RECORDS: u64 = 1;
/// `RECORD_MAX_TEXT` (records.ts:211): the text cap, counted in UTF-16 code units.
pub const MAX_TEXT: u64 = 4_000;
/// `RECORD_MAX_ITEMS` (records.ts:212): the strings-array cap.
pub const MAX_ITEMS: u64 = 32;
/// `RECORD_LIST_DEFAULT_LIMIT` / `RECORD_LIST_MAX_LIMIT` (records.ts:213-214).
pub const LIST_DEFAULT_LIMIT: u64 = 20;
pub const LIST_MAX_LIMIT: u64 = 100;
/// `RECORD_MIN/MAX_RESPONSE_BUDGET_BYTES` (records.ts:223-224) and the default
/// `RECORD_RESPONSE_BUDGET_BYTES` (records.ts:231) — the ceiling is deliberately ABOVE the
/// delivery cap (F7-4): the budget is the caller's context choice, the cap a delivery fact.
pub const MIN_RESPONSE_BUDGET_BYTES: u64 = 1_024;
pub const MAX_RESPONSE_BUDGET_BYTES: u64 = 65_536;
pub const RESPONSE_BUDGET_BYTES: u64 = MAX_RESPONSE_BUDGET_BYTES;
/// `RECORD_DELIVERY_CAP_BYTES` (records.ts:236) — the delivery guard's own cap, one number.
pub const DELIVERY_CAP_BYTES: usize = MODEL_TOOL_RESULT_BUDGET_BYTES;
/// `RECORD_MAX_CHANGES` / `RECORD_MAX_CHANGES_IN_RESULT` (records.ts:243-244).
pub const MAX_CHANGES: usize = 200;
pub const MAX_CHANGES_IN_RESULT: usize = 50;
/// `RECORD_MAX_FIELDS` / `RECORD_MAX_COLLECTION_NAME` (records.ts:249-250).
pub const MAX_FIELDS: usize = 16;
pub const MAX_COLLECTION_NAME: u64 = 200;
/// `RECORD_STALE_PAYLOAD_BUDGET_BYTES` (records.ts:263) — a FLAG, not a trimmer: an entry
/// of plain fields rides a refusal whole; only `getOnly` fields are removed, and named.
pub const STALE_PAYLOAD_BUDGET_BYTES: u64 = 8 * 1_024;
/// `RECORD_MAX_BATCH` (records.ts:267).
pub const MAX_BATCH: usize = 200;

// ---------------------------------------------------------------------------
// The stable rejection codes (records.ts:283-337)
// ---------------------------------------------------------------------------

/// One rejection, coded. `code` is the machine name (Decision O); `message` is the TS
/// sentence with the code spliced in as its first token (`${code}: ${message}`,
/// records.ts:343-351), so every renderer between here and the model carries the name.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordRejection {
    pub code: &'static str,
    pub message: String,
    /// The structured twin a wrapper or a route switches on (Decision O). `None` for the
    /// shape rejections that carry no payload.
    pub details: Option<Value>,
}

impl RecordRejection {
    fn new(code: &'static str, message: impl Into<String>, details: Option<Value>) -> Self {
        Self {
            code,
            // The code IS the first token of the message (records.ts:348): one splice, so a
            // caller that only reads the prose still greps the name.
            message: format!("{code}: {}", message.into()),
            details,
        }
    }
}

// The codes, one constant each so the call sites read like the TS table.
const INVALID_INPUT: &str = "invalid-input";
const UNKNOWN_COLLECTION: &str = "unknown-collection";
const COLLECTION_EXISTS: &str = "collection-exists";
const COLLECTION_NOT_EMPTY: &str = "collection-not-empty";
const COLLECTION_PERMANENT: &str = "collection-permanent";
const REVISION_EPOCH_RESET: &str = "revision-epoch-reset";
const DEFINITION_INVALID: &str = "definition-invalid";
const RECORD_CAP: &str = "record-cap";
const STORE_FULL: &str = "store-full";
const UNKNOWN_FIELD: &str = "unknown-field";
const INVALID_FIELD: &str = "invalid-field";
const FIELD_TOO_LONG: &str = "field-too-long";
const FIELD_TOO_MANY_ITEMS: &str = "field-too-many-items";
const FIELD_OUT_OF_RANGE: &str = "field-out-of-range";
const UNKNOWN_RECORD: &str = "unknown-record";
const GUARDED_WRITE: &str = "guarded-write";
const STALE_RECORD: &str = "stale-record";
const BATCH_CONFLICT: &str = "batch-conflict";

/// R-0010 — the ONE wording for a `define` sent beside a `collection` (records.ts:359-360).
const DEFINE_WITH_COLLECTION_MESSAGE: &str =
    "records \"define\" registers a NEW collection, so it takes no \"collection\" beside it.";

// ---------------------------------------------------------------------------
// The collection specs (core/task.ts, core/chapter.ts, core/profile.ts, core/location.ts)
// ---------------------------------------------------------------------------

/// The five declared field types (the define schema: text, boolean, integer, enum, strings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FieldType {
    Text,
    Boolean,
    Integer,
    Enum,
    Strings,
}

/// The count facet: `true` on an enum (one count per declared value), or `{ key,
/// complement }` on a boolean (the output key names, never booleans — D4).
///
/// The WIRE form is the declaration form (`true` / `{ key, complement? }`), which a derived
/// `untagged` enum would NOT round-trip (a unit variant serializes as null), so both sides
/// are hand-written to match the readers below byte-for-byte.
#[derive(Clone, Debug, PartialEq)]
pub enum CountFacet {
    True,
    Facet {
        key: String,
        complement: Option<String>,
    },
}

impl Serialize for CountFacet {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            CountFacet::True => serializer.serialize_bool(true),
            CountFacet::Facet { key, complement } => {
                let mut map =
                    serializer.serialize_map(Some(if complement.is_some() { 2 } else { 1 }))?;
                map.serialize_entry("key", key)?;

                if let Some(complement) = complement {
                    map.serialize_entry("complement", complement)?;
                }

                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for CountFacet {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Value::deserialize(deserializer)?;

        if let Some(flag) = raw.as_bool() {
            return if flag {
                Ok(CountFacet::True)
            } else {
                Err(serde::de::Error::custom(
                    "count must be `true` or an object.",
                ))
            };
        }

        let facet = raw
            .as_object()
            .ok_or_else(|| serde::de::Error::custom("count must be `true` or an object."))?;
        let key = facet
            .get("key")
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())
            .ok_or_else(|| serde::de::Error::custom("count.key must be a non-empty string."))?
            .to_owned();
        let complement = match facet.get("complement") {
            None | Some(Value::Null) => None,
            Some(text) => Some(
                text.as_str()
                    .ok_or_else(|| serde::de::Error::custom("count.complement must be a string."))?
                    .to_owned(),
            ),
        };

        Ok(CountFacet::Facet { key, complement })
    }
}

/// One declared field (readFieldDefinition's accepted shape, records.ts:1512-1722).
/// Optional keys stay ABSENT rather than `None`-valued on the wire: a key present with a
/// null value breaks the deep-equal the byte budget measures against.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FieldSpec {
    pub key: String,
    #[serde(rename = "type")]
    pub field_type: FieldType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_items: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub get_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sortable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<CountFacet>,
}

impl FieldSpec {
    /// A field's character cap (`fieldCapOf`, records.ts:397-398): `strings` caps its
    /// ELEMENTS; the array itself is capped by `max_items`.
    fn cap(&self) -> Option<u64> {
        match self.field_type {
            FieldType::Text | FieldType::Strings => self.max_length,
            _ => None,
        }
    }

    fn required(&self) -> bool {
        self.required == Some(true)
    }

    fn get_only(&self) -> bool {
        self.get_only == Some(true)
    }

    fn sortable(&self) -> bool {
        self.sortable == Some(true)
    }

    /// The declared default as a hand-out copy (arrays copy, so a caller pushing into a
    /// stored array cannot widen the spec — records.ts:2923-2927).
    fn default_value(&self) -> Option<Value> {
        self.default.clone()
    }
}

/// The wrapper half of a built-in definition: which tool serves the collection and under
/// what domain vocabulary (records.ts:1845-1857).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WrapperSpec {
    pub tool: String,
    pub plural: String,
    pub singular: String,
    pub style: WrapperStyle,
}

/// `batch` (tasks: the patch list under the plural key) vs `action` (the three story
/// collections: `{ action, id?, ...fields }`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WrapperStyle {
    Batch,
    Action,
}

/// One collection's definition. Field order is load-bearing: it decides the key order of
/// every emitted entry, every persisted entry and every `fields` array in the change log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CollectionDefinition {
    pub name: String,
    pub fields: Vec<FieldSpec>,
    pub max_records: u64,
    pub response_budget_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrapper: Option<WrapperSpec>,
}

impl CollectionDefinition {
    /// The human-facing label: the wrapper's singular noun when it has one, else `record`
    /// (`recordLabel`, records.ts:372-373 — a `define`d collection's NAME is not a noun).
    fn label(&self) -> &'static str {
        match &self.wrapper {
            Some(wrapper) => match wrapper.singular.as_str() {
                "task" => "task",
                "chapter" => "chapter",
                "profile" => "profile",
                "location" => "location",
                _ => "record",
            },
            None => "record",
        }
    }

    /// The plural twin (`recordLabelPlural`, records.ts:378-379).
    fn label_plural(&self) -> &'static str {
        match &self.wrapper {
            Some(wrapper) => match wrapper.plural.as_str() {
                "tasks" => "tasks",
                "chapters" => "chapters",
                "profiles" => "profiles",
                "locations" => "locations",
                _ => "records",
            },
            None => "records",
        }
    }

    /// `"<n> <noun>"` with singular/plural agreement (`countedRecords`, records.ts:385-386).
    fn counted_records(&self, count: u64) -> String {
        format!(
            "{count} {}",
            if count == 1 {
                self.label()
            } else {
                self.label_plural()
            }
        )
    }

    /// The label argument errors quote (`callLabelOf`, records.ts:392-393).
    fn call_label(&self) -> &str {
        match &self.wrapper {
            Some(wrapper) => wrapper.tool.as_str(),
            None => self.name.as_str(),
        }
    }

    fn field(&self, key: &str) -> Option<&FieldSpec> {
        self.fields.iter().find(|field| field.key == key)
    }

    fn sort_key(&self) -> Option<&FieldSpec> {
        self.fields.iter().find(|field| field.sortable())
    }
}

/// The four built-in field specs, one constructor each so the bounds read like the TS files.
fn field(key: &str, field_type: FieldType) -> FieldSpec {
    FieldSpec {
        key: key.to_owned(),
        field_type,
        required: None,
        max_length: None,
        max_items: None,
        values: None,
        max: None,
        default: None,
        get_only: None,
        sortable: None,
        count: None,
    }
}

/// `TASKS_COLLECTION` (core/task.ts:42-77): `text` required and never blank, `completed`
/// defaults to false with the boolean facet that makes `{ total, completed, pending }`.
fn tasks_collection() -> CollectionDefinition {
    CollectionDefinition {
        name: "tasks".to_owned(),
        max_records: MAX_RECORDS,
        response_budget_bytes: 64 * 1_024,
        wrapper: Some(WrapperSpec {
            tool: "tasks".to_owned(),
            plural: "tasks".to_owned(),
            singular: "task".to_owned(),
            style: WrapperStyle::Batch,
        }),
        fields: vec![
            FieldSpec {
                required: Some(true),
                max_length: Some(MAX_TEXT),
                ..field("text", FieldType::Text)
            },
            FieldSpec {
                default: Some(json!(false)),
                count: Some(CountFacet::Facet {
                    key: "completed".to_owned(),
                    complement: Some("pending".to_owned()),
                }),
                ..field("completed", FieldType::Boolean)
            },
        ],
    }
}

/// `CHAPTERS_COLLECTION` (core/chapter.ts:39-70): `content` is `getOnly` (only a
/// single-record `get` returns the body), `order` is the ascending sort key (max
/// ±1,000,000), `status` is the closed enum whose values become the count facets.
fn chapters_collection() -> CollectionDefinition {
    CollectionDefinition {
        name: "chapters".to_owned(),
        max_records: MAX_RECORDS,
        response_budget_bytes: 64 * 1_024,
        wrapper: Some(WrapperSpec {
            tool: "chapters".to_owned(),
            plural: "chapters".to_owned(),
            singular: "chapter".to_owned(),
            style: WrapperStyle::Action,
        }),
        fields: vec![
            FieldSpec {
                required: Some(true),
                max_length: Some(200),
                ..field("title", FieldType::Text)
            },
            FieldSpec {
                required: Some(true),
                max_length: Some(MAX_TEXT),
                ..field("summary", FieldType::Text)
            },
            FieldSpec {
                max_length: Some(MAX_TEXT),
                default: Some(json!("")),
                get_only: Some(true),
                ..field("content", FieldType::Text)
            },
            FieldSpec {
                values: Some(vec![
                    "planned".to_owned(),
                    "draft".to_owned(),
                    "complete".to_owned(),
                ]),
                default: Some(json!("planned")),
                count: Some(CountFacet::True),
                ..field("status", FieldType::Enum)
            },
            FieldSpec {
                max: Some(1_000_000),
                sortable: Some(true),
                ..field("order", FieldType::Integer)
            },
        ],
    }
}

/// `PROFILES_COLLECTION` (core/profile.ts:37-59): the one field `locations` does not have —
/// `traits`, a trimmed, de-duplicated string array (normalize first, cap the survivors).
fn profiles_collection() -> CollectionDefinition {
    CollectionDefinition {
        name: "profiles".to_owned(),
        max_records: MAX_RECORDS,
        response_budget_bytes: 64 * 1_024,
        wrapper: Some(WrapperSpec {
            tool: "profiles".to_owned(),
            plural: "profiles".to_owned(),
            singular: "profile".to_owned(),
            style: WrapperStyle::Action,
        }),
        fields: vec![
            FieldSpec {
                required: Some(true),
                max_length: Some(200),
                ..field("name", FieldType::Text)
            },
            FieldSpec {
                required: Some(true),
                max_length: Some(MAX_TEXT),
                ..field("description", FieldType::Text)
            },
            FieldSpec {
                max_length: Some(200),
                max_items: Some(32),
                default: Some(json!([])),
                ..field("traits", FieldType::Strings)
            },
            FieldSpec {
                max_length: Some(MAX_TEXT),
                default: Some(json!("")),
                ..field("notes", FieldType::Text)
            },
        ],
    }
}

/// `LOCATIONS_COLLECTION` (core/location.ts:21-35): deliberately the smallest collection.
fn locations_collection() -> CollectionDefinition {
    CollectionDefinition {
        name: "locations".to_owned(),
        max_records: MAX_RECORDS,
        response_budget_bytes: 64 * 1_024,
        wrapper: Some(WrapperSpec {
            tool: "locations".to_owned(),
            plural: "locations".to_owned(),
            singular: "location".to_owned(),
            style: WrapperStyle::Action,
        }),
        fields: vec![
            FieldSpec {
                required: Some(true),
                max_length: Some(200),
                ..field("name", FieldType::Text)
            },
            FieldSpec {
                required: Some(true),
                max_length: Some(MAX_TEXT),
                ..field("description", FieldType::Text)
            },
            FieldSpec {
                max_length: Some(MAX_TEXT),
                default: Some(json!("")),
                ..field("notes", FieldType::Text)
            },
        ],
    }
}

/// `BUILTIN_RECORD_COLLECTIONS` (records.ts:1488-1493), declaration order — also the order
/// a fresh store lists them in, and the order an `unknown-collection` refusal quotes.
fn builtin_collections() -> Vec<CollectionDefinition> {
    vec![
        tasks_collection(),
        chapters_collection(),
        profiles_collection(),
        locations_collection(),
    ]
}

/// The names that are permanent: a built-in collection cannot be dropped even when empty
/// (Decision M, records.ts:1497-1499).
fn builtin_names() -> Vec<String> {
    builtin_collections()
        .into_iter()
        .map(|definition| definition.name)
        .collect()
}

/// The keys every entry owns and a field may therefore never claim (records.ts:458).
const RESERVED_ENTRY_KEYS: [&str; 5] = ["id", "rev", "updatedBy", "updatedThreadId", "updatedAt"];

/// The documented keys a field spec may carry (records.ts:1530-1542).
const FIELD_SPEC_KEYS: [&str; 11] = [
    "key",
    "type",
    "required",
    "maxLength",
    "maxItems",
    "values",
    "max",
    "default",
    "getOnly",
    "sortable",
    "count",
];
// ---------------------------------------------------------------------------
// Entries, changes and collection state
// ---------------------------------------------------------------------------

/// The change ops a window may contain (`claim`/`release` are GONE — Decision P).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RecordOp {
    Add,
    Update,
    Remove,
}

/// One stored record: the id, its content revision, the DECLARED fields present (canonical
/// order), and the attribution triple. Optional keys stay ABSENT (Decision L: a snapshot
/// naming a departed agent restores and reports it unchanged).
#[derive(Clone, Debug, PartialEq)]
pub struct StoredEntry {
    pub id: String,
    pub rev: u64,
    pub fields: Map<String, Value>,
    pub updated_by: Option<String>,
    pub updated_thread_id: Option<String>,
    pub updated_at: Option<String>,
}

impl StoredEntry {
    /// `copyEntry` (records.ts:492-522): the wire copy in canonical key order — id, declared
    /// fields, rev, attribution tail. `full` keeps `getOnly` fields (a single-record `get`,
    /// and R9's payload); every page, mutation result and snapshot copy uses the projection.
    /// A `getOnly` field that is present but excluded is DROPPED, not emptied: a projection
    /// carrying `content: ''` would read as "this chapter has no body".
    fn to_wire(&self, definition: &CollectionDefinition, full: bool) -> Value {
        let mut wire = Map::new();
        wire.insert("id".to_owned(), json!(self.id));

        for field in &definition.fields {
            if field.get_only() && !full {
                continue;
            }

            if let Some(value) = self.fields.get(&field.key) {
                wire.insert(field.key.clone(), value.clone());
            }
        }

        wire.insert("rev".to_owned(), json!(self.rev));

        if let Some(by) = &self.updated_by {
            wire.insert("updatedBy".to_owned(), json!(by));
        }
        if let Some(thread) = &self.updated_thread_id {
            wire.insert("updatedThreadId".to_owned(), json!(thread));
        }
        if let Some(at) = &self.updated_at {
            wire.insert("updatedAt".to_owned(), json!(at));
        }

        Value::Object(wire)
    }

    /// A record's stored value for one field (`valueOfField`, records.ts:2914-2928): the
    /// stored value, else the spec's default (copied).
    fn value_of(&self, definition: &CollectionDefinition, key: &str) -> Option<Value> {
        if let Some(value) = self.fields.get(key) {
            return Some(value.clone());
        }

        definition.field(key).and_then(FieldSpec::default_value)
    }
}

/// One retained change event — an EVENT ENVELOPE, never a diff: `update` names WHICH fields
/// moved and never their values (records.ts:526-535 key order).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordChange {
    pub rev: u64,
    pub id: String,
    pub op: RecordOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    pub at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_rev: Option<u64>,
}

/// One entry of the STORE-WIDE feed (W9b, `RecordStoreChange` records.ts types:2505-2509):
/// the collection's change entry (`rev` stays THAT collection's revision, as in
/// [`RecordChange`]) plus the store-wide position `seq` the client cursors on, and the
/// collection it belongs to. `seq` is the store revision each event was recorded at.
#[derive(Clone, Debug, PartialEq)]
pub struct RecordStoreChange {
    pub seq: u64,
    pub collection: String,
    pub rev: u64,
    pub id: String,
    pub op: RecordOp,
    pub by: Option<String>,
    pub thread_id: Option<String>,
    pub at: String,
    pub fields: Option<Vec<String>>,
    pub item_rev: Option<u64>,
}

impl RecordStoreChange {
    /// The detached mirror of a stamped per-collection event (TS's `copyChange` shape: the
    /// feed copies the entry, so one event's two views never alias, and a `fields` array is
    /// a fresh vector on both sides).
    fn from_change(collection: &str, seq: u64, change: &RecordChange) -> Self {
        Self {
            seq,
            collection: collection.to_owned(),
            rev: change.rev,
            id: change.id.clone(),
            op: change.op,
            by: change.by.clone(),
            thread_id: change.thread_id.clone(),
            at: change.at.clone(),
            fields: change.fields.clone(),
            item_rev: change.item_rev,
        }
    }
}

/// One collection's live state. `items` is insertion order EXCEPT where a sortable field
/// reorders the view; the live array is never sorted, so an unordered record's position
/// stays stable (the historical chapter rule).
#[derive(Clone, Debug, PartialEq)]
pub struct CollectionState {
    pub definition: CollectionDefinition,
    pub items: Vec<StoredEntry>,
    pub store_rev: u64,
    pub changes: Vec<RecordChange>,
}

impl CollectionState {
    /// `freshState` (records.ts:3459-3469). R3: a re-`define` of a dropped name inherits the
    /// epoch, so its starting revision is passed in; a first-time name starts at 0.
    fn fresh(definition: CollectionDefinition, store_rev: u64) -> Self {
        Self {
            definition,
            items: Vec::new(),
            store_rev,
            changes: Vec::new(),
        }
    }

    fn find(&self, id: &str) -> Option<&StoredEntry> {
        self.items.iter().find(|item| item.id == id)
    }

    fn find_mut(&mut self, id: &str) -> Option<&mut StoredEntry> {
        self.items.iter_mut().find(|item| item.id == id)
    }
}

/// The caller identity, resolved from the ToolContext by the door (Decision L: immutable
/// from arguments). `by` is what makes a write guarded, attributed or logged at all.
#[derive(Clone, Debug, Default)]
pub struct CallerIdentity {
    pub by: Option<String>,
    pub thread_id: Option<String>,
}

/// One committed call's answer: the delivered envelope plus whether the call STORED
/// anything (the store-side persistence decision — a read, a no-op patch, a `describe` and
/// every refusal commit nothing).
#[derive(Clone, Debug)]
pub struct CallOutcome {
    pub result: Value,
    pub mutated: bool,
}

// ---------------------------------------------------------------------------
// The engine
// ---------------------------------------------------------------------------

/// The per-session record engine (TS's `createRecordEngine()` closure, records.ts:3350).
#[derive(Clone, Debug)]
pub struct RecordsStore {
    /// Insertion order IS declaration order: built-ins first, then anything an agent
    /// `define`s. A `Vec` of states because the declaration order is what an
    /// `unknown-collection` refusal quotes.
    collections: Vec<CollectionState>,
    /// THE id counter — one for the whole store, not one per collection (F3). Restarts at
    /// 1 after reset (a reset is a clean start: the conversation and every id referring to
    /// it are gone too).
    next_id: u64,
    /// R3/T3.1 — the per-NAME storeRev high-water mark (records.ts:3381). RUNTIME state,
    /// deliberately NOT part of the snapshot: a restore re-seeds it from each restored
    /// collection's storeRev (keep-or-raise, never lower).
    high_water: BTreeMap<String, u64>,
    /// The lowest `since` the CURRENT epoch of a name accepts; absent means the name has
    /// never been re-defined (records.ts:3386).
    epoch_floors: BTreeMap<String, u64>,
    /// Set by the apply path (and `define`/`drop`) of the call in flight; the store's
    /// persistence decision reads it after `execute` returns.
    mutated: bool,
    // -----------------------------------------------------------------------
    // R2a/R3a — the store-wide feed (W9b, the observation plane's only new state;
    // records.ts:3396-3420). A SECOND, STORE-level FIFO of the same change entries
    // `push_change` logs per collection, each stamped with a store-wide `seq` and its
    // collection name: a live panel shows every collection at once and needs ONE cursor
    // across them, while the per-collection windows (Decision B) stay per-collection.
    // RUNTIME-ONLY, like the high-water marks: the snapshot's key set is exact, so a
    // restart starts with an empty feed — the delta reader reports `reset: true` and the
    // client re-bootstraps, which is what a restart needs anyway. ALWAYS MAINTAINED (not
    // only while subscribed): the REST read is a poll source for a host with no live
    // subscriber, and 200 detached entries is a bound the per-collection windows accept.
    // -----------------------------------------------------------------------
    store_rev: u64,
    collections_rev: u64,
    store_feed: Vec<RecordStoreChange>,
}

impl RecordsStore {
    /// A fresh engine: the four built-ins, empty, ids starting at 1 (records.ts:3471-3474).
    #[must_use]
    pub fn fresh() -> Self {
        let mut collections = Vec::new();
        let mut high_water = BTreeMap::new();

        for definition in builtin_collections() {
            let name = definition.name.clone();
            collections.push(CollectionState::fresh(definition, 0));
            high_water.insert(name, 0);
        }

        Self {
            collections,
            next_id: 1,
            high_water,
            epoch_floors: BTreeMap::new(),
            mutated: false,
            store_rev: 0,
            collections_rev: 0,
            store_feed: Vec::new(),
        }
    }

    // -----------------------------------------------------------------------
    // Name resolution and the built-in facts
    // -----------------------------------------------------------------------

    fn collection(&self, name: &str) -> Option<&CollectionState> {
        self.collections
            .iter()
            .find(|state| state.definition.name == name)
    }

    fn names(&self) -> Vec<String> {
        self.collections
            .iter()
            .map(|state| state.definition.name.clone())
            .collect()
    }

    /// The definition a wrapper TOOL name serves (records.ts:5129-5140's map, read side).
    fn definition_of_tool(&self, tool: &str) -> Option<&CollectionDefinition> {
        self.collections.iter().find_map(|state| {
            state
                .definition
                .wrapper
                .as_ref()
                .filter(|wrapper| wrapper.tool == tool)
                .map(|_| &state.definition)
        })
    }

    fn state_index_of_tool(&self, tool: &str) -> Option<usize> {
        self.collections.iter().position(|state| {
            state
                .definition
                .wrapper
                .as_ref()
                .is_some_and(|wrapper| wrapper.tool == tool)
        })
    }

    fn seed_high_water(&mut self, name: &str, store_rev: u64) {
        let prior = self.high_water.get(name).copied();

        self.high_water.insert(
            name.to_owned(),
            match prior {
                Some(prior) if prior >= store_rev => prior,
                _ => store_rev,
            },
        );
    }

    /// `findCollection` (records.ts:3481-3504): an unknown name is a LOUD refusal naming the
    /// defined collections (Decision C), never an empty list.
    fn find_collection(&self, name: &Value) -> Result<&CollectionState, RecordRejection> {
        let text = name.as_str().map(str::trim).unwrap_or_default();

        if text.is_empty() {
            return Err(RecordRejection::new(
                UNKNOWN_COLLECTION,
                format!(
                    "records requires a non-empty \"collection\" string; defined collections: {}.",
                    self.names().join(", ")
                ),
                None,
            ));
        }

        self.collection(text).ok_or_else(|| {
            RecordRejection::new(
                UNKNOWN_COLLECTION,
                format!(
                    "records has no collection \"{text}\"; defined collections: {}. Pass \"define\" to create a new one.",
                    self.names().join(", ")
                ),
                Some(json!({ "collection": text, "defined": self.names() })),
            )
        })
    }

    /// Which OTHER collection holds this id, if any (R5/T5.1 `ownerOf`): ids are unique
    /// across collections (F3), so the answer is unambiguous.
    fn owner_of(&self, id: &str) -> Option<String> {
        self.collections.iter().find_map(|state| {
            state
                .items
                .iter()
                .any(|item| item.id == id)
                .then(|| state.definition.name.clone())
        })
    }

    /// `everMinted` (0011, records.ts:3995-3999): the global monotonic counter — an id at or
    /// above the next slot was never anything at all.
    fn ever_minted(&self, id: &str) -> bool {
        id.parse::<u64>()
            .is_ok_and(|numeric| (1..self.next_id).contains(&numeric))
    }

    // -----------------------------------------------------------------------
    // The change window
    // -----------------------------------------------------------------------

    /// `pushChange` (records.ts:3512-3543): bump the collection's revision, append the entry
    /// with it, keep the window bounded (FIFO), and ANSWER with the stamped entry so the caller
    /// can mirror it into the store-wide feed (W9b, [`RecordsStore::mirror_change`]).
    ///
    /// A FREE function on purpose: the apply loop holds `&mut CollectionState` out of the
    /// store while minting ids, and a `&self` receiver here would be a second borrow. The
    /// per-collection window is written FIRST (the pinned tool contract), the feed mirror after.
    fn push_change(state: &mut CollectionState, mut change: RecordChange) -> RecordChange {
        state.store_rev += 1;
        change.rev = state.store_rev;
        state.changes.push(change.clone());

        if state.changes.len() > MAX_CHANGES {
            state.changes.drain(0..state.changes.len() - MAX_CHANGES);
        }

        change
    }

    /// W9b — mirror one stamped per-collection event into the store-wide feed (TS's
    /// `pushChange` tail, records.ts:3528-3542): the store revision steps once per RECORDED
    /// event, the feed entry carries the collection name and the SAME revision as `rev`, and
    /// the window stays bounded (FIFO at [`MAX_CHANGES`]). Order is fixed by TS: the
    /// per-collection window is written first (inside [`Self::push_change`]), so every
    /// existing result contract sees exactly the bytes it saw before and the feed is a pure
    /// addition.
    ///
    /// A FREE function taking the two feed fields, NOT `&mut self`: the apply loop holds a
    /// live mutable borrow of `self.collections[...]`, so the call site passes the DISJOINT
    /// fields (`&mut self.store_rev, &mut self.store_feed`) — the same borrow-splitting trick
    /// the loop reads `self.next_id` with (records.rs apply-loop header).
    fn mirror_change(
        store_rev: &mut u64,
        store_feed: &mut Vec<RecordStoreChange>,
        collection: &str,
        change: &RecordChange,
    ) {
        *store_rev += 1;

        store_feed.push(RecordStoreChange::from_change(
            collection, *store_rev, change,
        ));

        if store_feed.len() > MAX_CHANGES {
            store_feed.drain(0..store_feed.len() - MAX_CHANGES);
        }
    }

    /// `windowFloor` (records.ts:2265-2273): the RESUME FLOOR — the oldest retained event's
    /// revision, or the collection's current `storeRev` when the window is EMPTY (R2/D2: the
    /// empty window reports `storeRev`, NOT `storeRev + 1`, so the value is always a legal
    /// next `since`).
    fn window_floor(state: &CollectionState) -> u64 {
        state
            .changes
            .first()
            .map_or(state.store_rev, |change| change.rev)
    }

    /// `droppedEventsOf` (records.ts:2283-2293): how many recorded events between `since`
    /// and the floor are gone for good. An EMPTY window's floor is a resume point, so every
    /// event in `(since, storeRev]` is lost; a non-empty window keeps its oldest event and
    /// only the events strictly below it are gone. Both branches clamp at 0.
    fn dropped_events(state: &CollectionState, since: u64) -> u64 {
        match state.changes.first() {
            None => state.store_rev.saturating_sub(since),
            Some(oldest) => oldest.rev.saturating_sub(since).saturating_sub(1),
        }
    }
}

// ---------------------------------------------------------------------------
// Argument readers (records.ts:981-1267) — one shape rule each, engine-wide
// ---------------------------------------------------------------------------

/// `readOffset` (records.ts:981-992): absent is 0; anything else a non-negative integer.
fn read_offset(label: &str, value: Option<&Value>) -> Result<u64, RecordRejection> {
    let Some(value) = value else {
        return Ok(0);
    };

    value.as_u64().ok_or_else(|| {
        RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"offset\" must be a non-negative integer when provided."),
            None,
        )
    })
}

/// `readLimit` (records.ts:994-1009): absent is the default; 1..=100 otherwise.
fn read_limit(label: &str, value: Option<&Value>) -> Result<u64, RecordRejection> {
    let Some(value) = value else {
        return Ok(LIST_DEFAULT_LIMIT);
    };

    match value.as_u64() {
        Some(limit) if (1..=LIST_MAX_LIMIT).contains(&limit) => Ok(limit),
        _ => Err(RecordRejection::new(
            INVALID_INPUT,
            format!(
                "{label} \"limit\" must be an integer between 1 and {LIST_MAX_LIMIT} when provided."
            ),
            None,
        )),
    }
}

/// `readAfterId` (records.ts:1015-1035): the keyset cursor is a DECIMAL id string — the
/// same shape rule as a persisted id, so a cursor copied out of a page always parses.
fn read_after_id(label: &str, value: Option<&Value>) -> Result<Option<String>, RecordRejection> {
    let Some(value) = value else {
        return Ok(None);
    };

    let Some(text) = value.as_str() else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"afterId\" must be a decimal record id string when provided."),
            None,
        ));
    };

    let trimmed = text.trim();

    if trimmed.is_empty() || !trimmed.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"afterId\" must be a decimal record id string when provided."),
            None,
        ));
    }

    // The safe-integer bound: 2^53-1, the same figure `api/records.rs` states.
    if trimmed
        .parse::<u64>()
        .ok()
        .is_some_and(|id| id > (1_u64 << 53) - 1)
    {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"afterId\" is larger than a safe integer."),
            None,
        ));
    }

    Ok(Some(trimmed.to_owned()))
}

/// `readSince` (records.ts:1039-1050): a non-negative integer watermark.
fn read_since(label: &str, value: Option<&Value>) -> Result<Option<u64>, RecordRejection> {
    let Some(value) = value else {
        return Ok(None);
    };

    value.as_u64().map(Some).ok_or_else(|| {
        RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"since\" must be a non-negative integer when provided."),
            None,
        )
    })
}

/// `readMergeDisjoint` (records.ts:1052-1063) / `readDescribe` (records.ts:1067-1078): a
/// boolean, and only `true` means anything. A non-boolean is a caller error, never coerced.
fn read_flag(label: &str, key: &str, value: Option<&Value>) -> Result<bool, RecordRejection> {
    let Some(value) = value else {
        return Ok(false);
    };

    value.as_bool().ok_or_else(|| {
        RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"{key}\" must be a boolean when provided."),
            None,
        )
    })
}

/// `readWhere` (records.ts:1089-1165): the equality filter, validated against the
/// collection's DECLARED fields. A typo must be a refusal naming the typo, never an empty
/// page (Decision C). Terms are STRICT equality; a `strings` field cannot be filtered.
fn read_where(
    label: &str,
    definition: &CollectionDefinition,
    value: Option<&Value>,
) -> Result<Option<Map<String, Value>>, RecordRejection> {
    let Some(value) = value else {
        return Ok(None);
    };

    let Some(terms) = value.as_object() else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!(
                "{label} \"where\" must be an object of {{ field: value }} equality terms when provided."
            ),
            None,
        ));
    };

    let declared: Vec<String> = definition
        .fields
        .iter()
        .map(|field| field.key.clone())
        .collect();
    let mut where_map = Map::new();

    for (key, term) in terms {
        let Some(field) = definition.field(key) else {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"where\" has no field \"{key}\"; filterable fields: {}.",
                    declared.join(", ")
                ),
                None,
            ));
        };

        let sent = serde_json::to_string(term).unwrap_or_default();

        match field.field_type {
            FieldType::Strings => {
                return Err(RecordRejection::new(
                    INVALID_INPUT,
                    format!(
                        "{label} \"where\" cannot filter the strings field \"{key}\"; an equality term is a text, integer, enum or boolean value."
                    ),
                    None,
                ));
            }
            FieldType::Boolean if !term.is_boolean() => {
                return Err(RecordRejection::new(
                    INVALID_INPUT,
                    format!(
                        "{label} \"where.{key}\" must be a boolean to filter a boolean field; got {sent}."
                    ),
                    None,
                ));
            }
            FieldType::Integer if term.as_i64().is_none() => {
                return Err(RecordRejection::new(
                    INVALID_INPUT,
                    format!(
                        "{label} \"where.{key}\" must be an integer to filter an integer field; got {sent}."
                    ),
                    None,
                ));
            }
            FieldType::Text if !term.is_string() => {
                return Err(RecordRejection::new(
                    INVALID_INPUT,
                    format!(
                        "{label} \"where.{key}\" must be a string to filter a text field; got {sent}."
                    ),
                    None,
                ));
            }
            FieldType::Enum => {
                let allowed = field.values.clone().unwrap_or_default();

                if term
                    .as_str()
                    .is_none_or(|text| !allowed.iter().any(|value| value == text))
                {
                    return Err(RecordRejection::new(
                        INVALID_INPUT,
                        format!(
                            "{label} \"where.{key}\" must be one of: {}; got {sent}.",
                            allowed.join(", ")
                        ),
                        None,
                    ));
                }
            }
            FieldType::Text => {}
            FieldType::Boolean | FieldType::Integer => {}
        }

        // A stored text is trimmed on the way IN, so the term is trimmed to meet it —
        // otherwise `where: { text: "done " }` would find nothing for "done".
        where_map.insert(
            key.clone(),
            if field.field_type == FieldType::Text {
                json!(term.as_str().unwrap_or_default().trim())
            } else {
                term.clone()
            },
        );
    }

    Ok(Some(where_map))
}

/// `matchesWhere` (records.ts:1171-1177): exact equality on every key (AND). A record that
/// has no value for a filtered field never matches it — the honest answer for an optional
/// field the writer left out.
fn matches_where(entry: &StoredEntry, where_map: &Map<String, Value>) -> bool {
    where_map
        .iter()
        .all(|(key, term)| entry.fields.get(key) == Some(term))
}

/// `readId` (records.ts:1181-1190): one trimmed, non-empty id, reported BEFORE the lookup.
fn read_id(label: &str, value: &Value, field: &str) -> Result<String, RecordRejection> {
    let Some(text) = value.as_str() else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} {field} must be a non-empty record id string."),
            None,
        ));
    };

    if text.trim().is_empty() {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} {field} must be a non-empty record id string."),
            None,
        ));
    }

    Ok(text.trim().to_owned())
}

/// `readIdList` (records.ts:1193-1220): one id-only list (`remove`, `ids`) with the same
/// shape rules per element, and the batch bound on the list length.
fn read_id_list(
    label: &str,
    value: Option<&Value>,
    field: &str,
    max: usize,
) -> Result<Vec<String>, RecordRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"{field}\" must be an array of record id strings when provided."),
            None,
        ));
    };

    if entries.len() > max {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!(
                "{label} \"{field}\" has {} ids; the most one call may name is {max}.",
                entries.len()
            ),
            None,
        ));
    }

    entries
        .iter()
        .enumerate()
        .map(|(index, entry)| read_id(label, entry, &format!("\"{field}[{index}]\"")))
        .collect()
}

/// `readExpects` (records.ts:1225-1267): the CAS preconditions. One id may be named at
/// most once, and `rev` must be a positive integer.
fn read_expects(label: &str, value: Option<&Value>) -> Result<Vec<(String, u64)>, RecordRejection> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    let Some(entries) = value.as_array() else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"expects\" must be an array of {{ id, rev }} objects when provided."),
            None,
        ));
    };

    let mut expects: Vec<(String, u64)> = Vec::new();

    for (index, entry) in entries.iter().enumerate() {
        let field = format!("\"expects[{index}]\"");

        let Some(entry) = entry.as_object() else {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!("{label} {field} must be an object with an \"id\" and a \"rev\"."),
                None,
            ));
        };

        let id = read_id(
            label,
            entry.get("id").unwrap_or(&Value::Null),
            &format!("\"expects[{index}].id\""),
        )?;

        let rev = entry
            .get("rev")
            .and_then(Value::as_u64)
            .filter(|rev| *rev >= 1)
            .ok_or_else(|| {
                RecordRejection::new(
                    INVALID_INPUT,
                    format!(
                        "{label} \"expects[{index}].rev\" must be a positive integer (the revision you read)."
                    ),
                    None,
                )
            })?;

        if expects.iter().any(|(known, _)| *known == id) {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!("{label} \"expects\" lists id \"{id}\" more than once."),
                None,
            ));
        }

        expects.push((id, rev));
    }

    Ok(expects)
}

// ---------------------------------------------------------------------------
// Field validation — the one place a value becomes a stored value
// (normalizeFieldValue, records.ts:1300-1480)
// ---------------------------------------------------------------------------

/// The UTF-16 code-unit length every cap in this file is measured in (records.ts:1293-1299):
/// one astral-plane emoji is TWO code units, so a `maxLength: 4000` body holds ~2,000 of them.
fn utf16_len(text: &str) -> u64 {
    text.encode_utf16().count() as u64
}

/// One normalized value. `drops` is the write path's out-param (finding 3): the per-field
/// count of input `strings` entries normalization dropped.
fn normalize_field_value(
    label: &str,
    field: &FieldSpec,
    value: &Value,
    index: Option<usize>,
    drops: Option<&mut BTreeMap<String, u64>>,
) -> Result<Value, RecordRejection> {
    let at = index.map_or(String::new(), |index| format!("entry {} ", index + 1));

    match field.field_type {
        FieldType::Boolean => value.as_bool().map(|value| json!(value)).ok_or_else(|| {
            RecordRejection::new(
                INVALID_FIELD,
                format!("{label} \"{}\" must be a boolean when provided.", field.key),
                None,
            )
        }),
        FieldType::Integer => {
            let Some(number) = value.as_i64() else {
                return Err(RecordRejection::new(
                    INVALID_FIELD,
                    format!(
                        "{label} \"{}\" must be an integer when provided.",
                        field.key
                    ),
                    None,
                ));
            };

            if let Some(max) = field.max
                && number.abs() > max
            {
                // Finding 5 — its own code and a sentence that names the BOUND kind: a range
                // violation is not a length violation, and the fix sentences differ.
                return Err(RecordRejection::new(
                    FIELD_OUT_OF_RANGE,
                    format!(
                        "{label} \"{}\" is {number}; its magnitude limit is {max}.",
                        field.key
                    ),
                    None,
                ));
            }

            Ok(json!(number))
        }
        FieldType::Enum => {
            let values = field.values.clone().unwrap_or_default();

            if value
                .as_str()
                .is_some_and(|text| values.iter().any(|allowed| allowed == text))
            {
                Ok(value.clone())
            } else {
                Err(RecordRejection::new(
                    INVALID_FIELD,
                    format!(
                        "{label} \"{}\" must be one of: {}.",
                        field.key,
                        values.join(", ")
                    ),
                    None,
                ))
            }
        }
        FieldType::Strings => {
            let Some(raw) = value.as_array() else {
                return Err(RecordRejection::new(
                    INVALID_FIELD,
                    format!(
                        "{label} \"{}\" must be an array of non-empty strings when provided.",
                        field.key
                    ),
                    None,
                ));
            };

            let max_items = field.max_items.unwrap_or(MAX_ITEMS);
            let cap = field.cap();
            // Finding 3 — NORMALIZE FIRST, COUNT AFTER: trim / per-item cap / first-wins
            // de-duplication, then the count against the NORMALIZED list.
            let mut items: Vec<String> = Vec::new();

            for (item_index, item) in raw.iter().enumerate() {
                // A blank entry stays a REFUSAL, never a silent drop: a stored array that
                // differs from what the model sent is the failure this branch exists to avoid.
                let Some(text) = item.as_str() else {
                    return Err(RecordRejection::new(
                        INVALID_FIELD,
                        format!(
                            "{label} \"{}\" {at}must be an array of non-empty strings when provided.",
                            field.key
                        ),
                        None,
                    ));
                };

                let text = text.trim();

                if text.is_empty() {
                    return Err(RecordRejection::new(
                        INVALID_FIELD,
                        format!(
                            "{label} \"{}\" {at}must be an array of non-empty strings when provided.",
                            field.key
                        ),
                        None,
                    ));
                }

                if let Some(cap) = cap
                    && utf16_len(text) > cap
                {
                    return Err(RecordRejection::new(
                        FIELD_TOO_LONG,
                        format!(
                            "{label} \"{}\" entry {} is {} characters, counted as UTF-16 code units; the limit is {cap}.",
                            field.key,
                            item_index + 1,
                            utf16_len(text)
                        ),
                        None,
                    ));
                }

                if !items.iter().any(|known| known == text) {
                    items.push(text.to_owned());
                }
            }

            if items.len() as u64 > max_items {
                // The count is the NORMALIZED one, and when it differs from what the caller
                // sent, the message says which is which.
                let collapsed = if items.len() == raw.len() {
                    String::new()
                } else {
                    format!(" after trimming and de-duplication ({} sent)", raw.len())
                };

                return Err(RecordRejection::new(
                    FIELD_TOO_MANY_ITEMS,
                    format!(
                        "{label} \"{}\" has {} entries{collapsed}; the limit is {max_items}.",
                        field.key,
                        items.len()
                    ),
                    None,
                ));
            }

            // Finding 3 / R-0013 — the drop receipt: an addition, or a patch that stores at
            // least one changed field, that dropped input entries says how many.
            if items.len() < raw.len()
                && let Some(drops) = drops
            {
                let entry = drops.entry(field.key.clone()).or_insert(0);
                *entry += (raw.len() - items.len()) as u64;
            }

            Ok(Value::Array(
                items
                    .into_iter()
                    .map(|item| json!(item))
                    .collect::<Vec<_>>(),
            ))
        }
        FieldType::Text => {
            let Some(text) = value.as_str() else {
                return Err(RecordRejection::new(
                    INVALID_FIELD,
                    format!("{label} \"{}\" must be a string when provided.", field.key),
                    None,
                ));
            };

            let text = text.trim();

            if text.is_empty() {
                // A required text may not be blank; an optional one may, because '' is how a
                // caller clears `notes` or a chapter body.
                if field.required() {
                    return Err(RecordRejection::new(
                        INVALID_FIELD,
                        format!("{label} \"{}\" requires a non-empty string.", field.key),
                        None,
                    ));
                }

                return Ok(json!(""));
            }

            if let Some(cap) = field.cap()
                && utf16_len(text) > cap
            {
                return Err(RecordRejection::new(
                    FIELD_TOO_LONG,
                    format!(
                        "{label} \"{}\" is {} characters, counted as UTF-16 code units; the limit is {cap}. Shorten it and retry.",
                        field.key,
                        utf16_len(text)
                    ),
                    None,
                ));
            }

            Ok(json!(text))
        }
    }
}

// ---------------------------------------------------------------------------
// Collection definitions (readFieldDefinition records.ts:1512-1722,
// readCollectionDefinition records.ts:1727-1860, readDefineInput records.ts:4550-4653)
// ---------------------------------------------------------------------------

/// Which field types ACTUALLY CONSUME each declared option (records.ts:416-423): the map is
/// built from the CONSUMERS, and a key the type cannot use is REFUSED, not stored inert.
fn option_types(option: &str) -> (&'static [&'static str], &'static str) {
    match option {
        "maxLength" => (&["text", "strings"], "a text or strings field"),
        "maxItems" => (&["strings"], "a strings field"),
        "max" => (&["integer"], "an integer field"),
        _ => (&["enum"], "an enum field"),
    }
}

/// STRICT: an inapplicable option throws. RESTORE (`sanitize`): it is STRIPPED — a live
/// session can hold a snapshot written before the refusal existed, and bricking that
/// session's restore over an option the engine never enforced is worse (records.ts:425-455).
fn refuse_or_strip_inapplicable_option(
    label: &str,
    option: &str,
    field_type: FieldType,
    sanitize: bool,
) -> Result<bool, RecordRejection> {
    let (types, phrase) = option_types(option);
    let type_name = match serde_json::to_value(field_type) {
        Ok(value) => value.as_str().unwrap_or_default().to_owned(),
        Err(_) => String::new(),
    };

    if types.contains(&type_name.as_str()) {
        return Ok(true);
    }

    if sanitize {
        return Ok(false);
    }

    Err(RecordRejection::new(
        DEFINITION_INVALID,
        format!("{label}.{option} is only valid on {phrase}."),
        None,
    ))
}

/// Validates and normalizes ONE field spec, reachable from three sides (a code declaration,
/// a `define` call, a snapshot restore) so the checks live here once.
fn read_field_definition(
    label: &str,
    value: &Value,
    seen: &mut HashSet<String>,
    sanitize: bool,
) -> Result<FieldSpec, RecordRejection> {
    let Some(raw) = value.as_object() else {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label} must be a JSON object."),
            None,
        ));
    };

    if raw.keys().next().is_none()
        || raw.get("key").is_none_or(Value::is_null)
        || raw.get("type").is_none_or(Value::is_null)
    {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label} must declare at least \"key\" and \"type\"."),
            None,
        ));
    }

    // Only the documented keys are accepted: a typo would otherwise silently drop a cap the
    // author believes is in force.
    for key in raw.keys() {
        if !FIELD_SPEC_KEYS.contains(&key.as_str()) {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!(
                    "{label} has unknown field \"{key}\"; allowed: {}.",
                    FIELD_SPEC_KEYS.join(", ")
                ),
                None,
            ));
        }
    }

    let key = raw
        .get("key")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.key must be a string."),
                None,
            )
        })?;

    if key.is_empty() || utf16_len(&key) > MAX_COLLECTION_NAME {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!(
                "{label}.key must be at least 1 character and at most {MAX_COLLECTION_NAME} characters."
            ),
            None,
        ));
    }

    if seen.contains(&key) {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label}.key \"{key}\" is declared more than once."),
            None,
        ));
    }

    if RESERVED_ENTRY_KEYS.contains(&key.as_str()) {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!(
                "{label}.key \"{key}\" is reserved by the entry shape: {}.",
                RESERVED_ENTRY_KEYS.join(", ")
            ),
            None,
        ));
    }

    seen.insert(key.clone());

    let field_type: FieldType = raw
        .get("type")
        .and_then(Value::as_str)
        .and_then(|text| serde_json::from_value::<FieldType>(json!(text)).ok())
        .ok_or_else(|| {
            RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.type must be one of: text, boolean, integer, enum, strings."),
                None,
            )
        })?;

    let mut spec = field(&key, field_type);

    if raw.get("required") == Some(&json!(true)) {
        spec.required = Some(true);
    }

    // Finding 2 — each cap is refused BEFORE it is parsed, naming the type that would have
    // consumed it; the range checks still run after, so an applicable-but-out-of-range
    // number keeps its existing refusal.
    if raw.get("maxLength").is_some()
        && refuse_or_strip_inapplicable_option(label, "maxLength", field_type, sanitize)?
    {
        spec.max_length = Some(read_spec_integer(
            raw.get("maxLength"),
            &format!("{label}.maxLength"),
            1,
            MAX_TEXT as i64,
        )? as u64);
    }

    if raw.get("maxItems").is_some()
        && refuse_or_strip_inapplicable_option(label, "maxItems", field_type, sanitize)?
    {
        spec.max_items = Some(read_spec_integer(
            raw.get("maxItems"),
            &format!("{label}.maxItems"),
            1,
            MAX_ITEMS as i64,
        )? as u64);
    }

    if raw.get("max").is_some()
        && refuse_or_strip_inapplicable_option(label, "max", field_type, sanitize)?
    {
        spec.max = Some(read_spec_integer(
            raw.get("max"),
            &format!("{label}.max"),
            1,
            i64::MAX,
        )?);
    }

    if raw.get("getOnly") == Some(&json!(true)) {
        // Only text bodies are worth hiding from a page; a boolean facet or a sort key that
        // only `get` reports would make the counts unexplainable.
        if !matches!(field_type, FieldType::Text | FieldType::Strings) {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.getOnly is only valid on a text or strings field."),
                None,
            ));
        }

        spec.get_only = Some(true);
    }

    if raw.get("sortable") == Some(&json!(true)) {
        if field_type != FieldType::Integer {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.sortable is only valid on an integer field."),
                None,
            ));
        }

        spec.sortable = Some(true);
    }

    // Finding 2 — `values` beside a NON-enum type is a refusal, not a silent drop.
    if raw.get("values").is_some()
        && refuse_or_strip_inapplicable_option(label, "values", field_type, sanitize)?
    {
        let values = raw.get("values").and_then(Value::as_array).ok_or_else(|| {
            RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.values must be an array."),
                None,
            )
        })?;

        if values.is_empty() {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.values must list at least one allowed value."),
                None,
            ));
        }

        let mut parsed = Vec::with_capacity(values.len());

        for (index, value) in values.iter().enumerate() {
            let text = value.as_str().ok_or_else(|| {
                RecordRejection::new(
                    DEFINITION_INVALID,
                    format!("{label}.values[{index}] must be a string."),
                    None,
                )
            })?;

            if text.is_empty() || utf16_len(text) > MAX_COLLECTION_NAME {
                return Err(RecordRejection::new(
                    DEFINITION_INVALID,
                    format!(
                        "{label}.values[{index}] must be at least 1 character and at most {MAX_COLLECTION_NAME} characters."
                    ),
                    None,
                ));
            }

            parsed.push(text.to_owned());
        }

        let unique: HashSet<&String> = parsed.iter().collect();

        if unique.len() != parsed.len() {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.values lists the same value twice."),
                None,
            ));
        }

        spec.values = Some(parsed);
    }

    if let Some(default) = raw.get("default") {
        // The default must be a value the field itself would accept, so a definition cannot
        // smuggle a state the caps forbid. An empty string is a legal default for an
        // optional text (that is how `notes` starts empty).
        spec.default = Some(normalize_field_value(label, &spec, default, None, None)?);
    }

    if let Some(count) = raw.get("count") {
        if count.is_boolean() {
            if count != &json!(true) {
                return Err(RecordRejection::new(
                    DEFINITION_INVALID,
                    format!("{label}.count must be `true` or an object."),
                    None,
                ));
            }

            if field_type != FieldType::Enum {
                return Err(RecordRejection::new(
                    DEFINITION_INVALID,
                    format!("{label}.count: true is only valid on an enum field."),
                    None,
                ));
            }

            spec.count = Some(CountFacet::True);
        } else {
            let Some(facet) = count.as_object() else {
                return Err(RecordRejection::new(
                    DEFINITION_INVALID,
                    format!("{label}.count must be `true` or an object."),
                    None,
                ));
            };

            if field_type != FieldType::Boolean {
                return Err(RecordRejection::new(
                    DEFINITION_INVALID,
                    format!(
                        "{label}.count {{ key, complement }} is only valid on a boolean field."
                    ),
                    None,
                ));
            }

            let facet_key = facet
                .get("key")
                .and_then(Value::as_str)
                .filter(|key| !key.is_empty() && utf16_len(key) <= MAX_COLLECTION_NAME)
                .ok_or_else(|| {
                    RecordRejection::new(
                        DEFINITION_INVALID,
                        format!("{label}.count.key must be a non-empty string."),
                        None,
                    )
                })?;

            let complement = match facet.get("complement") {
                None | Some(Value::Null) => None,
                Some(text) => Some(text.as_str().ok_or_else(|| {
                    RecordRejection::new(
                        DEFINITION_INVALID,
                        format!("{label}.count.complement must be a string."),
                        None,
                    )
                })?),
            };

            spec.count = Some(CountFacet::Facet {
                key: facet_key.to_owned(),
                complement: complement.map(str::to_owned),
            });
        }
    }

    Ok(spec)
}

/// `readSnapshotInteger` for a spec bound (records.ts:103-127): safe integer within min..=max.
fn read_spec_integer(
    value: Option<&Value>,
    label: &str,
    min: i64,
    max: i64,
) -> Result<i64, RecordRejection> {
    let Some(number) = value.and_then(Value::as_i64) else {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label} must be a safe integer."),
            None,
        ));
    };

    if number < min || number > max {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label} must be between {min} and {max}."),
            None,
        ));
    }

    Ok(number)
}

/// The `define` argument, read before the definition (records.ts:4550-4653): the name and
/// fields are required; the bounds are optional and refuse-don't-clamp.
struct DefineInput {
    raw: Value,
}

fn read_define_input(value: &Value) -> Result<DefineInput, RecordRejection> {
    let label = "records \"define\"";
    let Some(raw) = value.as_object() else {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label} must be a JSON object."),
            None,
        ));
    };

    for key in raw.keys() {
        if !["name", "fields", "maxRecords", "responseBudgetBytes"].contains(&key.as_str()) {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label} has an unknown field \"{key}\"."),
                None,
            ));
        }
    }

    let name = raw
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty() && utf16_len(name) <= MAX_COLLECTION_NAME)
        .ok_or_else(|| {
            RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.name must be at least 1 character and at most {MAX_COLLECTION_NAME} characters."),
                None,
            )
        })?;

    // Decision K: a `define`d name is taken VERBATIM. A decimal-only name would collide
    // with the id space in prose, so it is refused.
    if !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!(
                "{label}.name \"{name}\" cannot be a bare number; name the collection after what it holds."
            ),
            Some(json!({ "name": name })),
        ));
    }

    if raw.get("fields").and_then(Value::as_array).is_none() {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label}.fields must be an array."),
            None,
        ));
    }

    if let Some(cap) = raw.get("maxRecords") {
        let cap = cap.as_i64().ok_or_else(|| {
            RecordRejection::new(
                RECORD_CAP,
                format!("{label}.maxRecords must be a safe integer."),
                None,
            )
        })?;

        if cap > MAX_RECORDS as i64 {
            return Err(RecordRejection::new(
                RECORD_CAP,
                format!(
                    "{label}.maxRecords is {cap}; a collection holds at most {MAX_RECORDS} records."
                ),
                None,
            ));
        }
    }

    if let Some(budget) = raw.get("responseBudgetBytes") {
        let budget = budget.as_i64().ok_or_else(|| {
            RecordRejection::new(
                RECORD_CAP,
                format!("{label}.responseBudgetBytes must be a safe integer."),
                None,
            )
        })?;

        if budget < MIN_RESPONSE_BUDGET_BYTES as i64 || budget > MAX_RESPONSE_BUDGET_BYTES as i64 {
            return Err(RecordRejection::new(
                RECORD_CAP,
                format!(
                    "{label}.responseBudgetBytes is {budget}; a page budget must be between {MIN_RESPONSE_BUDGET_BYTES} and {MAX_RESPONSE_BUDGET_BYTES} bytes."
                ),
                None,
            ));
        }
    }

    Ok(DefineInput { raw: value.clone() })
}

/// Validates a whole collection definition. `existing` is consulted by `define` (a duplicate
/// name is an error, never a merge); `sanitize` is the RESTORE mode.
fn read_collection_definition(
    label: &str,
    value: &Value,
    existing: Option<&HashSet<String>>,
    sanitize: bool,
) -> Result<CollectionDefinition, RecordRejection> {
    let Some(raw) = value.as_object() else {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label} must be a JSON object."),
            None,
        ));
    };

    for key in raw.keys() {
        if ![
            "name",
            "fields",
            "maxRecords",
            "responseBudgetBytes",
            "wrapper",
        ]
        .contains(&key.as_str())
        {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label} has an unknown field \"{key}\"."),
                None,
            ));
        }
    }

    for required in ["name", "fields"] {
        if raw.get(required).is_none_or(Value::is_null) {
            return Err(RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label} is missing the field \"{required}\"."),
                None,
            ));
        }
    }

    let name = raw
        .get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty() && utf16_len(name) <= MAX_COLLECTION_NAME)
        .ok_or_else(|| {
            RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.name must be at least 1 character and at most {MAX_COLLECTION_NAME} characters."),
                None,
            )
        })?;

    let Some(entries) = raw.get("fields").and_then(Value::as_array) else {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label}.fields must be an array."),
            None,
        ));
    };

    if entries.is_empty() {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!("{label}.fields must declare at least one field."),
            None,
        ));
    }

    if entries.len() > MAX_FIELDS {
        return Err(RecordRejection::new(
            DEFINITION_INVALID,
            format!(
                "{label}.fields declares {} fields; the most is {MAX_FIELDS}.",
                entries.len()
            ),
            None,
        ));
    }

    let mut seen = HashSet::new();
    let mut fields = Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter().enumerate() {
        fields.push(read_field_definition(
            &format!("{label}.fields[{index}]"),
            entry,
            &mut seen,
            sanitize,
        )?);
    }

    // Finding 4 — a collection has ONE ascending sort key; a second is refused naming the
    // field that already holds it (a restore STRIPS the later flag instead).
    let sortables: Vec<usize> = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| field.sortable())
        .map(|(index, _)| index)
        .collect();

    if sortables.len() > 1 {
        let holder = fields[sortables[0]].key.clone();
        let holder_index = sortables[0];

        for index in &sortables[1..] {
            if sanitize {
                // A pre-fix snapshot's second `sortable` never ordered anything (both
                // sort paths take the first), so removing it cannot change a single read.
                fields[*index].sortable = None;
            } else {
                return Err(RecordRejection::new(
                    DEFINITION_INVALID,
                    format!(
                        "{label}.fields[{index}].sortable is only valid on the collection's one sort key; \"{holder}\" (fields[{holder_index}]) is already the sortable field."
                    ),
                    None,
                ));
            }
        }
    }

    if let Some(existing) = existing
        && existing.contains(name)
    {
        return Err(RecordRejection::new(
            COLLECTION_EXISTS,
            format!(
                "A collection named \"{name}\" is already defined; a re-define is refused rather than merged, because it would silently change a live contract."
            ),
            None,
        ));
    }

    let max_records = match raw.get("maxRecords") {
        None => MAX_RECORDS,
        Some(value) => value
            .as_u64()
            .filter(|value| (MIN_RECORDS..=MAX_RECORDS).contains(value))
            .ok_or_else(|| {
                RecordRejection::new(
                    DEFINITION_INVALID,
                    format!("{label}.maxRecords must be between {MIN_RECORDS} and {MAX_RECORDS}."),
                    None,
                )
            })?,
    };

    // F7-4 — a DOCUMENT restores VERBATIM: the ceiling is back at 65,536, so every number a
    // previous engine wrote is IN range and nothing is lowered.
    let response_budget_bytes = match raw.get("responseBudgetBytes") {
        None => RESPONSE_BUDGET_BYTES,
        Some(value) => value
            .as_u64()
            .filter(|value| {
                (MIN_RESPONSE_BUDGET_BYTES..=MAX_RESPONSE_BUDGET_BYTES).contains(value)
            })
            .ok_or_else(|| {
                RecordRejection::new(
                    DEFINITION_INVALID,
                    format!(
                        "{label}.responseBudgetBytes must be between {MIN_RESPONSE_BUDGET_BYTES} and {MAX_RESPONSE_BUDGET_BYTES}."
                    ),
                    None,
                )
            })?,
    };

    let mut definition = CollectionDefinition {
        name: name.to_owned(),
        fields,
        max_records,
        response_budget_bytes,
        wrapper: None,
    };

    // The wrapper half is DECLARATIVE but harness-supplied: a `define`d collection has no
    // wrapper.
    if let Some(wrapper) = raw.get("wrapper") {
        let wrapper = wrapper.as_object().ok_or_else(|| {
            RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.wrapper must be a JSON object."),
                None,
            )
        })?;

        definition.wrapper = Some(WrapperSpec {
            tool: wrapper_string(wrapper, "tool", label)?,
            plural: wrapper_string(wrapper, "plural", label)?,
            singular: wrapper_string(wrapper, "singular", label)?,
            style: if wrapper.get("style") == Some(&json!("batch")) {
                WrapperStyle::Batch
            } else {
                WrapperStyle::Action
            },
        });
    }

    Ok(definition)
}

fn wrapper_string(
    wrapper: &Map<String, Value>,
    key: &str,
    label: &str,
) -> Result<String, RecordRejection> {
    wrapper
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            RecordRejection::new(
                DEFINITION_INVALID,
                format!("{label}.wrapper.{key} must be a non-empty string."),
                None,
            )
        })
}

// ---------------------------------------------------------------------------
// The plan: readEntryInput + readPlan (records.ts:2379-2874)
// ---------------------------------------------------------------------------

/// One validated entry of the batch: an id-known PATCH or an id-less ADDITION, values
/// normalized and bounded, with the per-entry normalization drops riding along (finding 3).
struct ResolvedEntry {
    id: Option<String>,
    patch: Map<String, Value>,
    drops: BTreeMap<String, u64>,
}

/// The validated, ordered plan one invocation produces. Nothing has touched the store yet:
/// applying this plan is the only mutating step. Apply order is patches → removals →
/// additions (Decision P's corrected order).
struct Plan {
    /// Entries naming an existing id, in caller order.
    patches: Vec<ResolvedEntry>,
    /// New records to append, in caller order.
    additions: Vec<ResolvedEntry>,
    /// Ids to delete, in caller order.
    removals: Vec<String>,
    /// Ids to read back (`get`); conflicts with the three above.
    reads: Vec<String>,
    /// True when at least one record is created or changed.
    mutates: bool,
}

/// Validates ONE entry object against the collection's field spec (readEntryInput,
/// records.ts:2379-2471). An entry with no `id` is an addition; with an `id` it is a partial
/// patch. Unknown keys are refused HERE rather than ignored.
fn read_entry_input(
    definition: &CollectionDefinition,
    label: &str,
    batch_key: &str,
    value: &Value,
    index: usize,
) -> Result<ResolvedEntry, RecordRejection> {
    let field = format!("\"{batch_key}[{index}]\"");

    let Some(raw) = value.as_object() else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!(
                "{label} {field} must be an object with an optional \"id\" plus the collection's fields."
            ),
            None,
        ));
    };

    // An explicit `id: null` is a type error, not "no id": only an ABSENT id means "create".
    let raw_id = raw.get("id");

    if let Some(raw_id) = raw_id
        && raw_id.as_str().is_none()
    {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} \"{batch_key}[{index}].id\" must be a string when provided."),
            None,
        ));
    }

    let id = match raw_id {
        None => None,
        Some(raw_id) => Some(read_id(
            label,
            raw_id,
            &format!("\"{batch_key}[{index}].id\""),
        )?),
    };

    let mut patch = Map::new();
    let mut drops = BTreeMap::new();

    for (key, value) in raw {
        if key == "id" {
            continue;
        }

        let Some(spec) = definition.field(key) else {
            let declared = if definition.fields.is_empty() {
                "no fields".to_owned()
            } else {
                definition
                    .fields
                    .iter()
                    .map(|known| format!("\"{}\"", known.key))
                    .collect::<Vec<_>>()
                    .join(", ")
            };

            return Err(RecordRejection::new(
                UNKNOWN_FIELD,
                format!(
                    "{label} {field} has no field \"{key}\"; {} declares {declared}.",
                    definition.name
                ),
                None,
            ));
        };

        patch.insert(
            key.clone(),
            normalize_field_value(label, spec, value, None, Some(&mut drops))?,
        );
    }

    if let Some(id) = id.as_ref() {
        if patch.is_empty() {
            // An id with no field is ambiguous: a read belongs in `ids`.
            return Err(RecordRejection::new(
                INVALID_FIELD,
                format!(
                    "{label} {field} names id \"{id}\" but sets no field; read it with \"ids\" instead."
                ),
                None,
            ));
        }
    } else {
        // A new record must say everything the collection requires: a field with a default
        // is covered by the default (R3/D3), and every other required field must be present.
        for spec in &definition.fields {
            if spec.required() && spec.default.is_none() && !patch.contains_key(&spec.key) {
                return Err(RecordRejection::new(
                    INVALID_FIELD,
                    format!(
                        "{label} {field} needs \"{}\" to add a {}, or an existing \"id\" to change one.",
                        spec.key,
                        definition.label()
                    ),
                    None,
                ));
            }
        }
    }

    Ok(ResolvedEntry { id, patch, drops })
}

/// `touchId` (records.ts:2345-2372): one id may be touched by exactly ONE operation per
/// call, otherwise the last writer would silently win.
fn touch_id(
    label: &str,
    batch_key: &str,
    touched: &mut Vec<(String, String)>,
    id: &str,
    list: &str,
) -> Result<(), RecordRejection> {
    match touched.iter().find(|(known, _)| known == id) {
        None => {
            touched.push((id.to_owned(), list.to_owned()));
            Ok(())
        }
        Some((_, prior)) if prior == list && list == batch_key => Err(RecordRejection::new(
            BATCH_CONFLICT,
            format!(
                "{label} \"{batch_key}\" changes id \"{id}\" more than once; send one entry per id."
            ),
            None,
        )),
        Some((_, prior)) if prior == list => Err(RecordRejection::new(
            BATCH_CONFLICT,
            format!("{label} \"{list}\" lists id \"{id}\" more than once."),
            None,
        )),
        Some((_, prior)) => Err(RecordRejection::new(
            BATCH_CONFLICT,
            format!(
                "{label} id \"{id}\" appears in both \"{prior}\" and \"{list}\"; one operation per id per call."
            ),
            None,
        )),
    }
}

/// Which fields the log says changed on `id` after revision `expected`
/// (`changedFieldsSince`, records.ts:1869-1888) — deliberately LENIENT, and in canonical
/// declaration order, never insertion order.
fn changed_fields_since(
    definition: &CollectionDefinition,
    changes: &[RecordChange],
    id: &str,
    expected: u64,
) -> Option<Vec<String>> {
    let mut seen = HashSet::new();

    for change in changes {
        if change.id != id || change.op != RecordOp::Update {
            continue;
        }
        if change.item_rev.is_none_or(|item_rev| item_rev <= expected) {
            continue;
        }

        for field in change.fields.iter().flatten() {
            seen.insert(field.clone());
        }
    }

    if seen.is_empty() {
        return None;
    }

    Some(
        definition
            .fields
            .iter()
            .map(|field| field.key.clone())
            .filter(|key| seen.contains(key))
            .collect(),
    )
}

/// The stale-write payload (R9/R5, records.ts:1913-1948): the PROJECTION (getOnly out),
/// the flag, and the note naming the keys actually removed. The budget only FLAGS.
fn stale_payload_of(
    definition: &CollectionDefinition,
    entry: &StoredEntry,
) -> (String, bool, Option<String>) {
    let projected = entry.to_wire(definition, false);
    let json = serde_json::to_string(&projected).expect("an entry always serializes");

    // Only fields the stored entry REALLY carries: naming an unset body as "omitted" would
    // claim the projection hid something the record never had.
    let names: Vec<String> = definition
        .fields
        .iter()
        .filter(|field| field.get_only() && entry.fields.contains_key(&field.key))
        .map(|field| format!("\"{}\"", field.key))
        .collect();

    let over_budget = json.len() as u64 > STALE_PAYLOAD_BUDGET_BYTES;
    let note = (!names.is_empty()).then(|| names.join(", "));

    (json, over_budget || note.is_some(), note)
}

/// The refusal tail every conflict rejection ends with (R-0009's shared renderer).
fn stale_payload_tail(json: &str, projected: bool, note: &Option<String>) -> String {
    let clause = if !projected {
        String::new()
    } else {
        match note {
            Some(note) => format!(" (projection: {note} omitted)"),
            None => " (projection: large fields omitted)".to_owned(),
        }
    };

    format!("current: {json}{clause}")
}

/// The patch the call sends for a record (ABSENT when it removes), and whether the call
/// already passed `mergeDisjoint` (R4's advice inputs).
struct StaleAdvice<'a> {
    patch: Option<&'a Map<String, Value>>,
    merge_disjoint: bool,
}

/// The ONE message every rejected CAS write shows (records.ts:1969-2059).
fn stale_record_error(
    label: &str,
    definition: &CollectionDefinition,
    entry: &StoredEntry,
    expected: u64,
    changes: &[RecordChange],
    advice: StaleAdvice<'_>,
) -> RecordRejection {
    let fields = changed_fields_since(definition, changes, &entry.id, expected);
    let hint = fields.as_ref().map_or(String::new(), |fields| {
        format!("; changed fields: {}", fields.join(", "))
    });
    let (json, projected, note) = stale_payload_of(definition, entry);

    // The clashing fields, in canonical declaration order — the same intersection the
    // provable-merge refusal composes.
    let clash: Vec<String> = match (&advice.patch, &fields) {
        (Some(patch), Some(fields)) => definition
            .fields
            .iter()
            .map(|field| field.key.clone())
            .filter(|key| patch.contains_key(key) && fields.contains(key))
            .collect(),
        _ => Vec::new(),
    };

    let token = format!(
        "retry with \"expects\" [{{ id: \"{}\", rev: {} }}]",
        entry.id, entry.rev
    );

    // Finding 9 — `changed since revision <expected>` is only true when the record has moved
    // PAST the token; a token AHEAD has never been reached, so nothing changed since it.
    let ahead = expected > entry.rev;
    let quoted_clash: Vec<String> = clash.iter().map(|field| format!("\"{field}\"")).collect();
    let advice_text = if ahead || advice.patch.is_none() {
        format!("{token}.")
    } else if advice.merge_disjoint {
        if clash.is_empty() {
            format!(
                "{token}; \"mergeDisjoint\" is already set, and the change window no longer covers every revision since {expected}, so it cannot prove this patch disjoint."
            )
        } else {
            format!(
                "{token}; \"mergeDisjoint\" is already set and cannot merge {} because this patch sets it too.",
                quoted_clash.join(" and ")
            )
        }
    } else {
        format!("{token} or pass \"mergeDisjoint\": true.")
    };

    let at_clause = entry.updated_at.as_ref().map_or(String::new(), |at| {
        format!(
            " (last edited by \"{}\" at {at})",
            entry.updated_by.as_deref().unwrap_or("unknown")
        )
    });

    let head = if ahead {
        format!(
            "{label} \"{}\" is at revision {} — revision {expected} has not been reached, so nothing has changed since you read it{at_clause}; ",
            entry.id, entry.rev
        )
    } else {
        let at = entry
            .updated_at
            .as_ref()
            .map_or(String::new(), |at| format!(" at {at}"));

        format!(
            "{label} \"{}\" changed since revision {expected} (now {}, last edited by \"{}\"{at}){hint}; ",
            entry.id,
            entry.rev,
            entry.updated_by.as_deref().unwrap_or("unknown"),
        )
    };

    let tail = stale_payload_tail(&json, projected, &note);
    let entry_wire = entry.to_wire(definition, false);

    let mut details = json!({
        "id": entry.id,
        "expectedRev": expected,
        "currentRev": entry.rev,
        "updatedBy": entry.updated_by.as_deref().unwrap_or("unknown"),
        "projected": projected,
        "entry": entry_wire,
    });

    if let Some(fields) = &fields {
        details["changedFields"] = json!(fields);
    }
    if let Some(at) = &entry.updated_at {
        details["updatedAt"] = json!(at);
    }
    if advice.merge_disjoint && !clash.is_empty() {
        details["clash"] = json!(clash);
    }

    RecordRejection::new(
        STALE_RECORD,
        format!("{head}{advice_text} {tail}"),
        Some(details),
    )
}

/// R-0009 — the one message every guarded-write rejection shows (records.ts:2076-2092).
fn guarded_write_error(definition: &CollectionDefinition, entry: &StoredEntry) -> RecordRejection {
    let (json, projected, note) = stale_payload_of(definition, entry);
    let tail = stale_payload_tail(&json, projected, &note);

    let mut details = json!({
        "id": entry.id,
        "projected": projected,
        // R5 (D5) — the projection, never the full entry.
        "entry": entry.to_wire(definition, false),
    });

    if let Some(note) = &note {
        details["note"] = json!(note);
    }

    RecordRejection::new(
        GUARDED_WRITE,
        format!(
            "guarded write: pass \"expects\" [{{ id, rev }}] for {} \"{}\" (read it first). {tail}",
            definition.label(),
            entry.id
        ),
        Some(details),
    )
}

/// Proves a stale content patch is still SAFE to apply (`mergeConcurrentFields`,
/// records.ts:2106-2133): the union of the fields every concurrent change touched, or
/// `None` when coverage is unknown (a hole, a removal, or a tail outside the window).
fn merge_concurrent_fields(
    changes: &[RecordChange],
    id: &str,
    expected: u64,
    current: u64,
) -> Option<HashSet<String>> {
    let mut union = HashSet::new();
    let mut covered = 0_u64;

    for change in changes {
        if change.id != id {
            continue;
        }
        if change.op == RecordOp::Remove {
            return None;
        }
        if change.op != RecordOp::Update {
            continue;
        }
        if change.item_rev.is_none_or(|item_rev| item_rev <= expected) {
            continue;
        }

        // The window is append-only and ascending, so covered revisions walk
        // expected+1, expected+2, ... with no hole.
        if change.item_rev != Some(expected + covered + 1) {
            return None;
        }

        covered += 1;

        for field in change.fields.iter().flatten() {
            union.insert(field.clone());
        }
    }

    if covered != current - expected {
        return None;
    }

    Some(union)
}

/// The newest `remove` event the window still holds for an id (`removalRevOf`,
/// records.ts:2331-2339): "was removed" is only allowed when this returns a revision.
fn removal_rev_of(changes: &[RecordChange], id: &str) -> Option<u64> {
    changes
        .iter()
        .rev()
        .find(|change| change.id == id && change.op == RecordOp::Remove)
        .map(|change| change.rev)
}

// ---------------------------------------------------------------------------
// readPlan — the whole call validated into a plan before anything is mutated
// (records.ts:2494-2874). PASS ORDER IS PART OF THE CONTRACT:
//   1. shape (no store read) → 2. registration → 3. removed-since → 4. existence →
//   5. guards (coverage, guarded-write, CAS) → capacity.
// Steps 1-5 only READ, so a rejection anywhere leaves the store exactly as it was.
// ---------------------------------------------------------------------------

impl RecordsStore {
    fn read_plan(
        &self,
        definition: &CollectionDefinition,
        raw: &Value,
        state: &CollectionState,
        batch_key: &str,
        identity: &CallerIdentity,
    ) -> Result<Plan, RecordRejection> {
        let label = definition.call_label();
        let raw_entries = raw.get("entries");

        if let Some(entries) = raw_entries
            && entries.as_array().is_none()
        {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"{batch_key}\" must be an array of record objects when provided."
                ),
                None,
            ));
        }

        if let Some(remove) = raw.get("remove")
            && remove.as_array().is_none()
        {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!("{label} \"remove\" must be an array of record id strings when provided."),
                None,
            ));
        }

        if let Some(ids) = raw.get("ids")
            && ids.as_array().is_none()
        {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!("{label} \"ids\" must be an array of record id strings when provided."),
                None,
            ));
        }

        // STEP 1 — shape, with NO store read, so a malformed call reports its malformed
        // field instead of an id.
        let merge_disjoint = read_flag(label, "mergeDisjoint", raw.get("mergeDisjoint"))?;
        let expects = read_expects(label, raw.get("expects"))?;

        let entries: Vec<ResolvedEntry> = raw_entries
            .and_then(Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .enumerate()
                    .map(|(index, entry)| {
                        read_entry_input(definition, label, batch_key, entry, index)
                    })
                    .collect()
            })
            .transpose()?
            .unwrap_or_default();

        if entries.len() > MAX_BATCH {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"{batch_key}\" has {} entries; the most one call may send is {MAX_BATCH}.",
                    entries.len()
                ),
                None,
            ));
        }

        // STEP 2 — registration: each id is claimed for exactly one list.
        let mut touched: Vec<(String, String)> = Vec::new();
        let mut patches = Vec::new();
        let mut additions = Vec::new();

        for entry in entries {
            match &entry.id {
                None => additions.push(entry),
                Some(_) => {
                    touch_id(
                        label,
                        batch_key,
                        &mut touched,
                        entry.id.as_ref().unwrap(),
                        batch_key,
                    )?;
                    patches.push(entry);
                }
            }
        }

        let removals = read_id_list(label, raw.get("remove"), "remove", MAX_BATCH)?;

        for id in &removals {
            touch_id(label, batch_key, &mut touched, id, "remove")?;
        }

        // `ids` is the read half: a repeated id is counted ONCE (R-0011), and a read may not
        // overlap a write of the same id in the same breath.
        let requested = read_id_list(label, raw.get("ids"), "ids", MAX_BATCH)?;
        let mut seen = HashSet::new();
        let mut reads = Vec::new();

        for id in requested {
            if !seen.insert(id.clone()) {
                continue;
            }

            if let Some((_, list)) = touched.iter().find(|(known, _)| *known == id) {
                return Err(RecordRejection::new(
                    BATCH_CONFLICT,
                    format!(
                        "{label} id \"{id}\" appears in both \"ids\" and \"{list}\"; read it or change it, not both."
                    ),
                    None,
                ));
            }

            reads.push(id);
        }

        // R11 — `mergeDisjoint` guards ONE thing: a content patch whose record changed under
        // it. Sent without any patch it is refused, not silently ignored.
        if merge_disjoint && patches.is_empty() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"mergeDisjoint\" applies to a patch whose record changed under it; this call sends no patch, so there is nothing for it to merge."
                ),
                None,
            ));
        }

        // STEP 3 — removed-since: every token is compared against the live store BEFORE any
        // id is looked up for the caller's own sake (R5's three facts told apart).
        for (id, rev) in &expects {
            if state.find(id).is_some() {
                continue;
            }

            if let Some(owner) = self.owner_of(id) {
                return Err(RecordRejection::new(
                    UNKNOWN_RECORD,
                    format!(
                        "{label} id \"{id}\" belongs to \"{owner}\" — re-read that collection."
                    ),
                    Some(json!({
                        "id": id,
                        "expectedRev": rev,
                        "currentRev": 0,
                        "updatedBy": "unknown",
                        "collection": owner,
                    })),
                ));
            }

            if let Some(removed_at) = removal_rev_of(&state.changes, id) {
                return Err(RecordRejection::new(
                    STALE_RECORD,
                    format!(
                        "{label} \"{id}\" was removed since revision {removed_at} — re-read the list and add or retry."
                    ),
                    Some(json!({
                        "id": id,
                        "expectedRev": rev,
                        "currentRev": 0,
                        "updatedBy": "unknown",
                        "removed": true,
                    })),
                ));
            }

            // 0011 — ONE cause, stated: NEVER EXISTED (the counter never minted it, or the
            // window still reaches revision 1) vs AGED OUT (the removal aged out of the FIFO
            // window, and the floor is named).
            let floor = Self::window_floor(state);

            if !self.ever_minted(id) || floor <= 1 {
                let log_clause = if floor <= 1 {
                    String::new()
                } else {
                    format!(" (which now starts at revision {floor})")
                };

                return Err(RecordRejection::new(
                    STALE_RECORD,
                    format!(
                        "{label} has no {} with id \"{id}\" — \"{}\" never held it, and this collection's change log{log_clause} holds no removal for it either. Re-read the list.",
                        definition.label(),
                        definition.name
                    ),
                    Some(json!({
                        "id": id,
                        "expectedRev": rev,
                        "currentRev": 0,
                        "updatedBy": "unknown",
                    })),
                ));
            }

            return Err(RecordRejection::new(
                STALE_RECORD,
                format!(
                    "{label} has no {} with id \"{id}\" — its removal is older than this collection's retained change window, which now starts at revision {floor} ({MAX_CHANGES} events), so the log can no longer show it. Re-read the list.",
                    definition.label()
                ),
                Some(json!({
                    "id": id,
                    "expectedRev": rev,
                    "currentRev": 0,
                    "updatedBy": "unknown",
                    "oldestAvailableRev": floor,
                })),
            ));
        }

        // STEP 4 — existence, reported in the order the lists named it.
        for id in patches
            .iter()
            .filter_map(|entry| entry.id.clone())
            .chain(removals.iter().cloned())
            .chain(reads.iter().cloned())
        {
            if state.find(&id).is_none() {
                return Err(RecordRejection::new(
                    UNKNOWN_RECORD,
                    format!("{label} has no {} with id \"{id}\".", definition.label()),
                    None,
                ));
            }
        }

        // STEP 5 — coverage: a token for a record nobody touches guards nothing.
        for (id, _) in &expects {
            if touched.iter().any(|(known, _)| known == id) {
                continue;
            }

            let changed: Vec<String> = touched.iter().map(|(known, _)| known.clone()).collect();
            let tail = if changed.is_empty() {
                if additions.is_empty() {
                    "; this call changes no record.".to_owned()
                } else {
                    format!(
                        "; this call changes no existing record — it adds {}.",
                        additions.len()
                    )
                }
            } else {
                let shown: Vec<String> = changed
                    .iter()
                    .take(5)
                    .map(|id| format!("\"{id}\""))
                    .collect();
                let over = if changed.len() > 5 {
                    format!(" (+{} more)", changed.len() - 5)
                } else {
                    ".".to_owned()
                };

                format!(
                    "; this call changes {} {}{over}",
                    if changed.len() == 1 { "id" } else { "ids" },
                    shown.join(", ")
                )
            };

            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"expects\" names id \"{id}\", which this call does not change{tail}"
                ),
                None,
            ));
        }

        // GUARDED WRITES: a call with an agent identity may only patch or remove a record it
        // has read; the token is the proof. An identity-less call may still write blind.
        if identity.by.is_some() {
            for entry in &patches {
                let patched_id = entry.id.as_ref().expect("a patch names its id");

                if !expects.iter().any(|(known, _)| known == patched_id) {
                    return Err(guarded_write_error(
                        definition,
                        state.find(patched_id).expect("STEP 4 proved it"),
                    ));
                }
            }

            for id in &removals {
                if !expects.iter().any(|(known, _)| known == id) {
                    return Err(guarded_write_error(
                        definition,
                        state.find(id).expect("STEP 4 proved it"),
                    ));
                }
            }
        }

        // COMPARE-AND-SWAP: the only conflict this engine has (Decision P).
        for (id, expected) in &expects {
            let entry = state.find(id).expect("STEP 4 proved every expects id");

            if entry.rev == *expected {
                continue;
            }

            let patch = patches
                .iter()
                .find(|entry| entry.id.as_deref() == Some(id.as_str()));

            if merge_disjoint
                && let (Some(patch), Some(concurrent)) = (
                    patch,
                    merge_concurrent_fields(&state.changes, id, *expected, entry.rev),
                )
            {
                let clash: Vec<String> = definition
                    .fields
                    .iter()
                    .map(|field| field.key.clone())
                    .filter(|key| patch.patch.contains_key(key) && concurrent.contains(key))
                    .collect();

                // Disjoint: the patch applies as-is, and the fields the caller left out
                // keep whatever the concurrent writer stored.
                if clash.is_empty() {
                    continue;
                }

                let quoted: Vec<String> =
                    clash.iter().map(|field| format!("\"{field}\"")).collect();

                return Err(RecordRejection::new(
                    STALE_RECORD,
                    format!(
                        "{label} \"{id}\" changed since revision {expected} (now {}, last edited by \"{}\"); \"mergeDisjoint\" cannot merge {} because this patch sets it too.",
                        entry.rev,
                        entry.updated_by.as_deref().unwrap_or("unknown"),
                        quoted.join(" and ")
                    ),
                    Some(json!({
                        "id": id,
                        "expectedRev": expected,
                        "currentRev": entry.rev,
                        "updatedBy": entry.updated_by.as_deref().unwrap_or("unknown"),
                        "clash": clash,
                        "entry": entry.to_wire(definition, false),
                    })),
                ));
            }

            return Err(stale_record_error(
                label,
                definition,
                entry,
                *expected,
                &state.changes,
                StaleAdvice {
                    patch: patch.map(|entry| &entry.patch),
                    merge_disjoint,
                },
            ));
        }

        // CAPACITY, checked after field validation and before any id is consumed: removals
        // are netted off, so a caller may restate a full section in one call.
        let resulting = state.items.len() as i64 - removals.len() as i64 + additions.len() as i64;

        if resulting > definition.max_records as i64 {
            let over = resulting - definition.max_records as i64;

            return Err(RecordRejection::new(
                STORE_FULL,
                format!(
                    "{label} would hold {}; the maximum is {}. Remove {} before adding.",
                    definition.counted_records(resulting as u64),
                    definition.max_records,
                    if over == 1 {
                        "one".to_owned()
                    } else {
                        format!("{over} more")
                    }
                ),
                None,
            ));
        }

        let mutates = !patches.is_empty() || !additions.is_empty() || !removals.is_empty();

        Ok(Plan {
            patches,
            additions,
            removals,
            reads,
            mutates,
        })
    }
}

// ---------------------------------------------------------------------------
// Projections, ordering and the budget fitters (records.ts:544-713, 2879-2928, 3559-3778)
// ---------------------------------------------------------------------------

/// `countsOf` (records.ts:544-577): always derived from the WHOLE selection, never from the
/// page. An enum facet counts one key per declared value in declaration order (a value named
/// "total" is never a facet); a boolean facet counts stored `true`, and its `complement`
/// counts `total` minus that — an ABSENT value counts in the complement.
fn counts_of(definition: &CollectionDefinition, items: &[&StoredEntry]) -> Value {
    let mut counts = Map::new();
    counts.insert("total".to_owned(), json!(items.len()));

    for field in &definition.fields {
        let Some(count) = &field.count else { continue };

        match count {
            CountFacet::True => {
                for value in field.values.iter().flatten() {
                    if value == "total" {
                        continue;
                    }

                    let matching = items
                        .iter()
                        .filter(|item| item.fields.get(&field.key) == Some(&json!(value)))
                        .count();

                    counts.insert(value.clone(), json!(matching));
                }
            }
            CountFacet::Facet { key, complement } => {
                let matching = items
                    .iter()
                    .filter(|item| item.fields.get(&field.key) == Some(&json!(true)))
                    .count();

                if key != "total" {
                    counts.insert(key.clone(), json!(matching));
                }

                if let Some(complement) = complement
                    && complement != "total"
                {
                    counts.insert(complement.clone(), json!(items.len() - matching));
                }
            }
        }
    }

    Value::Object(counts)
}

/// `orderedFor` (records.ts:2879-2898): ascending by the collection's sortable field —
/// records that have one come first, the rest stay in insertion order (a STABLE sort, which
/// is why there is no move action).
fn ordered_for<'a>(
    definition: &CollectionDefinition,
    items: &[&'a StoredEntry],
) -> Vec<&'a StoredEntry> {
    let mut ordered: Vec<&StoredEntry> = items.to_vec();
    let Some(sortable) = definition.sort_key() else {
        return ordered;
    };

    ordered.sort_by(|left, right| {
        let a = left.fields.get(&sortable.key).and_then(Value::as_i64);
        let b = right.fields.get(&sortable.key).and_then(Value::as_i64);

        match (a, b) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (Some(_), None) => std::cmp::Ordering::Less,
            (Some(a), Some(b)) => a.cmp(&b),
        }
    });

    ordered
}

/// `firstIndexAfter` (records.ts:2905-2911): the index of the first record whose numeric id
/// is strictly greater than the cursor.
fn first_index_after(ordered: &[&StoredEntry], after_id: u64) -> usize {
    let mut index = 0;

    while index < ordered.len()
        && ordered[index]
            .id
            .parse::<u64>()
            .is_ok_and(|id| id <= after_id)
    {
        index += 1;
    }

    index
}

/// `rowBytes` (records.ts:633): one row's cost inside a JSON array, the joining separator
/// included. The port measures the serialized UTF-8 length; TS measures `Buffer.byteLength`
/// of `JSON.stringify` — the same currency for every value this engine stores.
fn row_bytes(row: &Value) -> usize {
    serde_json::to_string(row)
        .expect("an entry always serializes")
        .len()
        + 1
}

/// The meter for a WRITE's echoes (`echoMeter`, records.ts:682-713): a row that no longer
/// fits is WITHHELD, not deleted — it collapses to `{ id, rev }`, and the body is ABSENT
/// rather than emptied. ONE allowance per KIND: the first of each list is always admitted.
struct EchoMeter {
    bytes: usize,
    truncated: bool,
}

impl EchoMeter {
    fn new(used: usize) -> Self {
        Self {
            bytes: used,
            truncated: false,
        }
    }

    fn admit(&mut self, copy: &Value, first: bool, budget: u64) -> Value {
        let size = row_bytes(copy);

        if first || self.bytes + size <= budget as usize {
            self.bytes += size;

            return copy.clone();
        }

        let slim = json!({ "id": copy.get("id"), "rev": copy.get("rev") });
        self.bytes += row_bytes(&slim);
        self.truncated = true;

        slim
    }

    fn fit_one(&mut self, copy: &Value, budget: u64) -> Value {
        self.admit(copy, true, budget)
    }

    fn fit_list(&mut self, copies: &[Value], budget: u64) -> Vec<Value> {
        copies
            .iter()
            .enumerate()
            .map(|(index, copy)| self.admit(copy, index == 0, budget))
            .collect()
    }
}

/// What `project` builds: one budgeted page of the CURRENT collection, plus the store
/// revision and — when `since` was asked for — the change feed. Records are copied first
/// (the live store is never handed out); the FIRST record of a non-empty page is always
/// included; `hasMore` is computed against the full ordered length; the change feed is the
/// LAST thing added to the budget.
struct ProjectRequest<'a> {
    offset: u64,
    limit: u64,
    after_id: Option<&'a str>,
    since: Option<u64>,
    where_map: Option<&'a Map<String, Value>>,
}

fn project(
    definition: &CollectionDefinition,
    state: &CollectionState,
    request: ProjectRequest<'_>,
) -> Value {
    let keyset = request.after_id.is_some();
    // R7/T7.1 — the filter is applied to the ITEM SET, before the order is chosen and before
    // the slice is cut, so every cursor describes the matching records.
    let selected: Vec<&StoredEntry> = match request.where_map {
        None => state.items.iter().collect(),
        Some(where_map) => state
            .items
            .iter()
            .filter(|item| matches_where(item, where_map))
            .collect(),
    };

    let ordered: Vec<&StoredEntry> = if keyset {
        let mut ordered = selected;
        ordered.sort_by_key(|item| item.id.parse::<u64>().unwrap_or(u64::MAX));
        ordered
    } else {
        ordered_for(definition, &selected)
    };

    let start = match request.after_id {
        Some(after_id) => first_index_after(&ordered, after_id.parse().unwrap_or(u64::MAX)),
        None => request.offset as usize,
    };

    let mut entries: Vec<Value> = Vec::new();
    let mut bytes = 0_usize;
    // M10 — whether the BYTE BUDGET, not `limit`, is what stopped this page. Absent unless
    // true, so every whole-object `page` assertion on small records stays exact.
    let mut budget_truncated = false;

    for item in ordered.iter().skip(start).take(request.limit as usize) {
        let copy = item.to_wire(definition, false);
        let size = row_bytes(&copy);

        if !entries.is_empty() && bytes + size > definition.response_budget_bytes as usize {
            budget_truncated = true;
            break;
        }

        entries.push(copy);
        bytes += size;
    }

    let consumed = start + entries.len();
    let mut page = Map::new();
    page.insert(
        "offset".to_owned(),
        json!(if keyset && entries.is_empty() {
            ordered.len()
        } else {
            start
        }),
    );
    page.insert("limit".to_owned(), json!(request.limit));
    page.insert("hasMore".to_owned(), json!(consumed < ordered.len()));

    if budget_truncated {
        page.insert("budgetTruncated".to_owned(), json!(true));
    }

    if let Some(after_id) = request.after_id {
        page.insert("afterId".to_owned(), json!(after_id));
    }

    if consumed < ordered.len() {
        if keyset {
            page.insert(
                "nextAfterId".to_owned(),
                json!(
                    entries
                        .last()
                        .and_then(|entry| entry.get("id"))
                        .cloned()
                        .unwrap_or(Value::Null)
                ),
            );
        } else {
            page.insert("nextOffset".to_owned(), json!(consumed));

            // R2/T2.1 — the seam between the two page orders: an OFFSET page on a sortable
            // collection hands back the MAXIMUM id of the page, so a caller that switches to
            // `afterId` there loses nothing.
            if definition.sort_key().is_some() && !entries.is_empty() {
                let max_id = entries
                    .iter()
                    .filter_map(|entry| entry.get("id").and_then(Value::as_str))
                    .filter_map(|id| id.parse::<u64>().ok())
                    .max()
                    .unwrap_or(0);

                page.insert("nextAfterId".to_owned(), json!(max_id));
            }
        }
    }

    let mut result = Map::new();
    result.insert("entries".to_owned(), Value::Array(entries));
    // The counts rule: an UNFILTERED read counts the WHOLE collection; a read that sent
    // `where` counts the FILTERED set — `selected` is the same array the page came from.
    result.insert("counts".to_owned(), counts_of(definition, &ordered));
    result.insert("page".to_owned(), Value::Object(page));
    result.insert("storeRev".to_owned(), json!(state.store_rev));

    // 0011 — THE WINDOW FLOOR on every result this builds, always present, never
    // count-dependent.
    result.insert(
        "oldestAvailableRev".to_owned(),
        json!(RecordsStore::window_floor(state)),
    );

    let mut result = Value::Object(result);

    let Some(since) = request.since else {
        return result;
    };

    let feed: Vec<&RecordChange> = state
        .changes
        .iter()
        .filter(|change| change.rev > since)
        .collect();
    let limited = &feed[..feed.len().min(MAX_CHANGES_IN_RESULT)];

    // The FIFO window is trimmed, so a reader that fell behind the oldest retained event
    // never sees the whole gap. Say so (`droppedEventsOf`, R2/D2).
    let dropped = RecordsStore::dropped_events(state, since);
    let truncated = dropped > 0;

    // Same first-entry-always-fits rule as the page.
    let mut used = serde_json::to_string(&result)
        .expect("a result always serializes")
        .len();
    let mut kept: Vec<Value> = Vec::new();

    for change in limited {
        let copy = serde_json::to_value(change).expect("a change always serializes");
        let size = row_bytes(&copy);

        if !kept.is_empty() && used + size > definition.response_budget_bytes as usize {
            break;
        }

        kept.push(copy);
        used += size;
    }

    // Computed BEFORE `kept` moves into the result: `changesHasMore` covers BOTH cut ways
    // (the 50-entry cap and the byte budget); `changesTruncated` is the DIFFERENT
    // retention-floor signal.
    let changes_has_more = kept.len() < feed.len();
    let object = result.as_object_mut().expect("a result is an object");
    object.insert("changes".to_owned(), Value::Array(kept));
    object.insert("changesHasMore".to_owned(), json!(changes_has_more));
    object.insert("changesTruncated".to_owned(), json!(truncated));
    object.insert("droppedEvents".to_owned(), json!(dropped));

    result
}

// ---------------------------------------------------------------------------
// executeCollection (records.ts:3789-4389) — the engine's action surface
// ---------------------------------------------------------------------------

impl RecordsStore {
    /// One record-tool call. `tool` is the door's wire name; `parameters` the model's parsed
    /// argument object; `identity` the ctx-derived caller; `at` the call's ONE ISO-8601 stamp
    /// (records.ts:4097-4098 — one timestamp per call, so every attribution and change entry
    /// of one call agrees).
    ///
    /// The answer is already through [`clamp_to_delivery_cap`] (records.ts:5089's one
    /// delivery seam), and `mutated` tells the store whether to persist.
    pub fn execute(
        &mut self,
        tool: &str,
        parameters: &Value,
        identity: &CallerIdentity,
        at: &str,
    ) -> Result<CallOutcome, RecordRejection> {
        self.mutated = false;

        let (result, mutated) = self.dispatch(tool, parameters, identity, at)?;
        let clamped = clamp_to_delivery_cap(self.definition_of_tool(tool), result);

        Ok(CallOutcome {
            result: clamped,
            mutated,
        })
    }

    /// `dispatchCall` (records.ts:4976-5043): the `records` surface takes its collection from
    /// the argument; every wrapper name resolves its definition first.
    fn dispatch(
        &mut self,
        tool: &str,
        parameters: &Value,
        identity: &CallerIdentity,
        at: &str,
    ) -> Result<(Value, bool), RecordRejection> {
        if tool == "records" {
            return self.dispatch_records(parameters, identity, at);
        }

        let Some(index) = self.state_index_of_tool(tool) else {
            return Err(RecordRejection::new(
                UNKNOWN_COLLECTION,
                format!(
                    "records has no tool \"{tool}\"; the record tools are records, tasks, chapters, profiles, locations."
                ),
                None,
            ));
        };

        let definition = self.collections[index].definition.clone();
        let input = to_collection_input(&definition, parameters)?;
        let batch_key = match definition.wrapper.as_ref().map(|wrapper| wrapper.style) {
            Some(WrapperStyle::Batch) => definition
                .wrapper
                .as_ref()
                .map(|wrapper| wrapper.plural.clone())
                .unwrap_or_else(|| "entries".to_owned()),
            _ => "entries".to_owned(),
        };
        let name = definition.name.clone();

        let (result, mutated) = self.execute_collection(&name, &input, identity, &batch_key, at)?;

        Ok((to_wrapper_result(&definition, &input, result), mutated))
    }

    /// The `records` half of `dispatchCall` (records.ts:4981-5028).
    fn dispatch_records(
        &mut self,
        parameters: &Value,
        identity: &CallerIdentity,
        at: &str,
    ) -> Result<(Value, bool), RecordRejection> {
        if !parameters.is_object() && !parameters.is_null() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                "records expects an object with a \"collection\" and the store operations.",
                None,
            ));
        }

        let raw = if parameters.is_null() {
            json!({})
        } else {
            parameters.clone()
        };

        // R-0010 — the pair is refused HERE, ahead of the `define` short-circuit.
        if raw.get("define").is_some() && raw.get("collection").is_some() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                DEFINE_WITH_COLLECTION_MESSAGE,
                None,
            ));
        }

        // `define` creates a collection, so it arrives WITHOUT a `collection` to operate on.
        if let Some(define) = raw.get("define") {
            let input = read_define_input(define)?;

            return self
                .define_collection(input)
                .map(|result| (result, self.mutated));
        }

        // R6/T6.2 — a `records` call that names NO collection lists the defined names. An
        // empty or whitespace `collection` is NOT absent, and `{ drop: false }` with no
        // collection keeps the exact `findCollection` refusal wording.
        if raw.get("collection").is_none() && raw.get("drop").is_none() {
            return Ok((self.list_collections(), false));
        }

        let collection = raw.get("collection").cloned().unwrap_or(Value::Null);
        let name = self.find_collection(&collection)?.definition.name.clone();

        self.execute_collection(&name, &raw, identity, "entries", at)
    }

    /// The whole collection call: guards, readers, plan, then either the read answer or the
    /// APPLY. Returns the envelope plus the mutated flag.
    fn execute_collection(
        &mut self,
        name: &str,
        raw: &Value,
        identity: &CallerIdentity,
        batch_key: &str,
        at: &str,
    ) -> Result<(Value, bool), RecordRejection> {
        let definition = self
            .collection(name)
            .map(|state| state.definition.clone())
            .ok_or_else(|| {
                RecordRejection::new(
                    UNKNOWN_COLLECTION,
                    format!(
                        "records has no collection \"{name}\"; defined collections: {}.",
                        self.names().join(", ")
                    ),
                    None,
                )
            })?;
        let label = definition.call_label().to_owned();

        // R-0010 — the WRAPPER path's guard: a `tasks`-style call that carries a `define` is
        // refused rather than merged into the wrapper's own collection.
        if raw.get("define").is_some() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                DEFINE_WITH_COLLECTION_MESSAGE,
                None,
            ));
        }

        // R6 (D6) — `drop` answers ON ITS OWN: every other operation and control is refused.
        if raw.get("drop") == Some(&json!(true)) {
            let crowded = [
                "entries", "remove", "ids", "since", "offset", "limit", "afterId", "where",
                "describe",
            ]
            .iter()
            .any(|key| raw.get(*key).is_some());

            if crowded {
                return Err(RecordRejection::new(
                    INVALID_INPUT,
                    "records \"drop\" removes a collection on its own; send it without \"entries\", \"remove\", \"ids\", \"since\", \"offset\", \"limit\", \"afterId\", \"where\" or \"describe\".",
                    None,
                ));
            }

            let result = self.drop_collection(name)?;

            return Ok((result, true));
        }

        // R6/T6.1 — `describe` reads the collection's SPEC, answered before the paging,
        // cursor, `since` and plan rules run at all. `describe: false` falls through.
        if raw.get("describe").is_some() {
            let described = read_flag(&label, "describe", raw.get("describe"))?;

            if described {
                let crowded = [
                    "entries", "remove", "ids", "since", "offset", "limit", "afterId", "where",
                ]
                .iter()
                .any(|key| raw.get(*key).is_some());

                if crowded {
                    return Err(RecordRejection::new(
                        INVALID_INPUT,
                        format!(
                            "{label} \"describe\" reads a collection's definition on its own; send it without \"entries\", \"remove\", \"ids\", \"since\", \"offset\", \"limit\", \"afterId\" or \"where\"."
                        ),
                        None,
                    ));
                }

                let state = self.collection(name).expect("resolved above");

                return Ok((self.describe_collection(state), false));
            }
        }

        let offset = read_offset(&label, raw.get("offset"))?;
        let limit = read_limit(&label, raw.get("limit"))?;
        let after_id = read_after_id(&label, raw.get("afterId"))?;
        let since = read_since(&label, raw.get("since"))?;
        let where_map = read_where(&label, &definition, raw.get("where"))?;

        // The two cursors mean different things; a caller that sends both has not decided.
        if after_id.is_some() && raw.get("offset").is_some() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!("{label} \"afterId\" and \"offset\" cannot be combined."),
                None,
            ));
        }

        if where_map.is_some() && since.is_some() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"where\" and \"since\" cannot be combined: the change feed is the unfiltered log of the whole collection."
                ),
                None,
            ));
        }

        // Review F3 — `ids` is the OTHER axis `where` cannot meet.
        if where_map.is_some() && raw.get("ids").is_some() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"where\" and \"ids\" cannot be combined: \"ids\" answers with the records it names, so a filter would narrow only the page and the counts beside them."
                ),
                None,
            ));
        }

        // Asking for events the collection has not produced yet is a bug, not an empty
        // answer; the epoch floor is the other side (R3/T3.2).
        if let Some(since) = since {
            let state = self.collection(name).expect("resolved above");

            if since > state.store_rev {
                return Err(RecordRejection::new(
                    INVALID_INPUT,
                    format!(
                        "{label} \"since\" is revision {since}, ahead of the store (storeRev {}); read the list first.",
                        state.store_rev
                    ),
                    None,
                ));
            }

            if let Some(floor) = self.epoch_floors.get(name)
                && since < *floor
            {
                return Err(RecordRejection::new(
                    REVISION_EPOCH_RESET,
                    format!(
                        "{label} \"since\" {since} predates the current change log (the collection was dropped and re-defined; storeRev is now {}) — resync from scratch.",
                        state.store_rev
                    ),
                    Some(json!({
                        "collection": name,
                        "since": since,
                        "epochFloor": floor,
                        "storeRev": state.store_rev,
                    })),
                ));
            }
        }

        // Validate everything, then mutate. Nothing between the plan and the apply loops can
        // throw, so the store is never half-patched — including a rejected CAS, which leaves
        // items, the id counter, storeRev and the log exactly as they were.
        let plan = {
            let state = self.collection(name).expect("resolved above");
            self.read_plan(&definition, raw, state, batch_key, identity)?
        };

        // R2 — `afterId` beside a NON-MUTATING `ids` lookup would be inert, so it is a
        // refusal rather than a silent ignore. `ids: []` is no lookup at all.
        if after_id.is_some() && !plan.mutates && !plan.reads.is_empty() {
            return Err(RecordRejection::new(
                INVALID_INPUT,
                format!(
                    "{label} \"ids\" and \"afterId\" cannot be combined: \"ids\" answers with the records it names, so the cursor would be ignored."
                ),
                None,
            ));
        }

        // A pure read: `ids` (one → `entry`) or the current page.
        if !plan.mutates {
            let mut result = {
                let state = self.collection(name).expect("resolved above");

                project(
                    &definition,
                    state,
                    ProjectRequest {
                        offset,
                        limit,
                        after_id: after_id.as_deref(),
                        since,
                        where_map: where_map.as_ref(),
                    },
                )
            };

            if plan.reads.len() == 1 {
                // R-0012 — the one read that ALWAYS keeps its body.
                let only = {
                    let state = self.collection(name).expect("resolved above");

                    state
                        .find(&plan.reads[0])
                        .expect("STEP 4 proved it")
                        .to_wire(&definition, true)
                };

                let object = result.as_object_mut().expect("a result is an object");
                object.shift_remove("entries");
                object.insert("entry".to_owned(), only);
                object.insert(
                    "page".to_owned(),
                    json!({ "offset": 0, "limit": limit, "hasMore": false }),
                );
            } else if plan.reads.len() > 1 {
                // R-0012 — an `ids` read is charged to the byte budget like a page, in the
                // caller's own order; `offset`/`limit` page THAT deduplicated list.
                let span = if raw.get("limit").is_none() {
                    plan.reads.len()
                } else {
                    limit as usize
                };
                let start = (offset as usize).min(plan.reads.len());
                let total = plan.reads.len();

                let rows = {
                    let state = self.collection(name).expect("resolved above");

                    plan.reads[start..(start + span).min(total)]
                        .iter()
                        .filter_map(|id| state.find(id))
                        .map(|entry| entry.to_wire(&definition, true))
                        .collect::<Vec<_>>()
                };

                // fitRowsToBudget (records.ts:640-660): whole rows only, first always admitted.
                let mut kept: Vec<Value> = Vec::new();
                let mut bytes = 0_usize;

                for row in &rows {
                    let size = row_bytes(row);

                    if !kept.is_empty() && bytes + size > definition.response_budget_bytes as usize
                    {
                        break;
                    }

                    kept.push(row.clone());
                    bytes += size;
                }

                let withheld = rows.len() - kept.len();
                let has_more = start + kept.len() < total;

                let mut page = Map::new();
                page.insert("offset".to_owned(), json!(start));
                page.insert("limit".to_owned(), json!(limit));
                page.insert("hasMore".to_owned(), json!(has_more));

                if has_more {
                    page.insert("nextOffset".to_owned(), json!(start + kept.len()));
                }
                if withheld > 0 {
                    page.insert("budgetTruncated".to_owned(), json!(true));
                }

                let object = result.as_object_mut().expect("a result is an object");
                object.shift_remove("entries");
                object.insert("entries".to_owned(), Value::Array(kept));
                object.insert("page".to_owned(), Value::Object(page));
            }

            // One flag for the whole envelope, so a caller that never looks at `page` still
            // learns its response was cut.
            if result
                .get("page")
                .and_then(|page| page.get("budgetTruncated"))
                == Some(&json!(true))
            {
                result
                    .as_object_mut()
                    .expect("a result is an object")
                    .insert("budgetTruncated".to_owned(), json!(true));
            }

            return Ok((result, false));
        }

        // -----------------------------------------------------------------
        // APPLY — the only mutating step (records.ts:4093-4388).
        // -----------------------------------------------------------------
        let identity_by = identity.by.clone();
        let identity_thread = identity.thread_id.clone();

        let mut affected_ids: Vec<String> = Vec::new();
        let mut minted: Vec<String> = Vec::new();
        let mut changed: Vec<String> = Vec::new();
        let mut nooped: Vec<String> = Vec::new();
        // R-0013 — the drop ledger, charged only by writes that really stored.
        let mut dropped_entries: BTreeMap<String, u64> = BTreeMap::new();
        let mut removed: Vec<Value> = Vec::new();

        {
            // Direct field access (NOT `self.collection_mut`) so the borrow lands on
            // `self.collections` alone — the ADDITIONS step below reads `self.next_id`, a
            // disjoint field, while `state` is live.
            let index = self
                .collections
                .iter()
                .position(|state| state.definition.name == name)
                .expect("resolved above");
            let state = self.collections.get_mut(index).expect("resolved above");

            // 1. PATCHES. A patch whose named fields already hold those values is a SUCCESS
            // with no event — no rev bump, no attribution, no log entry (0012: `noopIds`).
            for patch in &plan.patches {
                let entry_id = patch.id.as_ref().expect("a patch names its id");
                let entry = state.find_mut(entry_id).expect("STEP 4 proved it");
                let mut fields: Vec<String> = Vec::new();
                let mut written: Vec<(String, Value)> = Vec::new();

                for spec in &definition.fields {
                    let Some(next) = patch.patch.get(&spec.key) else {
                        continue;
                    };

                    let current = entry.value_of(&definition, &spec.key);

                    // Arrays compare by content, not reference.
                    if current.as_ref() == Some(next) {
                        continue;
                    }

                    fields.push(spec.key.clone());
                    written.push((spec.key.clone(), next.clone()));
                }

                if fields.is_empty() {
                    nooped.push(entry_id.clone());
                    continue;
                }

                // R-0013 — the patch stored, so whatever normalization took out of the
                // caller's input is a fact about the record now.
                for (key, count) in &patch.drops {
                    *dropped_entries.entry(key.clone()).or_insert(0) += *count;
                }

                entry.rev += 1;

                for (key, value) in &written {
                    entry.fields.insert(key.clone(), value.clone());
                }

                // Attribution is written for a real write only (Decision L).
                entry.updated_at = Some(at.to_owned());
                if let Some(by) = &identity_by {
                    entry.updated_by = Some(by.clone());
                }
                if let Some(thread) = &identity_thread {
                    entry.updated_thread_id = Some(thread.clone());
                }

                // Captured BEFORE `push_change(state, ...)`: `entry` is a borrow of `state`
                // and would overlap the second mutable borrow the change takes.
                let item_rev = entry.rev;

                let mut change_fields = fields.clone();
                let change = RecordsStore::push_change(
                    state,
                    RecordChange {
                        rev: 0,
                        id: entry_id.clone(),
                        op: RecordOp::Update,
                        by: identity_by.clone(),
                        thread_id: identity_thread.clone(),
                        at: at.to_owned(),
                        fields: Some(std::mem::take(&mut change_fields)),
                        item_rev: Some(item_rev),
                    },
                );
                // W9b — the store-wide mirror (records.ts:3528-3542), AFTER the per-collection
                // window; the two feed fields are disjoint from the live `state` borrow.
                RecordsStore::mirror_change(
                    &mut self.store_rev,
                    &mut self.store_feed,
                    name,
                    &change,
                );
                affected_ids.push(entry_id.clone());
                changed.push(entry_id.clone());
            }

            // 2. REMOVALS, before the additions, so a caller may restate a full section in
            // one call and the freed slots do not shift the appended records.
            for id in &plan.removals {
                let Some(index) = state.items.iter().position(|item| item.id == *id) else {
                    continue;
                };

                let gone = state.items.remove(index);
                removed.push(gone.to_wire(&definition, false));
                let change = RecordsStore::push_change(
                    state,
                    RecordChange {
                        rev: 0,
                        id: id.clone(),
                        op: RecordOp::Remove,
                        by: identity_by.clone(),
                        thread_id: identity_thread.clone(),
                        at: at.to_owned(),
                        fields: None,
                        item_rev: None,
                    },
                );
                RecordsStore::mirror_change(
                    &mut self.store_rev,
                    &mut self.store_feed,
                    name,
                    &change,
                );
            }

            // 3. ADDITIONS last, in caller order, taking ids from the GLOBAL monotonic
            // counter (a removed id is never reused within this instance).
            for addition in &plan.additions {
                for (key, count) in &addition.drops {
                    *dropped_entries.entry(key.clone()).or_insert(0) += *count;
                }

                let id = self.next_id.to_string();
                let mut entry = StoredEntry {
                    id: id.clone(),
                    rev: 1,
                    fields: Map::new(),
                    updated_by: identity_by.clone(),
                    updated_thread_id: identity_thread.clone(),
                    updated_at: Some(at.to_owned()),
                };

                for spec in &definition.fields {
                    let value = addition
                        .patch
                        .get(&spec.key)
                        .cloned()
                        .or_else(|| spec.default_value());

                    if let Some(value) = value {
                        entry.fields.insert(spec.key.clone(), value);
                    }
                }

                state.items.push(entry);
                self.next_id += 1;

                let change = RecordsStore::push_change(
                    state,
                    RecordChange {
                        rev: 0,
                        id: id.clone(),
                        op: RecordOp::Add,
                        by: identity_by.clone(),
                        thread_id: identity_thread.clone(),
                        at: at.to_owned(),
                        fields: None,
                        item_rev: Some(1),
                    },
                );
                RecordsStore::mirror_change(
                    &mut self.store_rev,
                    &mut self.store_feed,
                    name,
                    &change,
                );
                affected_ids.push(id.clone());
                minted.push(id);
            }
        }

        let mut result = {
            let state = self.collection(name).expect("resolved above");

            project(
                &definition,
                state,
                ProjectRequest {
                    offset,
                    limit,
                    after_id: after_id.as_deref(),
                    since,
                    where_map: where_map.as_ref(),
                },
            )
        };

        // 0008/0012 — one key per kind of write, emitted WHENEVER THAT KIND HAPPENED AT ALL,
        // whatever `limit` says. The id lists are deliberately NOT metered. Each mutation
        // takes its OWN scoped `as_object_mut` so the baseline read below can borrow `result`.
        {
            let object = result.as_object_mut().expect("a result is an object");

            if !minted.is_empty() {
                object.insert("addedIds".to_owned(), json!(minted));
            }
            if !changed.is_empty() {
                object.insert("changedIds".to_owned(), json!(changed));
            }
            if !nooped.is_empty() {
                object.insert("noopIds".to_owned(), json!(nooped));
            }
        }

        // D-A — ORDER IS THE ACCOUNTING: the baseline is taken while `entry` is NOT yet a
        // key of the envelope, so the singular body is debited exactly once.
        let echo_entry = (affected_ids.len() == 1).then(|| {
            let state = self.collection(name).expect("resolved above");

            state
                .find(&affected_ids[0])
                .expect("the affected record exists")
                .to_wire(&definition, false)
        });
        let echo_base = serde_json::to_string(&result)
            .expect("a result always serializes")
            .len();

        // The raw-cloned `entry` is inserted FIRST to fix its position in the key order (a
        // later `insert` on the same key replaces in place); the metered `fitted` value
        // below replaces it before the envelope is returned.
        if let Some(echo_entry) = &echo_entry {
            result
                .as_object_mut()
                .expect("a result is an object")
                .insert("entry".to_owned(), echo_entry.clone());
        }

        // R-0013 — the drop ledger is assigned BEFORE the meter is seeded, so its bytes are
        // part of the baseline rather than uncharged overshoot.
        if !dropped_entries.is_empty() {
            result
                .as_object_mut()
                .expect("a result is an object")
                .insert(
                    "droppedEntries".to_owned(),
                    serde_json::to_value(&dropped_entries).expect("counts serialize"),
                );
        }

        let mut echoes = EchoMeter::new(echo_base);

        if let Some(echo_entry) = &echo_entry {
            let fitted = echoes.fit_one(echo_entry, definition.response_budget_bytes);
            result
                .as_object_mut()
                .expect("a result is an object")
                .insert("entry".to_owned(), fitted);
        }
        if !removed.is_empty() {
            let fitted = echoes.fit_list(&removed, definition.response_budget_bytes);
            result
                .as_object_mut()
                .expect("a result is an object")
                .insert("removed".to_owned(), Value::Array(fitted));
        }

        // The envelope-level flag: this call's echoes were withheld, or the page already said so.
        if echoes.truncated
            || result
                .get("page")
                .and_then(|page| page.get("budgetTruncated"))
                == Some(&json!(true))
        {
            result
                .as_object_mut()
                .expect("a result is an object")
                .insert("budgetTruncated".to_owned(), json!(true));
        }

        self.mutated = true;

        Ok((result, true))
    }
}

// ---------------------------------------------------------------------------
// The wrappers (records.ts:4655-4969): a schema and a response shape, nothing else
// ---------------------------------------------------------------------------

/// `toCollectionInput` (records.ts:4671-4779): translates one wrapper call into the engine
/// input. The batch style copies the caller's parameters verbatim (the plural key IS the
/// engine's `entries` array); the action style assembles the flat fields into entries.
fn to_collection_input(
    definition: &CollectionDefinition,
    parameters: &Value,
) -> Result<Value, RecordRejection> {
    let wrapper = definition
        .wrapper
        .clone()
        .expect("every wrapper definition carries its spec");
    let label = definition.call_label().to_owned();

    let raw = if parameters.is_object() {
        parameters
    } else if parameters.is_null() {
        &json!({})
    } else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} expects an object with the collection's fields."),
            None,
        ));
    };

    if wrapper.style == WrapperStyle::Batch {
        // `tasks`: the historical patch design. `tasks[]` carries adds AND patches, `remove[]`
        // carries ids, and no arguments at all is a read.
        let batch_key = wrapper.plural.clone();
        let mut input = raw.clone();

        if batch_key != "entries" {
            // ABSENT plural key stays ABSENT: `{ "ids": [...] }` is a read, and an inserted
            // `entries: null` would fail the shape gate below as if the caller sent a batch.
            if let Some(entries) = raw.get(&batch_key) {
                let object = input.as_object_mut().expect("an object input");
                object.insert("entries".to_owned(), entries.clone());
                object.shift_remove(&batch_key);
            }
        }

        return Ok(input);
    }

    // The action design: `{ action, id?, ...fields, offset?, limit?, expects? }`.
    let Some(action) = raw.get("action").and_then(Value::as_str) else {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} requires \"action\" to be one of: add, list, get, update, remove."),
            None,
        ));
    };

    if !["add", "list", "get", "update", "remove"].contains(&action) {
        return Err(RecordRejection::new(
            INVALID_INPUT,
            format!("{label} requires \"action\" to be one of: add, list, get, update, remove."),
            None,
        ));
    }

    let mut input = Map::new();
    input.insert("action".to_owned(), json!(action));

    // The mutable fields this collection has, i.e. everything except `id`.
    let mut patch = Map::new();

    for field in &definition.fields {
        if let Some(value) = raw.get(&field.key) {
            patch.insert(field.key.clone(), value.clone());
        }
    }

    // Pagination and CAS pass through unchanged: a wrapper is not allowed to be stricter
    // about the ENGINE's controls, only about its own field caps (R6).
    for key in ["offset", "limit", "afterId", "since"] {
        if let Some(value) = raw.get(key) {
            input.insert(key.to_owned(), value.clone());
        }
    }
    if let Some(value) = raw.get("where") {
        input.insert("where".to_owned(), value.clone());
    }
    if let Some(value) = raw.get("expects") {
        input.insert("expects".to_owned(), value.clone());
    }
    if let Some(value) = raw.get("mergeDisjoint") {
        input.insert("mergeDisjoint".to_owned(), value.clone());
    }

    if action == "list" {
        return Ok(Value::Object(input));
    }

    // 'add' creates: there is no id to read yet. Every other action names a record.
    if action == "add" {
        input.insert(
            "entries".to_owned(),
            Value::Array(vec![Value::Object(patch)]),
        );

        return Ok(Value::Object(input));
    }

    let id = read_id(&label, raw.get("id").unwrap_or(&Value::Null), "\"id\"")?;

    if action == "get" {
        input.insert("ids".to_owned(), json!([id]));

        return Ok(Value::Object(input));
    }

    if action == "remove" {
        input.insert("remove".to_owned(), json!([id]));

        return Ok(Value::Object(input));
    }

    // `update`: a patch with no field is an error the old stores also raised.
    if patch.is_empty() {
        let keys: Vec<&str> = definition
            .fields
            .iter()
            .map(|field| field.key.as_str())
            .collect();

        return Err(RecordRejection::new(
            INVALID_FIELD,
            format!(
                "{label} \"update\" requires at least one of: {}.",
                keys.join(", ")
            ),
            None,
        ));
    }

    let mut entry = Map::new();
    entry.insert("id".to_owned(), json!(id));

    for (key, value) in patch {
        entry.insert(key, value);
    }

    input.insert(
        "entries".to_owned(),
        Value::Array(vec![Value::Object(entry)]),
    );

    Ok(Value::Object(input))
}

/// `toWrapperResult` (records.ts:4783-4969): reshapes the engine envelope into the wrapper's
/// domain contract. The action wrappers carry NO page on a mutation and NO storeRev — the
/// contract these tools have always had.
fn to_wrapper_result(definition: &CollectionDefinition, input: &Value, result: Value) -> Value {
    let wrapper = definition.wrapper.clone().expect("a wrapper definition");

    if wrapper.style == WrapperStyle::Batch {
        let mut shaped = Map::new();
        shaped.insert(
            wrapper.plural.clone(),
            result.get("entries").cloned().unwrap_or(json!([])),
        );
        shaped.insert(
            "counts".to_owned(),
            result.get("counts").cloned().unwrap_or(Value::Null),
        );
        shaped.insert(
            "page".to_owned(),
            result.get("page").cloned().unwrap_or(Value::Null),
        );
        shaped.insert(
            "storeRev".to_owned(),
            result.get("storeRev").cloned().unwrap_or(Value::Null),
        );

        // R1/T1.1 — the engine answers a single-id read and a single-record mutation with
        // `entry` having DELETED `entries`; carrying it through closes the contract.
        if let Some(entry) = result.get("entry") {
            shaped.insert("entry".to_owned(), entry.clone());
        }

        // T1.1 extension — `removed` surfaces SINGULAR at exactly one record; two or more
        // answer with `removedIds` (M3), the bodies staying withheld.
        if let Some(removed) = result.get("removed").and_then(Value::as_array) {
            if removed.len() == 1 {
                shaped.insert("removed".to_owned(), removed[0].clone());
            } else if removed.len() > 1 {
                let ids: Vec<Value> = removed
                    .iter()
                    .filter_map(|entry| entry.get("id").cloned())
                    .collect();
                shaped.insert("removedIds".to_owned(), Value::Array(ids));
            }
        }

        // 0008/0012 — the sibling id lists ride the wrapper UNCHANGED.
        for key in ["addedIds", "changedIds", "noopIds"] {
            if let Some(value) = result.get(key) {
                shaped.insert(key.to_owned(), value.clone());
            }
        }

        // R-0012/R-0013 — the two budget receipts, spelled out or they vanish.
        for key in ["budgetTruncated", "droppedEntries"] {
            if let Some(value) = result.get(key) {
                shaped.insert(key.to_owned(), value.clone());
            }
        }

        for key in ["changes", "changesHasMore", "changesTruncated"] {
            if let Some(value) = result.get(key) {
                shaped.insert(key.to_owned(), value.clone());
            }
        }

        // 0011/0012 — the window floor and the gap size ride the feed, and ONLY the feed.
        if result.get("changes").is_some() {
            if let Some(floor) = result.get("oldestAvailableRev") {
                shaped.insert("oldestAvailableRev".to_owned(), floor.clone());
            }
            if let Some(dropped) = result.get("droppedEvents") {
                shaped.insert("droppedEvents".to_owned(), dropped.clone());
            }
        }

        return Value::Object(shaped);
    }

    let action = input
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("list");

    // R-0012/R-0013 — these wrappers reshape the answer key by key, so the two budget
    // receipts have to be spelled out here or they vanish.
    let mut receipts = Map::new();

    for key in ["budgetTruncated", "droppedEntries"] {
        if let Some(value) = result.get(key) {
            receipts.insert(key.to_owned(), value.clone());
        }
    }

    if action == "list" {
        let mut shaped = Map::new();
        shaped.insert(
            wrapper.plural.clone(),
            result.get("entries").cloned().unwrap_or(json!([])),
        );
        shaped.insert(
            "counts".to_owned(),
            result.get("counts").cloned().unwrap_or(Value::Null),
        );
        shaped.insert(
            "page".to_owned(),
            result.get("page").cloned().unwrap_or(Value::Null),
        );

        for (key, value) in receipts {
            shaped.insert(key, value);
        }

        return Value::Object(shaped);
    }

    if action == "remove" {
        let mut shaped = Map::new();

        // `(result.removed ?? [])[0]` — undefined drops the key in JS, so an absent body
        // means no `removed` key at all.
        if let Some(first) = result
            .get("removed")
            .and_then(Value::as_array)
            .and_then(|removed| removed.first())
        {
            shaped.insert("removed".to_owned(), first.clone());
        }

        shaped.insert(
            "counts".to_owned(),
            result.get("counts").cloned().unwrap_or(Value::Null),
        );

        for (key, value) in receipts {
            shaped.insert(key, value);
        }

        return Value::Object(shaped);
    }

    // `get` produced `entry` from a single-id read (returned IN FULL — a `getOnly` body
    // included); a one-record mutation produced `entry` as the projection.
    let entry = result.get("entry").cloned().or_else(|| {
        result
            .get("entries")
            .and_then(Value::as_array)
            .and_then(|entries| entries.first().cloned())
    });

    // The summary/body split is the ONE part of the action-wrapper contract a generic engine
    // cannot guess: `chapters` `get` returns `{ chapter, content, counts }` — every `getOnly`
    // field rides BESIDE the singular key, never inside it.
    let body_fields: Vec<&str> = definition
        .fields
        .iter()
        .filter(|field| field.get_only())
        .map(|field| field.key.as_str())
        .collect();

    let Some(entry) = entry.filter(|entry| entry.is_object()) else {
        let mut shaped = Map::new();
        shaped.insert(
            "counts".to_owned(),
            result.get("counts").cloned().unwrap_or(Value::Null),
        );

        for (key, value) in receipts {
            shaped.insert(key, value);
        }

        return Value::Object(shaped);
    };

    if action != "get" || body_fields.is_empty() {
        let mut shaped = Map::new();
        shaped.insert(wrapper.singular.clone(), entry);
        shaped.insert(
            "counts".to_owned(),
            result.get("counts").cloned().unwrap_or(Value::Null),
        );

        for (key, value) in receipts {
            shaped.insert(key, value);
        }

        return Value::Object(shaped);
    }

    let mut summary = entry.as_object().expect("an object entry").clone();
    let mut shaped = Map::new();
    shaped.insert(
        "counts".to_owned(),
        result.get("counts").cloned().unwrap_or(Value::Null),
    );

    for (key, value) in receipts {
        shaped.insert(key, value);
    }

    // The body keys leave the entry here — the engine's full read stays untouched for
    // `records`. A declared `getOnly` field the entry does not carry stays ABSENT rather
    // than becoming ''.
    let mut body = Map::new();

    for key in &body_fields {
        if let Some(value) = summary.shift_remove(*key) {
            body.insert((*key).to_owned(), value);
        }
    }

    // Key order: the singular key first (the TS literal's order), then counts, then the
    // receipts, then the body keys beside them.
    let mut shaped_with_singular = Map::new();
    shaped_with_singular.insert(wrapper.singular.clone(), Value::Object(summary));

    for (key, value) in shaped {
        shaped_with_singular.insert(key, value);
    }
    for (key, value) in body {
        shaped_with_singular.insert(key, value);
    }

    Value::Object(shaped_with_singular)
}

// ---------------------------------------------------------------------------
// THE DELIVERY CLAMP (DEFECT F7-4, records.ts:716-971)
// ---------------------------------------------------------------------------
//
// THE GUARANTEE: the value `execute` hands back is never larger than the cap, whatever the
// collection's configured budget says. The CHEAPEST LOSS GOES FIRST: trailing change-feed
// rows, then write-echo bodies (collapsing toward `{ id, rev }`), then trailing page rows
// (cursors RECOMPUTED against the rows that survive), then trailing fields of the last
// surviving row — every withheld key NAMED in `fieldsWithheld`, so an absent field stays a
// NAMED omission, never a cleared value. `deliveryBudgetBytes` beside `budgetTruncated`
// says WHICH bound bit — the harness cap rather than the collection's own budget.

/// The clamp's measurement currency: the escaped payload the provider is billed for
/// (`modelPayloadBytes`, payload.rs — the port of `payload-bytes.ts`).
fn envelope_bytes(envelope: &Value) -> usize {
    payload::model_payload_bytes(
        &serde_json::to_string(envelope).expect("an envelope always serializes"),
    )
}

/// A content loss. `budgetTruncated` is the envelope-level flag; the page carries its own
/// copy only when the PAGE is what lost content.
fn mark_content(envelope: &mut Map<String, Value>, page_touched: bool) {
    envelope.insert("budgetTruncated".to_owned(), json!(true));
    envelope.insert("deliveryBudgetBytes".to_owned(), json!(DELIVERY_CAP_BYTES));

    if !page_touched {
        return;
    }

    if let Some(page) = envelope.get_mut("page").and_then(Value::as_object_mut) {
        page.insert("budgetTruncated".to_owned(), json!(true));
        page.insert("deliveryBudgetBytes".to_owned(), json!(DELIVERY_CAP_BYTES));
    }
}

/// A feed loss. `budgetTruncated` deliberately does NOT cover it — the feed reports through
/// `changesHasMore`, and `changesTruncated` is the RETENTION-FLOOR flag this clamp must
/// never set (records.ts:808-817).
fn mark_feed(envelope: &mut Map<String, Value>) {
    envelope.insert("changesHasMore".to_owned(), json!(true));
    envelope.insert("deliveryBudgetBytes".to_owned(), json!(DELIVERY_CAP_BYTES));
}

/// Drops ONE trailing key from a delivered record, collapsing it toward `{ id, rev }`.
/// `id` and `rev` are never candidates. Key order is id, declared fields, rev, attribution
/// tail, so this drops `updatedAt`/`updatedBy` before any stored field — attribution first,
/// prose last. Returns the dropped key and the record's id.
fn withhold_field(candidate: &mut Value) -> Option<(String, String)> {
    let map = candidate.as_object_mut()?;
    let droppable: Vec<String> = map
        .keys()
        .filter(|key| *key != "id" && *key != "rev")
        .cloned()
        .collect();

    let key = droppable.last()?.clone();
    map.shift_remove(&key);

    let id = map
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();

    Some((id, key))
}

/// DEDUPLICATED per record: one record can appear twice in an answer (page row AND singular
/// echo), and a ledger reading `["f7","f7"]` would make the caller count a loss it can only
/// read once. Attached on the FIRST withhold, then mutated in place.
fn note_field(envelope: &mut Map<String, Value>, id: &str, key: &str) {
    let ledger = envelope
        .entry("fieldsWithheld".to_owned())
        .or_insert_with(|| Value::Object(Map::new()));

    if let Some(ledger) = ledger.as_object_mut() {
        let keys = ledger
            .entry(id.to_owned())
            .or_insert_with(|| Value::Array(Vec::new()));

        if let Some(keys) = keys.as_array_mut() {
            let known: Vec<String> = keys
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();

            if !known.iter().any(|existing| existing == key) {
                keys.push(json!(key));
            }
        }
    }
}

/// 1 — one trailing change-feed row (resumable from the reader's own `since`).
fn drop_change(envelope: &mut Map<String, Value>) -> bool {
    let Some(changes) = envelope.get_mut("changes").and_then(Value::as_array_mut) else {
        return false;
    };

    if changes.is_empty() {
        return false;
    }

    changes.pop();
    mark_feed(envelope);

    true
}

/// 2 — one trailing key of a write echo, tail-first across `removed` then the singular echo.
fn trim_echo(envelope: &mut Map<String, Value>, entry_key: &str) -> bool {
    // The removed bodies, last body first.
    let removed_len = envelope
        .get("removed")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);

    for index in (0..removed_len).rev() {
        let trimmed = envelope
            .get_mut("removed")
            .and_then(Value::as_array_mut)
            .and_then(|removed| removed.get_mut(index))
            .and_then(withhold_field);

        if let Some((id, key)) = trimmed {
            note_field(envelope, &id, &key);
            mark_content(envelope, false);

            return true;
        }
    }

    // Then the singular echo.
    let trimmed = envelope.get_mut(entry_key).and_then(withhold_field);

    if let Some((id, key)) = trimmed {
        note_field(envelope, &id, &key);
        mark_content(envelope, false);

        return true;
    }

    false
}

/// 3 — one trailing page row, and the cursor re-derived from what is left. Never an empty
/// page: rows the caller can get from the next page beat no rows plus a promise.
fn drop_row(envelope: &mut Map<String, Value>, rows_key: &str) -> bool {
    let has_page = envelope.get("page").is_some_and(Value::is_object);
    let rows_len = envelope
        .get(rows_key)
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);

    if !has_page || rows_len < 2 {
        return false;
    }

    // The cursor facts are read BEFORE the rows borrow; the borrow itself ends after the
    // pop and the last/max-id extraction, so the page mutation below has `envelope` free.
    let keyset = envelope
        .get("page")
        .and_then(|page| page.get("afterId"))
        .is_some_and(Value::is_string);
    let offset = envelope
        .get("page")
        .and_then(|page| page.get("offset"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let (last_id, max_delivered_id, rows_remaining) = {
        let rows = envelope
            .get_mut(rows_key)
            .and_then(Value::as_array_mut)
            .expect("read above");
        rows.pop();

        // The withheld row still exists, so a page that was `hasMore: false` cannot stay
        // false, and every cursor has to point at the row AFTER the last delivered one.
        let last_id = rows
            .last()
            .and_then(|row| row.get("id"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        // R2/T2.1's sortable-collection bonus: `nextAfterId` is the MAXIMUM id of the rows
        // actually delivered, not of the rows the engine had loaded.
        let max_delivered_id = rows
            .iter()
            .filter_map(|row| row.get("id"))
            .filter_map(|id| id.as_str().and_then(|id| id.parse::<u64>().ok()))
            .max();

        (last_id, max_delivered_id, rows.len())
    };

    if let Some(page) = envelope.get_mut("page").and_then(Value::as_object_mut) {
        page.insert("hasMore".to_owned(), json!(true));

        if keyset {
            if let Some(last_id) = &last_id {
                page.insert("nextAfterId".to_owned(), json!(last_id));
            }
        } else {
            page.insert(
                "nextOffset".to_owned(),
                json!(offset + rows_remaining as u64),
            );

            if page.get("nextAfterId").is_some_and(Value::is_string)
                && let Some(max_id) = max_delivered_id
            {
                page.insert("nextAfterId".to_owned(), json!(max_id));
            }
        }
    }

    mark_content(envelope, true);

    true
}

/// 4 — one trailing field of the last surviving row (the single-record residual that
/// `dropRow` refuses to drop).
fn trim_row(envelope: &mut Map<String, Value>, rows_key: &str) -> bool {
    let rows_len = envelope
        .get(rows_key)
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);

    if rows_len == 0 {
        return false;
    }

    let trimmed = envelope
        .get_mut(rows_key)
        .and_then(Value::as_array_mut)
        .and_then(|rows| rows.last_mut())
        .and_then(withhold_field);

    let Some((id, key)) = trimmed else {
        return false;
    };

    note_field(envelope, &id, &key);
    mark_content(envelope, true);

    true
}

/// `clampToDeliveryCap` (records.ts:764-971). One degradation per pass, then re-measure, so
/// the answer loses the MINIMUM the cap requires. Termination is structural: a step that
/// reports success strictly reduced the serialized text, and a pass in which no step can
/// proceed breaks here. NEVER TOUCHED: the id receipts, `counts`, `storeRev`,
/// `oldestAvailableRev`, `droppedEvents`, and a `definition` echo.
fn clamp_to_delivery_cap(definition: Option<&CollectionDefinition>, value: Value) -> Value {
    if !value.is_object() {
        return value;
    }

    let mut envelope = value;
    let mut bytes = envelope_bytes(&envelope);

    // Small answers are EXACT — the same rule the delivery guard applies.
    if bytes <= DELIVERY_CAP_BYTES {
        return envelope;
    }

    let wrapper = definition.and_then(|definition| definition.wrapper.as_ref());
    let rows_key = wrapper
        .map_or("entries", |wrapper| wrapper.plural.as_str())
        .to_owned();
    let entry_key = wrapper
        .map_or("entry", |wrapper| wrapper.singular.as_str())
        .to_owned();

    loop {
        let map = envelope.as_object_mut().expect("an object envelope");
        let progressed = drop_change(map)
            || trim_echo(map, &entry_key)
            || drop_row(map, &rows_key)
            || trim_row(map, &rows_key);

        bytes = envelope_bytes(&envelope);

        if !progressed || bytes <= DELIVERY_CAP_BYTES {
            break;
        }
    }

    envelope
}

// ---------------------------------------------------------------------------
// Persistence: the ONE `core.records` key (snapshot / restore / reset)
// ---------------------------------------------------------------------------

/// `readSnapshotString` with the min/max pair (snapshot-validation.ts:72-93): the length is
/// JS `.length`, i.e. UTF-16 code units, and the two bounds are SEPARATE sentences.
fn snap_string(value: &Value, label: &str, min: u64, max: u64) -> Result<String, String> {
    let Some(text) = value.as_str() else {
        return Err(format!("{label} must be a string."));
    };

    let len = utf16_len(text);

    if len < min {
        return Err(format!(
            "{label} must be at least {min} {}.",
            if min == 1 { "character" } else { "characters" }
        ));
    }

    if len > max {
        return Err(format!(
            "{label} must be at most {max} {}.",
            if max == 1 { "character" } else { "characters" }
        ));
    }

    Ok(text.to_owned())
}

/// `readSnapshotInteger` (snapshot-validation.ts:103-127).
fn snap_integer(value: &Value, label: &str, min: i64, max: i64) -> Result<i64, String> {
    let Some(number) = value.as_i64() else {
        return Err(format!("{label} must be a safe integer."));
    };

    if number < min || number > max {
        return Err(format!("{label} must be between {min} and {max}."));
    }

    Ok(number)
}

/// `readSnapshotKeys` (snapshot-validation.ts:128-153): exact key sets both ways — an unknown
/// key is data loss that gets REPORTED, and a missing key is data loss UNLESS the field is
/// genuinely optional.
fn snap_keys(
    record: &Map<String, Value>,
    allowed: &[&str],
    label: &str,
    optional: &[&str],
) -> Result<(), String> {
    for key in record.keys() {
        if !allowed.contains(&key.as_str()) {
            return Err(format!("{label} has an unknown field \"{key}\"."));
        }
    }

    for key in allowed {
        if optional.contains(key) {
            continue;
        }

        if !record.contains_key(*key) {
            return Err(format!("{label} is missing the field \"{key}\"."));
        }
    }

    Ok(())
}

/// `readSnapshotId` (snapshot-validation.ts:155-170): a decimal id with no leading zero, no
/// sign, no fraction, and a safe magnitude.
fn snap_id(value: &Value, label: &str) -> Result<String, String> {
    let id = snap_string(value, label, 1, u64::MAX)?;

    if !id.starts_with(|first: char| first.is_ascii_digit() && first != '0')
        || !id.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(format!("{label} must be a positive decimal id."));
    }

    if id
        .parse::<u64>()
        .ok()
        .is_none_or(|id| id > (1_u64 << 53) - 1)
    {
        return Err(format!("{label} is larger than a safe integer."));
    }

    Ok(id)
}

/// One persisted entry, checked field by field against the collection's spec
/// (readStoredEntry, records.ts:2938-3035).
fn read_stored_entry(
    definition: &CollectionDefinition,
    value: &Value,
    label: &str,
) -> Result<StoredEntry, String> {
    let Some(record) = value.as_object() else {
        return Err(format!("{label} must be a JSON object."));
    };

    let mut allowed: Vec<&str> = vec!["id", "rev", "updatedBy", "updatedThreadId", "updatedAt"];
    allowed.extend(definition.fields.iter().map(|field| field.key.as_str()));

    let mut optional: Vec<&str> = vec!["rev", "updatedBy", "updatedThreadId", "updatedAt"];
    optional.extend(
        definition
            .fields
            .iter()
            .filter(|field| field.default.is_some() || !field.required())
            .map(|field| field.key.as_str()),
    );

    snap_keys(record, &allowed, label, &optional)?;

    let id = snap_id(
        record
            .get("id")
            .ok_or_else(|| format!("{label} is missing the field \"id\"."))?,
        &format!("{label}.id"),
    )?;
    let mut fields = Map::new();

    for field in &definition.fields {
        match record.get(&field.key) {
            None => {
                if let Some(default) = field.default_value() {
                    fields.insert(field.key.clone(), default);
                    continue;
                }

                if !field.required() {
                    continue;
                }

                // The snapshot PATH is the label, not the collection name: a corrupt file
                // with 200 entries has to tell the host WHICH record is wrong.
                return Err(format!(
                    "{label}.{} is required by the \"{}\" collection and is missing.",
                    field.key, definition.name
                ));
            }
            Some(raw) => {
                fields.insert(
                    field.key.clone(),
                    normalize_field_value(label, field, raw, None, None)
                        .map_err(|error| error.message)?,
                );
            }
        }
    }

    let rev = match record.get("rev") {
        None => 1,
        Some(raw) => snap_integer(raw, &format!("{label}.rev"), 1, i64::MAX)? as u64,
    };

    let updated_by = record
        .get("updatedBy")
        .map(|raw| snap_string(raw, &format!("{label}.updatedBy"), 1, u64::MAX))
        .transpose()?;
    let updated_thread_id = record
        .get("updatedThreadId")
        .map(|raw| snap_string(raw, &format!("{label}.updatedThreadId"), 1, u64::MAX))
        .transpose()?;
    let updated_at = record
        .get("updatedAt")
        .map(|raw| snap_string(raw, &format!("{label}.updatedAt"), 1, u64::MAX))
        .transpose()?;

    Ok(StoredEntry {
        id,
        rev,
        fields,
        updated_by,
        updated_thread_id,
        updated_at,
    })
}

/// One persisted change entry, with the same exact-key discipline as an entry
/// (readStoredChange, records.ts:3058-3130).
fn read_stored_change(
    definition: &CollectionDefinition,
    value: &Value,
    label: &str,
) -> Result<RecordChange, String> {
    let Some(record) = value.as_object() else {
        return Err(format!("{label} must be a JSON object."));
    };

    snap_keys(
        record,
        &[
            "rev", "id", "op", "by", "threadId", "at", "fields", "itemRev",
        ],
        label,
        &["by", "threadId", "fields", "itemRev"],
    )?;

    let op = match record.get("op").and_then(Value::as_str) {
        Some("add") => RecordOp::Add,
        Some("update") => RecordOp::Update,
        Some("remove") => RecordOp::Remove,
        _ => {
            return Err(format!("{label}.op must be one of: add, update, remove."));
        }
    };

    // `fields` is checkable against the DECLARED keys: the feed is the evidence behind
    // `mergeDisjoint`, so a name the collection never declared would make a real conflict
    // look provable.
    let fields = match record.get("fields") {
        None => None,
        Some(raw) => {
            let Some(list) = raw.as_array() else {
                return Err(format!("{label}.fields must be an array."));
            };

            let mut parsed = Vec::with_capacity(list.len());

            for (index, field) in list.iter().enumerate() {
                let key = snap_string(field, &format!("{label}.fields[{index}]"), 1, u64::MAX)?;

                if !definition.fields.iter().any(|spec| spec.key == key) {
                    let known: Vec<&str> = definition
                        .fields
                        .iter()
                        .map(|spec| spec.key.as_str())
                        .collect();

                    return Err(format!(
                        "{label}.fields entries must be one of: {}.",
                        known.join(", ")
                    ));
                }

                parsed.push(key);
            }

            let unique: HashSet<&String> = parsed.iter().collect();

            if unique.len() != parsed.len() {
                return Err(format!(
                    "{label}.fields lists the same field more than once."
                ));
            }

            Some(parsed)
        }
    };

    Ok(RecordChange {
        rev: snap_integer(
            record
                .get("rev")
                .ok_or_else(|| format!("{label} is missing the field \"rev\"."))?,
            &format!("{label}.rev"),
            1,
            i64::MAX,
        )? as u64,
        id: snap_id(
            record
                .get("id")
                .ok_or_else(|| format!("{label} is missing the field \"id\"."))?,
            &format!("{label}.id"),
        )?,
        op,
        by: record
            .get("by")
            .map(|raw| snap_string(raw, &format!("{label}.by"), 1, u64::MAX))
            .transpose()?,
        thread_id: record
            .get("threadId")
            .map(|raw| snap_string(raw, &format!("{label}.threadId"), 1, u64::MAX))
            .transpose()?,
        at: snap_string(
            record
                .get("at")
                .ok_or_else(|| format!("{label} is missing the field \"at\"."))?,
            &format!("{label}.at"),
            1,
            u64::MAX,
        )?,
        fields,
        item_rev: record
            .get("itemRev")
            .map(|raw| snap_integer(raw, &format!("{label}.itemRev"), 1, i64::MAX))
            .transpose()?
            .map(|value| value as u64),
    })
}

/// One persisted collection: definition, entries, store revision and change window
/// (readStoredCollection, records.ts:3135-3220).
fn read_stored_collection(
    value: &Value,
    label: &str,
    existing: &HashSet<String>,
) -> Result<CollectionState, String> {
    let Some(record) = value.as_object() else {
        return Err(format!("{label} must be a JSON object."));
    };

    snap_keys(
        record,
        &["definition", "items", "storeRev", "changes"],
        label,
        &["changes"],
    )?;

    // `true` = restore mode: a snapshot written before the option checks existed may carry
    // options that were inert when they were stored, and those are STRIPPED.
    let definition = read_collection_definition(
        &format!("{label}.definition"),
        record
            .get("definition")
            .ok_or_else(|| format!("{label} is missing the field \"definition\"."))?,
        Some(existing),
        true,
    )
    .map_err(|error| error.message)?;

    let Some(entries) = record.get("items").and_then(Value::as_array) else {
        return Err(format!("{label}.items must be an array."));
    };

    if entries.len() as u64 > definition.max_records {
        return Err(format!(
            "{label}.items holds {}; the maximum is {}.",
            definition.counted_records(entries.len() as u64),
            definition.max_records
        ));
    }

    let mut items = Vec::with_capacity(entries.len());

    for (index, entry) in entries.iter().enumerate() {
        items.push(read_stored_entry(
            &definition,
            entry,
            &format!("{label}.items[{index}]"),
        )?);
    }

    // Uniqueness WITHIN the collection; the global cross-collection bound is checked over
    // the union of every collection's ids.
    let ids: HashSet<&str> = items.iter().map(|item| item.id.as_str()).collect();

    if ids.len() != items.len() {
        return Err(format!(
            "{label}.items lists the same id twice; ids are unique."
        ));
    }

    let changes = match record.get("changes") {
        None => Vec::new(),
        Some(raw) => {
            let Some(list) = raw.as_array() else {
                return Err(format!("{label}.changes must be an array."));
            };

            if list.len() > MAX_CHANGES {
                return Err(format!(
                    "{label}.changes holds {} events; the window is {MAX_CHANGES}.",
                    list.len()
                ));
            }

            let mut changes = Vec::with_capacity(list.len());

            for (index, change) in list.iter().enumerate() {
                changes.push(read_stored_change(
                    &definition,
                    change,
                    &format!("{label}.changes[{index}]"),
                )?);
            }

            changes
        }
    };

    // The window must be strictly ascending in "rev".
    let mut previous_rev = 0_u64;

    for change in &changes {
        if change.rev <= previous_rev {
            return Err(format!(
                "{label}.changes must be strictly ascending in \"rev\"; {} follows {}.",
                change.rev, previous_rev
            ));
        }

        previous_rev = change.rev;
    }

    let store_rev = match record.get("storeRev") {
        None => previous_rev,
        Some(raw) => snap_integer(raw, &format!("{label}.storeRev"), 0, i64::MAX)? as u64,
    };

    if previous_rev > store_rev {
        return Err(format!(
            "{label}.storeRev is {store_rev}, behind the last retained change ({previous_rev})."
        ));
    }

    Ok(CollectionState {
        definition,
        items,
        store_rev,
        changes,
    })
}

impl RecordsStore {
    /// `snapshot()` (records.ts:5286-5303): copy out, so a snapshot never aliases live state.
    /// The DEFINITION rides along with each collection (Decision M): a collection an agent
    /// defined mid-session must be rediscoverable after a restart, and its caps are part of
    /// the data. A snapshot carries EVERY declared field, `getOnly` included.
    #[must_use]
    pub fn snapshot(&self) -> Value {
        let mut collections = Map::new();

        for state in &self.collections {
            let items: Vec<Value> = state
                .items
                .iter()
                .map(|item| item.to_wire(&state.definition, true))
                .collect();
            let changes: Vec<Value> = state
                .changes
                .iter()
                .map(|change| serde_json::to_value(change).expect("a change serializes"))
                .collect();

            collections.insert(
                state.definition.name.clone(),
                json!({
                    "definition": clone_definition(&state.definition),
                    "items": items,
                    "storeRev": state.store_rev,
                    "changes": changes,
                }),
            );
        }

        json!({
            "nextId": self.next_id,
            "collections": collections,
        })
    }

    /// `restore()` (records.ts:5307-5348): validate into copies first, then replace the state
    /// in one step, so a rejected restore leaves the live store exactly as it was. The
    /// high-water marks REBUILD from the restored revisions (keep-or-raise); the epoch floors
    /// go (a restored change log is the persisted one).
    ///
    /// DIVERGENCE (stated): TS restores STRICTLY — a snapshot without the `records` key is a
    /// restore failure. This port seeds a FRESH engine when the key is ABSENT (documents
    /// written before W9a carry no key), and keeps the strict readers for everything present.
    pub fn restore(&mut self, value: &Value) -> Result<(), String> {
        let Some(root) = value.as_object() else {
            return Err("records state must be a JSON object.".to_owned());
        };

        snap_keys(root, &["nextId", "collections"], "records state", &[])?;

        let Some(collections_record) = root.get("collections").and_then(Value::as_object) else {
            return Err("records state.collections must be a JSON object.".to_owned());
        };

        if collections_record.is_empty() {
            return Err(
                "records state.collections must define at least one collection.".to_owned(),
            );
        }

        let mut existing = HashSet::new();
        let mut collections = Vec::with_capacity(collections_record.len());
        let mut all_ids: Vec<String> = Vec::new();

        for (name, state) in collections_record {
            let state = read_stored_collection(
                state,
                &format!("records state.collections.{name}"),
                &existing,
            )?;

            if state.definition.name != *name {
                return Err(format!(
                    "records state.collections is keyed \"{name}\" but holds the collection \"{}\".",
                    state.definition.name
                ));
            }

            existing.insert(name.clone());
            all_ids.extend(state.items.iter().map(|item| item.id.clone()));
            collections.push(state);
        }

        // The built-ins are part of the product: a document missing one names it.
        for definition in builtin_collections() {
            if collections
                .iter()
                .all(|state| state.definition.name != definition.name)
            {
                return Err(format!(
                    "records state.collections is missing the built-in collection \"{}\".",
                    definition.name
                ));
            }
        }

        // `readSnapshotIdCounter` (snapshot-validation.ts:172-207): unique ids, and a counter
        // strictly above the largest id.
        let mut seen = HashSet::new();

        for id in &all_ids {
            if !seen.insert(id.clone()) {
                return Err(format!("records state contains the duplicate id \"{id}\"."));
            }
        }

        let next_id = snap_integer(
            root.get("nextId")
                .ok_or_else(|| "records state is missing the field \"nextId\".".to_owned())?,
            "records state.nextId",
            1,
            i64::MAX,
        )? as u64;
        let largest = all_ids
            .iter()
            .filter_map(|id| id.parse::<u64>().ok())
            .max()
            .unwrap_or(0);

        if next_id <= largest {
            return Err(format!(
                "records state.nextId must be greater than the largest id ({largest}); received {next_id}."
            ));
        }

        // Built-ins the document did not carry keep their declaration-order place: the
        // restored order is the document's own (a restore replaces the map wholesale).
        let mut high_water = BTreeMap::new();

        for state in &collections {
            high_water.insert(state.definition.name.clone(), state.store_rev);
        }

        // A name restored keeps its mark; a built-in the document omitted keeps zero.
        for name in builtin_names() {
            high_water.entry(name).or_insert(0);
        }

        self.collections = collections;
        self.next_id = next_id;
        self.high_water = high_water;
        self.epoch_floors = BTreeMap::new();

        // W9b — a restore replaces the collection set wholesale (records.ts:5346), so the
        // set watermark steps. The store-wide feed and watermark are RUNTIME-ONLY (TS's
        // residual): a process restart begins with an empty feed and `storeRev` 0, and the
        // delta reader's `reset` flag is the honest answer a client re-bootstraps from.
        self.collections_rev += 1;

        Ok(())
    }

    /// `reset()` (records.ts:5255-5281): every collection's records, the counter, the epoch
    /// bookkeeping and every change window. A reset rewinds EVERYTHING — the next session-shaped
    /// conversation sees the same ids AND the same storeRev 0 a new harness would.
    pub fn reset(&mut self) {
        self.collections = builtin_collections()
            .into_iter()
            .map(|definition| CollectionState::fresh(definition, 0))
            .collect();
        self.next_id = 1;
        self.high_water = builtin_names().into_iter().map(|name| (name, 0)).collect();
        self.epoch_floors = BTreeMap::new();

        // W9b — a reset rewinds the store-wide feed with everything else (records.ts:5279-5280):
        // the client rule is "`storeRev` below my watermark means the epoch moved", so a reset
        // has to come back as 0, and the retained window is emptied because none of those events
        // describe the store that exists now. The SET watermark steps (the built-ins return).
        self.store_rev = 0;
        self.store_feed.clear();
        self.collections_rev += 1;
    }

    // -----------------------------------------------------------------------
    // W9b — the OBSERVATION plane's read methods (records.ts:5171-5259: `view()` and
    // `changesSince()`). Reads are detached copies, like every result envelope here; nothing
    // on this plane writes. The store-level NOTIFIER (`onStoreChange`) is deliberately NOT a
    // Set of Rust listeners: the hub is the notifier — `Store::records_call` and the reset
    // path publish `records.updated` with these watermarks, and the stream machinery carries
    // the frame (`src/stream/protocol.rs` already routes the kind).
    // -----------------------------------------------------------------------

    /// The two watermarks a `records.updated` frame quotes (`RecordStoreNotification`'s
    /// `storeRev`/`collectionsRev`): the feed watermark a client passes back as `?since=`,
    /// and the collection-set watermark that moved on define/drop/reset/restore.
    #[must_use]
    pub fn watermarks(&self) -> (u64, u64) {
        (self.store_rev, self.collections_rev)
    }

    /// W9b — RETURN the set watermark a creation's fresh-snapshot restore stepped. TS's create
    /// builds a FRESH engine (`buildHarness`) and never restores, so a new session's
    /// `collectionsRev` is 0 on the wire; this port's create shares the boot decoder
    /// (`Store::create_session` -> `restore_session`, "the same decoder a restart uses"), and
    /// the fresh `core.records` snapshot it restores through steps the bump [`Self::restore`]
    /// carries. The creation path calls this to hand the wire TS's value; a genuine boot
    /// restore keeps the step (a moved watermark is the client's cue to re-bootstrap).
    pub fn note_creation(&mut self) {
        self.collections_rev = 0;
    }

    /// `view()` (records.ts:5179-5208) — the bounded store snapshot a client bootstraps from:
    /// every collection, its entries and field spec, next to the retained store-wide feed and
    /// the two watermarks. NO floor key here (records.ts:5203-5208's documented omission —
    /// the snapshot hands over the WHOLE retained feed, so `changes[0].seq` IS the floor).
    #[must_use]
    pub fn view(&self) -> ViewSnapshot {
        let collections = self
            .collections
            .iter()
            .map(|state| ViewCollection {
                name: state.definition.name.clone(),
                // The CLONED spec: a shared reference would let a host rewrite a live
                // collection's field set through the read (records.ts:5186-5190).
                fields: state.definition.fields.clone(),
                store_rev: state.store_rev,
                count: state.items.len() as u64,
                // Projected like a list page (`getOnly` bodies excluded), because this is a
                // list read; one body is one `records get` away.
                entries: state
                    .items
                    .iter()
                    .map(|item| item.to_wire(&state.definition, false))
                    .collect(),
            })
            .collect();

        ViewSnapshot {
            store_rev: self.store_rev,
            collections_rev: self.collections_rev,
            collections,
            changes: self.store_feed.clone(),
        }
    }

    /// `changesSince` (records.ts:5222-5259) — the feed after `since`, plus the honest `reset`
    /// flag for a `since` the retained window can no longer answer (trimmed away, or a store
    /// replaced wholesale by a restore/reset — including a `since` ABOVE the watermark, i.e. a
    /// watermark carried across a `reset()` that rewound the store to 0), plus `oldestAvailableRev`,
    /// the floor of that same window (`seq` keys it: store-wide events are numbered by it).
    ///
    /// THE RESET RULE, in the three cases that exist: `since > storeRev` (the store rewound
    /// under this watermark); `since === storeRev` (current, nothing to apply, NOT a reset);
    /// `since < storeRev` with an empty window, or a window whose oldest event is above
    /// `since + 1` (the gap is real). An empty feed's floor is `storeRev` (R2/D2), so a caller
    /// that feeds the reported floor back lands on a clean empty delta rather than a reset.
    #[must_use]
    pub fn changes_since(&self, since: u64) -> ViewDelta {
        let changes = self
            .store_feed
            .iter()
            .filter(|change| change.seq > since)
            .cloned()
            .collect::<Vec<_>>();

        let dropped = self.feed_dropped_events(since);
        let reset = since > self.store_rev || (since < self.store_rev && dropped > 0);

        ViewDelta {
            store_rev: self.store_rev,
            collections_rev: self.collections_rev,
            changes,
            reset,
            oldest_available_rev: self.feed_floor(),
        }
    }

    /// `droppedEventsOf` on the STORE plane (records.ts:2283-2293): the feed is keyed by
    /// `seq`, and the arithmetic is the per-collection one — an EMPTY window's floor is a
    /// resume point, so every event in `(since, storeRev]` is lost; a non-empty window keeps
    /// its oldest event and only the events strictly below it are gone. Both clamp at 0.
    fn feed_dropped_events(&self, since: u64) -> u64 {
        match self.store_feed.first() {
            None => self.store_rev.saturating_sub(since),
            Some(oldest) => oldest.seq.saturating_sub(since).saturating_sub(1),
        }
    }

    /// `windowFloor` on the STORE plane (records.ts:2265-2273, keyed by `seq`).
    fn feed_floor(&self) -> u64 {
        self.store_feed
            .first()
            .map_or(self.store_rev, |change| change.seq)
    }
}

/// One collection in the store-level read model (`RecordStoreCollection`, records.ts
/// types:2538-2547): the whole collection in canonical order, projected EXACTLY like a list page
/// (`getOnly` bodies absent, not emptied), because a panel list is a list.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewCollection {
    pub name: String,
    pub fields: Vec<FieldSpec>,
    /// This collection's own revision watermark (the CAS/log domain).
    pub store_rev: u64,
    pub count: u64,
    pub entries: Vec<Value>,
}

/// `RecordStoreView` (records.ts types:2548-2569) minus the never-populated floor key: the
/// snapshot a client bootstraps from.
#[derive(Clone, Debug, PartialEq)]
pub struct ViewSnapshot {
    pub store_rev: u64,
    pub collections_rev: u64,
    pub collections: Vec<ViewCollection>,
    /// The retained store-wide feed, oldest first.
    pub changes: Vec<RecordStoreChange>,
}

/// `RecordStoreDelta & RecordStoreWindow` (records.ts:5222): the delta a client applies on top
/// of its last read, with the engine's REQUIRED floor (`changesSince` widens the declared
/// optional key; the REST projection maps neither it nor `droppedEvents` — `recordsDeltaOf`
/// quotes `session_id/revision/store_rev/collections_rev/changes/reset` and nothing else).
#[derive(Clone, Debug, PartialEq)]
pub struct ViewDelta {
    pub store_rev: u64,
    pub collections_rev: u64,
    pub changes: Vec<RecordStoreChange>,
    pub reset: bool,
    pub oldest_available_rev: u64,
}

/// `cloneDefinition` (records.ts:584-603): a detached copy — the definition object is shared
/// by every result the collection builds, so a result must not hand out the live object.
fn clone_definition(definition: &CollectionDefinition) -> Value {
    serde_json::to_value(definition).expect("a definition serializes")
}

// ---------------------------------------------------------------------------
// The store-side door: one lock step, persistence inside the guard
// ---------------------------------------------------------------------------

impl crate::store::Store {
    /// One record-tool call for one session (W9a): the four doors' whole route to the engine.
    ///
    /// THE LOCK DISCIPLINE (store/mod.rs:30-54): the body runs AFTER the caller's guard is
    /// released (tool bodies never run under it), so this takes the lock itself; the mutation
    /// and the save are ONE guard region, and a failed save rolls the state back to the undo
    /// point taken before the call. A READ commits nothing; a write commits through
    /// [`CommitOutcome`](crate::store::CommitOutcome) — the `records` counter is the one
    /// resource a record write moves (W9b), and the commit carries the `records.updated` frame.
    ///
    /// `by`/`thread_id` are the ctx identity (the W6 seam): the store's empty spellings mean
    /// "unresolved" / "no conversation" and become ABSENT, so an identity-less call writes
    /// blind exactly like TS's direct `tool()` call.
    pub fn records_call(
        &self,
        session_id: &str,
        tool: &str,
        parameters: &Value,
        by: Option<&str>,
        thread_id: Option<&str>,
    ) -> Result<Value, String> {
        let identity = CallerIdentity {
            by: by.filter(|by| !by.is_empty()).map(str::to_owned),
            thread_id: thread_id
                .filter(|thread_id| !thread_id.is_empty())
                .map(str::to_owned),
        };
        // ONE timestamp for the whole call (records.ts:4097-4098).
        let at = crate::tools::text::iso_from_millis(crate::store::now_ms() as i64);

        let mut inner = self.lock();
        let state = inner
            .session_mut(session_id)
            .ok_or_else(|| crate::store::session_not_found(session_id).to_string())?;

        // The undo point is the FIRST thing taken (`snapshot_state` reconciles the live maps
        // into the record, so capturing it after the mutation would roll back to the ALREADY
        // mutated state).
        let before = self.snapshot_state(state);

        let outcome = state
            .records
            .execute(tool, parameters, &identity, &at)
            .map_err(|error| error.message)?;

        if !outcome.mutated {
            return Ok(outcome.result);
        }

        // W9b — the observation surface (TS `api.ts:1595-1620`'s `records.updated` case, fed by
        // the engine's `onStoreChange`): the record store is ONE session-level counter domain,
        // whatever the mutation touched, and the frame carries the two watermarks and NEVER a
        // record — the affected names ride the REST delta. The session counter is NOT bumped by
        // a record write (the TS handler bumps `records` and nothing else), so the target's bump
        // list IS the whole story. The watermarks are read under the guard, AFTER the call.
        let (store_rev, collections_rev) = state.records.watermarks();
        let mut commit = crate::store::CommitOutcome::touch(session_id).event(
            "records.updated",
            &[("records", Some(session_id))],
            None,
            None,
            serde_json::json!({
                "records": {
                    "store_rev": store_rev,
                    "collections_rev": collections_rev,
                }
            }),
        );

        match self.commit(&inner, session_id, &mut commit) {
            Ok(_) => Ok(outcome.result),
            Err(error) => {
                self.rollback_state(&mut inner, session_id, &before);

                Err(error.message)
            }
        }
    }

    /// W9b — the records route's snapshot backing: the engine's whole-store view for one
    /// session (`record.harness.records()`, `api-reads.ts:1178-1200`). Lock-and-project, no
    /// mutation, so a poll moves no revision and writes no journal event.
    pub(crate) fn records_view(
        &self,
        session_id: &str,
    ) -> Result<crate::store::records::ViewSnapshot, String> {
        let inner = self.lock();
        let state = inner
            .session(session_id)
            .ok_or_else(|| crate::store::session_not_found(session_id).to_string())?;

        Ok(state.records.view())
    }

    /// W9b — the records route's delta backing (`record.harness.recordsChanges(since)`,
    /// `api-reads.ts:1203-1214`): the feed after `since` and nothing else, plus the engine's
    /// honest `reset` flag.
    pub(crate) fn records_delta(
        &self,
        session_id: &str,
        since: u64,
    ) -> Result<crate::store::records::ViewDelta, String> {
        let inner = self.lock();
        let state = inner
            .session(session_id)
            .ok_or_else(|| crate::store::session_not_found(session_id).to_string())?;

        Ok(state.records.changes_since(since))
    }
}

// ---------------------------------------------------------------------------
// The collection-set verbs (the second impl block: the helpers the dispatch and the
// executeCollection guards call)
// ---------------------------------------------------------------------------

impl RecordsStore {
    /// `listCollections` (records.ts:4479-4491): the registered names, SORTED — the answer to
    /// "what can I ask for?" and stable across hosts. No single collection is addressed by a
    /// bare call, so there is no store revision to report.
    fn list_collections(&self) -> Value {
        let mut names = self.names();
        names.sort();

        json!({
            "entries": [],
            "counts": { "total": names.len() },
            "page": { "offset": 0, "limit": LIST_DEFAULT_LIMIT, "hasMore": false },
            "storeRev": 0,
            "collections": names,
        })
    }

    /// `describeCollection` (records.ts:4466-4473): the collection's OWN spec back, with its
    /// real `counts` and `storeRev` alongside — a describe call mints nothing and moves
    /// nothing.
    fn describe_collection(&self, state: &CollectionState) -> Value {
        json!({
            "entries": [],
            "counts": counts_of(
                &state.definition,
                &state.items.iter().collect::<Vec<&StoredEntry>>(),
            ),
            "page": { "offset": 0, "limit": LIST_DEFAULT_LIMIT, "hasMore": false },
            "storeRev": state.store_rev,
            "collection": state.definition.name,
            "definition": clone_definition(&state.definition),
        })
    }

    /// `defineCollection` (records.ts:4395-4456): a name that already exists is an ERROR,
    /// never a silent merge; a re-`define` of a dropped name continues the high-water count
    /// (R3/T3.1), so a `storeRev` a client saved before the drop can never be "ahead of the
    /// store" again. The answer echoes the spec the engine ACCEPTED (`definition`), validated
    /// with the engine defaults the caller omitted filled in (0012 R5).
    fn define_collection(&mut self, input: DefineInput) -> Result<Value, RecordRejection> {
        let existing: HashSet<String> = self.names().into_iter().collect();
        let definition =
            read_collection_definition("records \"define\"", &input.raw, Some(&existing), false)?;

        let prior = self.high_water.get(&definition.name).copied();
        let start_rev = prior.map_or(0, |prior| prior + 1);

        self.collections
            .push(CollectionState::fresh(definition.clone(), start_rev));
        self.seed_high_water(&definition.name, start_rev);

        // The floor exists only for a re-`define`: it is the first revision of the NEW
        // change log, so anything below it belongs to the dropped epoch.
        if start_rev > 0 {
            self.epoch_floors.insert(definition.name.clone(), start_rev);
        }

        // W9b — the collection SET moved (records.ts:4435), so the set watermark steps and
        // the panel is woken with "a collection appeared", not "records moved". No feed
        // entry: a define appends no record event.
        self.collections_rev += 1;
        self.mutated = true;

        Ok(json!({
            "entries": [],
            "counts": { "total": 0 },
            "page": { "offset": 0, "limit": LIST_DEFAULT_LIMIT, "hasMore": false },
            "storeRev": start_rev,
            "collection": definition.name,
            "definition": clone_definition(&definition),
        }))
    }

    /// `dropCollection` (records.ts:4496-4545): empty AND agent-defined only (Decision M).
    /// The high-water mark is kept across the delete (raised, never lowered).
    fn drop_collection(&mut self, name: &str) -> Result<Value, RecordRejection> {
        if builtin_names().iter().any(|builtin| builtin == name) {
            return Err(RecordRejection::new(
                COLLECTION_PERMANENT,
                format!(
                    "records cannot drop \"{name}\": it is a built-in collection and is permanent."
                ),
                Some(json!({ "collection": name })),
            ));
        }

        let Some(state) = self.collection(name) else {
            return Err(RecordRejection::new(
                UNKNOWN_COLLECTION,
                format!(
                    "records has no collection \"{name}\"; defined collections: {}.",
                    self.names().join(", ")
                ),
                None,
            ));
        };

        if !state.items.is_empty() {
            let count = state.items.len() as u64;
            let counted = state.definition.counted_records(count);

            return Err(RecordRejection::new(
                COLLECTION_NOT_EMPTY,
                format!(
                    "records cannot drop \"{name}\": it still holds {counted}. Remove them first — dropping a non-empty collection would delete history."
                ),
                Some(json!({ "collection": name, "count": count })),
            ));
        }

        let store_rev = state.store_rev;
        self.seed_high_water(name, store_rev);
        self.collections
            .retain(|state| state.definition.name != name);

        // W9b — the collection SET moved (records.ts:4528), same rule as `define`.
        self.collections_rev += 1;
        self.mutated = true;

        // 0012 (R6) — the success marker: `dropped: true`, because an empty page alone could
        // not be told from a read of an empty collection.
        Ok(json!({
            "entries": [],
            "counts": { "total": 0 },
            "page": { "offset": 0, "limit": LIST_DEFAULT_LIMIT, "hasMore": false },
            "storeRev": store_rev,
            "collection": name,
            "dropped": true,
        }))
    }
}
