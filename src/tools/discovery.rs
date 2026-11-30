//! Tool discovery: the ranking and the capped enabled-set arithmetic behind `toolRequest`.
//!
//! TypeScript origin: `underload/harness/src/engine/core/discovery.ts` (`selectTools`, `scoreTool`,
//! `scoreDeclaredTool`, `rankDeclared`, `vocabulary`, `normalizeTags`) and
//! `underload/harness/src/engine/harness.ts::requestToolsFor` / `enableTools` / `setActiveTools`
//! (the capped set and the result envelope).
//!
//! TWO HALVES, ONE MODULE
//! ----------------------
//! The TS side keeps the PURE selector in `core/discovery.ts` and the STATEFUL enable/answer pass in
//! `harness.ts`. This module keeps both, because the Rust store is what owns the state and the two
//! halves must be read together to see why a result field is what it is:
//!
//!   * [`select_tools`] - a pure function over metadata rows. It returns the whole union of exact
//!     names, a name regex, and capability tags, ranked by each row's STRONGEST criterion. There is
//!     no five-result cap and no `remaining`: `omitted` is the harness's cap arithmetic, not the
//!     selector's (`discovery.ts` "selectTools — explicit selection ...").
//!   * [`answer`] - the stateful pass. It partitions the selection by the deployment's deny list,
//!     applies the per-query `limit`, mutates the persisted capped set through [`enable_tools`], and
//!     assembles the model-facing envelope in the reference's insertion order.
//!
//! WHAT A "CORE" TOOL MEANS HERE
//! -----------------------------
//! `declared` is the caller's own core view: the tools that are in context on every request. They
//! are REPORTED (`alreadyAvailable`) and never selected/enabled, so they spend no cap slot
//! (`discovery.ts:42-52`). This port passes the executable core declarations the store computes from
//! the frozen definition (`store::tools::core_declarations_of`), which is the exact projection
//! `harness.ts::declaredForDiscovery` hands the selector.
//!
//! CAP AND EVICTION (`enableTools`, `harness.ts:2818-2851`)
//! --------------------------------------------------------
//!   - deduplicate matches and take the first `MAX_ENABLED_TOOLS` as the NEWEST set;
//!   - fill leftover capacity with retained prior entries, in their old order;
//!   - the resulting order is newest matches first, then retained;
//!   - every previous entry not in the new set is `evicted`; matches beyond the cap are `omitted`.
//!
//! `enabled` contains only THIS call's matches that got a slot - retained prior entries are not
//! repeated there (`harness.ts:2815-2817`).
//!
//! THE DENY LIST
//! -------------
//! A globally disabled name is answered `forbidden` with the operator sentence, and is never written
//! into the enabled set (`harness.ts:4619-4632`). The pool the store builds INCLUDES denied names
//! because the catalogue is not deny-filtered in the reference either: their tags still count as
//! matched (`unmatchedTags`) and the selection still reports them under `matched`/`forbidden`.

use serde_json::{Value, json};

use crate::contract::ToolVisibility;

/// The most searchable tools one conversation may hold enabled at once
/// (`types/index.ts` `maxEnabledTools`, default 32 in `harness.ts:1651`).
///
/// This build exposes no deployment knob for it: the reference's `maxEnabledTools` is a harness
/// CONFIGURATION value and this crate's runtime has no config surface for one, so the library default
/// is the server's default. A restored/edited snapshot is trimmed to this bound (the reference's own
/// restore rule, `harness.ts:18574-18587`).
pub const MAX_ENABLED_TOOLS: usize = 32;

/// The deployment-wide denial sentence a MODEL call is refused with (`harness.ts:2467-2471`), in one
/// place so the tool runtime's gate and discovery's `forbidden` reason cannot drift.
#[must_use]
pub fn global_disable_reason(name: &str) -> String {
    format!("Tool \"{name}\" is disabled on this server by the operator.")
}

/// The discovery spelling of the same refusal: the reference appends the loop-breaker clause so a
/// model stops re-searching a name it cannot get (`harness.ts:2470-2471`).
#[must_use]
pub fn global_disable_discovery_reason(name: &str) -> String {
    format!(
        "{} Requesting it again will not change this answer — adapt to the available tools or report the limitation.",
        global_disable_reason(name)
    )
}

/// The session-switch refusal a MODEL call is refused with (`harness.ts:2487-2488`).
///
/// A deliberately different sentence from the operator one: this decision belongs to the user of THIS
/// conversation and is reversible by them, and the reference keeps the two reasons distinct for that
/// reason.
#[must_use]
pub fn session_disable_reason(name: &str) -> String {
    format!(
        "Tool \"{name}\" is switched off for this conversation by its user. Calling toolRequest will not find it and asking again will not change this answer."
    )
}

/// The refusal a registered-but-evicted searchable name answers a model call with
/// (`harness.ts:13377-13386`), including the tags the model can search for.
#[must_use]
pub fn not_enabled_reason(name: &str, tags: &[String]) -> String {
    let sample: Vec<String> = tags
        .iter()
        .take(3)
        .map(|tag| format!("\"{tag}\""))
        .collect();

    format!(
        "Tool \"{name}\" is registered but not enabled yet. Call toolRequest with tags like {} to enable it.",
        sample.join(", ")
    )
}

/// One metadata row the selector ranks. `description` is read ONLY by the searchable pool's fuzzy
/// name/description rung; the declared (core) half deliberately never scans it (`discovery.ts:151-178`).
#[derive(Clone, Debug, PartialEq)]
pub struct DiscoveryTool {
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
    pub visibility: ToolVisibility,
}

impl DiscoveryTool {
    /// The model-facing match shape (`discovery.ts:219-223` `toMatch`), copied so a result can never
    /// alias a live row's tag list.
    #[must_use]
    pub fn to_match(&self) -> ToolMatch {
        ToolMatch {
            name: self.name.clone(),
            description: self.description.clone(),
            tags: self.tags.clone(),
        }
    }
}

/// One `tools` / `alreadyAvailable` entry. Field order is the reference's (`name, description, tags`).
#[derive(Clone, Debug, PartialEq)]
pub struct ToolMatch {
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
}

impl ToolMatch {
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "description": self.description,
            "tags": self.tags,
        })
    }
}

/// The selector's answer (`discovery.ts:425-431` `ToolSelectionResult`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Selection {
    pub names: Vec<String>,
    pub tools: Vec<ToolMatch>,
    /// Present only when at least one declared core tool matched, so an ordinary answer keeps its
    /// minimal shape.
    pub already_available: Option<Vec<ToolMatch>>,
}

/// A query that failed validation (an invalid regex), phrased with the reference's prefix
/// (`discovery.ts:455-494`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryError(pub String);

impl std::fmt::Display for QueryError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Normalized capabilities (`core/tool.ts:235-252` `normalizeTags`): trimmed, lower-cased,
/// de-duplicated, blanks dropped, caller order kept.
#[must_use]
pub fn normalize_tags(tags: &[String]) -> Vec<String> {
    let mut seen: Vec<String> = Vec::new();

    for tag in tags {
        let value = tag.trim().to_lowercase();

        if value.is_empty() || seen.contains(&value) {
            continue;
        }

        seen.push(value);
    }

    seen
}

/// The one- or two-letter query is too broad to be a prefix, and scanning below three characters is
/// noise (`discovery.ts:107-110`).
const MIN_PREFIX_LENGTH: usize = 2;
const MIN_FUZZY_LENGTH: usize = 3;

/// `scoreTag` (`discovery.ts:112-123`): exact 4, prefix 3, contains 2, reverse containment 2.
fn score_tag(tag: &str, needle: &str) -> u8 {
    if tag == needle {
        return 4;
    }

    if needle.chars().count() >= MIN_PREFIX_LENGTH && tag.starts_with(needle) {
        return 3;
    }

    if needle.chars().count() >= MIN_FUZZY_LENGTH && tag.contains(needle) {
        return 2;
    }

    // Reverse containment: the tag is the shorter word ("read" inside "reader").
    if tag.chars().count() >= MIN_FUZZY_LENGTH && needle.contains(tag) {
        return 2;
    }

    0
}

/// `scoreTool` (`discovery.ts:135-149`): the best single tag, with a 1-point name/description rung.
///
/// This is a MAX, not a sum: breadth is only a tiebreak (`rank` below), which is what stops a broad
/// row matching five words weakly from outranking an exact tag hit.
fn score_tool(tool: &DiscoveryTool, needle: &str) -> u8 {
    let mut best = tool
        .tags
        .iter()
        .map(|tag| score_tag(tag, needle))
        .max()
        .unwrap_or(0);

    if needle.chars().count() >= MIN_FUZZY_LENGTH {
        let needle = needle.to_lowercase();

        if tool.name.to_lowercase().contains(&needle)
            || tool.description.to_lowercase().contains(&needle)
        {
            best = best.max(1);
        }
    }

    best
}

/// `scoreDeclaredTool` (`discovery.ts:158-178`): same ladder over the wire NAME and the tags, never
/// the description. Core descriptions mention everyday words and would attach a capability to almost
/// every query.
fn score_declared(tool: &DiscoveryTool, needle: &str) -> u8 {
    let mut best = tool
        .tags
        .iter()
        .map(|tag| score_tag(tag, needle))
        .max()
        .unwrap_or(0);
    let name = tool.name.to_lowercase();

    if name == needle {
        best = best.max(4);
    } else if needle.chars().count() >= MIN_PREFIX_LENGTH && name.starts_with(needle) {
        best = best.max(3);
    } else if needle.chars().count() >= MIN_FUZZY_LENGTH && name.contains(needle) {
        best = best.max(2);
    }

    best
}

/// The query the selector understands (`discovery.ts:395-405` `ToolSelectionQuery`).
#[derive(Clone, Debug, Default)]
pub struct DiscoveryQuery {
    /// Exact wire names, case-sensitive, in caller order (`normalizeSelectionQuery` dedups and keeps
    /// the first position).
    pub names: Vec<String>,
    pub regex: Option<String>,
    /// Normalized capability tags.
    pub tags: Vec<String>,
}

impl DiscoveryQuery {
    /// Parses the model's argument box exactly like `requestToolsFor` (`harness.ts:4546-4568`):
    ///
    ///   - a bare ARRAY is a legacy tags-only call;
    ///   - non-object input is an empty query;
    ///   - non-string members are dropped rather than failing the request;
    ///   - names are NOT lower-cased (an exact name is case-sensitive).
    #[must_use]
    pub fn parse(parameters: &Value) -> Self {
        let record = parameters.as_object();
        let raw_names: Vec<String> = record
            .and_then(|record| record.get("names"))
            .and_then(Value::as_array)
            .map(|names| {
                names
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let raw_tags: Vec<String> = record
            .and_then(|record| record.get("tags"))
            .and_then(Value::as_array)
            .map(|tags| {
                tags.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .or_else(|| {
                // A bare array is the legacy/model tags-only spelling (`harness.ts:4558-4560`).
                parameters.as_array().map(|tags| {
                    tags.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
            })
            .unwrap_or_default();

        // Deduplicate non-empty names, keeping the caller's order (`normalizeSelectionQuery`)
        let mut names: Vec<String> = Vec::new();

        for name in raw_names {
            if name.is_empty() || names.contains(&name) {
                continue;
            }

            names.push(name);
        }

        Self {
            names,
            // A bare array never carries a regex, so only the object shape can contribute one.
            regex: record
                .and_then(|record| record.get("regex"))
                .and_then(Value::as_str)
                .filter(|_| parameters.is_object())
                .map(str::to_owned),
            tags: normalize_tags(&raw_tags),
        }
    }

    /// The per-query `limit` (`harness.ts:4563-4568`): a finite number floored and clamped at 0.
    /// It narrows THIS query only and can never raise [`MAX_ENABLED_TOOLS`]. A non-number is absent.
    #[must_use]
    pub fn limit(parameters: &Value) -> Option<usize> {
        let value = parameters.as_object()?.get("limit")?.as_f64()?;

        if !value.is_finite() {
            return None;
        }

        // `Math.max(0, Math.floor(limit))` - a negative or zero limit narrows to nothing rather
        // than meaning "absent". A value beyond `usize` is simply "everything".
        let floored = value.floor().max(0.0);

        Some(if floored >= usize::MAX as f64 {
            usize::MAX
        } else {
            floored as usize
        })
    }
}

/// Compiles a `/source/flags` (or bare) pattern the way `compileSelectionRegex` does — pattern
/// compilation, never evaluation.
///
/// # Errors
///
/// The reference's sentence for an empty pattern and for any rejection the engine reports: an invalid
/// query is a FAILED call, not a silent empty answer (`discovery.ts:455-494`).
pub fn compile_selection_regex(input: &str) -> Result<regex::Regex, QueryError> {
    if input.is_empty() {
        return Err(QueryError(
            "Invalid tool selection regex: pattern must not be empty.".to_owned(),
        ));
    }

    let mut source = input;
    let mut flags = "";

    if input.starts_with('/')
        && let Some(closing) = input.rfind('/').filter(|closing| *closing > 0)
    {
        source = &input[1..closing];
        flags = &input[closing + 1..];

        if source.is_empty() {
            return Err(QueryError(
                "Invalid tool selection regex: pattern must not be empty.".to_owned(),
            ));
        }
    }

    // JS flags do not map one-for-one onto the `regex` crate, so translate the four that matter and
    // reject the rest instead of silently compiling a different pattern. `g`/`y` only change
    // `lastIndex` state in JS, and this port resets between names, so accepting and ignoring them is
    // exact. `u` is Rust's default mode.
    //
    // A LETTER MAY APPEAR ONCE. JavaScript's `new RegExp(source, "ii")` throws `Invalid flags`, and
    // repeating an inline `(?i)` here would compile a request the reference refuses (T18-F9).
    //
    // THE ENGINE IS RUST'S `regex`, NOT V8: lookaround (`(?=)`, `(?!)`) and backreferences (`\1`)
    // are unsupported and are refused with the crate's own parse error; a Rust-only inline flag such
    // as `(?i)` COMPILES where JavaScript rejects it. Both deltas are stated in `knowledge.md` and
    // `docs/parity.md`; this build ships no JavaScript regex engine.
    let mut prefix = String::new();
    let mut seen = String::new();

    for flag in flags.chars() {
        if seen.contains(flag) {
            return Err(QueryError(format!(
                "Invalid tool selection regex {input:?}: duplicate flag \"{flag}\"."
            )));
        }

        seen.push(flag);

        match flag {
            'i' => prefix.push_str("(?i)"),
            'm' => prefix.push_str("(?m)"),
            's' => prefix.push_str("(?s)"),
            'g' | 'y' | 'u' | 'd' | 'v' => {}
            other => {
                return Err(QueryError(format!(
                    "Invalid tool selection regex {input:?}: invalid flag \"{other}\"."
                )));
            }
        }
    }

    regex::Regex::new(&format!("{prefix}{source}"))
        .map_err(|error| QueryError(format!("Invalid tool selection regex {input:?}: {error}")))
}

/// One candidate before metadata is copied (`discovery.ts:437-443`).
struct Ranked {
    index: usize,
    /// 2 exact name, 1 regex name, 0 tag-only.
    group: u8,
    /// The caller's position for an exact name, and usize::MAX elsewhere.
    name_order: usize,
    tag_best: u8,
    tag_hits: usize,
}

/// Ranks and copies the matched rows (`discovery.ts:528-547` `rankSelection`).
fn rank(tools: &[DiscoveryTool], ranked: &mut [Ranked]) -> Vec<ToolMatch> {
    ranked.sort_by(|left, right| {
        right.group.cmp(&left.group).then_with(|| {
            if left.group == 2 {
                left.name_order
                    .cmp(&right.name_order)
                    .then_with(|| tools[left.index].name.cmp(&tools[right.index].name))
            } else {
                right
                    .tag_best
                    .cmp(&left.tag_best)
                    .then(right.tag_hits.cmp(&left.tag_hits))
                    .then_with(|| tools[left.index].name.cmp(&tools[right.index].name))
            }
        })
    });

    ranked
        .iter()
        .map(|entry| tools[entry.index].to_match())
        .collect()
}

/// `selectTools` (`discovery.ts:555-667`): every SEARCHABLE row matching ANY supplied criterion.
///
/// `pool` is the caller's searchable catalogue (already restricted to this conversation's visible
/// rows), `declared` its core view. The function is pure and uncapped.
///
/// # Errors
///
/// An empty or invalid regex (`compileSelectionRegex`). A blank query is NOT an error: it selects
/// nothing, which is the reference's "empty query means nothing" contract.
pub fn select_tools(
    pool: &[DiscoveryTool],
    declared: &[DiscoveryTool],
    query: &DiscoveryQuery,
) -> Result<Selection, QueryError> {
    if query.names.is_empty() && query.tags.is_empty() && query.regex.is_none() {
        return Ok(Selection::default());
    }

    let pattern = query
        .regex
        .as_deref()
        .map(compile_selection_regex)
        .transpose()?;
    let mut ranked: Vec<Ranked> = Vec::new();

    for (index, tool) in pool.iter().enumerate() {
        // Core tools are declared on every request; selecting them would imply a grant the caller
        // already has, and they are reported through `declared` instead.
        if tool.visibility != ToolVisibility::Searchable {
            continue;
        }

        let name_order = query.names.iter().position(|name| *name == tool.name);
        let exact = name_order.is_some();
        let by_regex = pattern
            .as_ref()
            .is_some_and(|pattern| pattern.is_match(&tool.name));
        let mut tag_best = 0_u8;
        let mut tag_hits = 0_usize;

        for needle in &query.tags {
            let points = score_tool(tool, needle);

            if points == 0 {
                continue;
            }

            tag_hits += 1;
            tag_best = tag_best.max(points);
        }

        if !exact && !by_regex && tag_hits == 0 {
            continue;
        }

        ranked.push(Ranked {
            index,
            group: if exact {
                2
            } else if by_regex {
                1
            } else {
                0
            },
            name_order: name_order.unwrap_or(usize::MAX),
            tag_best,
            tag_hits,
        });
    }

    let tools = rank(pool, &mut ranked);
    let names: Vec<String> = tools.iter().map(|tool| tool.name.clone()).collect();

    // Declared core tools use the same union and ordering, but stop at name + tags.
    let mut declared_ranked: Vec<Ranked> = Vec::new();
    let mut seen: Vec<&str> = Vec::new();

    for (index, tool) in declared.iter().enumerate() {
        if seen.contains(&tool.name.as_str()) {
            continue;
        }

        let name_order = query.names.iter().position(|name| *name == tool.name);
        let exact = name_order.is_some();
        let by_regex = pattern
            .as_ref()
            .is_some_and(|pattern| pattern.is_match(&tool.name));
        let mut tag_best = 0_u8;
        let mut tag_hits = 0_usize;

        for needle in &query.tags {
            let points = score_declared(tool, needle);

            if points == 0 {
                continue;
            }

            tag_hits += 1;
            tag_best = tag_best.max(points);
        }

        if !exact && !by_regex && tag_hits == 0 {
            continue;
        }

        seen.push(tool.name.as_str());
        declared_ranked.push(Ranked {
            index,
            group: if exact {
                2
            } else if by_regex {
                1
            } else {
                0
            },
            name_order: name_order.unwrap_or(usize::MAX),
            tag_best,
            tag_hits,
        });
    }

    let already_available = rank(declared, &mut declared_ranked);

    Ok(Selection {
        names,
        tools,
        already_available: (!already_available.is_empty()).then_some(already_available),
    })
}

/// The tag vocabulary a no-match answer advertises (`discovery.ts:225-233` `vocabulary`), from the
/// SEARCHABLE pool only: a core row's tags would offer capabilities the catalogue cannot enable.
#[must_use]
pub fn vocabulary(pool: &[DiscoveryTool]) -> Vec<String> {
    let mut tags: Vec<String> = pool
        .iter()
        .filter(|tool| tool.visibility == ToolVisibility::Searchable)
        .flat_map(|tool| tool.tags.iter().cloned())
        .collect();

    tags.sort();
    tags.dedup();
    tags
}

/// The outcome of applying one selector's matches to the capped set (`harness.ts:2818-2851`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EnableOutcome {
    pub enabled: Vec<String>,
    pub omitted: Vec<String>,
    pub evicted: Vec<String>,
}

/// Replaces the capped set with `names` (newest-first), keeping retained prior entries in leftover
/// capacity and reporting what fell out.
///
/// `occupies` is the caller's "may this name hold a searchable slot" predicate: a name that no longer
/// resolves, or that is core/pending-only, is dropped rather than restored (`setActiveTools`,
/// `harness.ts:2789-2797`).
pub fn enable_tools(
    active: &mut Vec<String>,
    names: &[String],
    occupies: impl Fn(&str) -> bool,
) -> EnableOutcome {
    let previous: Vec<String> = active
        .iter()
        .filter(|name| occupies(name))
        .take(MAX_ENABLED_TOOLS)
        .cloned()
        .collect();

    let mut selected: Vec<String> = Vec::new();
    let mut omitted: Vec<String> = Vec::new();
    let mut seen: Vec<String> = Vec::new();

    for name in names {
        if !occupies(name) || seen.contains(name) {
            continue;
        }

        seen.push(name.clone());

        if selected.len() < MAX_ENABLED_TOOLS {
            selected.push(name.clone());
        } else {
            omitted.push(name.clone());
        }
    }

    let retained: Vec<String> = previous
        .iter()
        .filter(|name| !selected.contains(name))
        .take(MAX_ENABLED_TOOLS.saturating_sub(selected.len()))
        .cloned()
        .collect();
    let retained_set: Vec<&String> = retained.iter().collect();
    let next: Vec<String> = selected.iter().chain(retained.iter()).cloned().collect();

    // The single write: the live vector is the allocation state (`setActiveTools`).
    *active = next.clone();

    let result: Vec<String> = active
        .iter()
        .filter(|name| occupies(name))
        .take(MAX_ENABLED_TOOLS)
        .cloned()
        .collect();

    EnableOutcome {
        enabled: selected
            .into_iter()
            .filter(|name| result.contains(name))
            .collect(),
        omitted,
        evicted: previous
            .into_iter()
            .filter(|name| !result.contains(name) && !retained_set.contains(&name))
            .collect(),
    }
}

/// The answer one `toolRequest` call produces (`harness.ts:4778-4829`).
///
/// `active` is read AND written: this function is the mutation, and the caller persists the vector it
/// leaves behind. Every other input is a read of the state in force when the call ran.
pub struct DiscoveryRequest<'a> {
    /// The searchable pool: executable catalogue rows plus created searchable tools, withheld names
    /// already removed, denied names still present.
    pub pool: &'a [DiscoveryTool],
    /// The caller's core view: the tools in context on every request (`alreadyAvailable`).
    pub declared: &'a [DiscoveryTool],
    /// The live capped set, newest-first (`harness.ts` `activeTools`).
    pub active: &'a mut Vec<String>,
    /// Whether one name may hold a searchable slot (registered, non-core, non-pending).
    pub occupies: &'a dyn Fn(&str) -> bool,
    /// This deployment's deny answer.
    pub denied: &'a dyn Fn(&str) -> bool,
}

/// Runs one discovery round and answers the model-facing document.
///
/// # Errors
///
/// An invalid `regex` (the reference's `Invalid tool selection regex ...`), which the tool runtime
/// turns into a failed call. Nothing mutates before that error is raised.
pub fn answer(request: DiscoveryRequest<'_>, parameters: &Value) -> Result<Value, QueryError> {
    let query = DiscoveryQuery::parse(parameters);
    let limit = DiscoveryQuery::limit(parameters);
    let selection = select_tools(request.pool, request.declared, &query)?;

    // Denials are partitioned BEFORE the per-query cut: a denied match is a denial regardless of
    // where `limit` falls (`harness.ts:4640-4643`).
    let denied_capabilities: Vec<&ToolMatch> = selection
        .tools
        .iter()
        .filter(|tool| (request.denied)(&tool.name))
        .collect();
    let permitted: Vec<&ToolMatch> = selection
        .tools
        .iter()
        .filter(|tool| !(request.denied)(&tool.name))
        .collect();
    let narrowed: Vec<&ToolMatch> = match limit {
        Some(limit) => permitted.iter().take(limit).copied().collect(),
        None => permitted.clone(),
    };

    // The newest call's matches lead the capped set; prior entries fill leftover capacity and are
    // evicted only when this call's ordered matches need their slots.
    let names: Vec<String> = narrowed.iter().map(|tool| tool.name.clone()).collect();
    let outcome = enable_tools(request.active, &names, request.occupies);
    let returned: Vec<ToolMatch> = narrowed
        .iter()
        .filter(|tool| outcome.enabled.contains(&tool.name))
        .map(|tool| (*tool).clone())
        .collect();

    // `alreadyAvailable` is the caller's core view, partitioned by the same denial predicate: an
    // out-of-scope/denied core name is not callable here, so reporting it as available would be the
    // same lie in another field (`harness.ts:4653-4659`).
    let core_matches: Vec<ToolMatch> = selection.already_available.unwrap_or_default();
    let available: Vec<ToolMatch> = core_matches
        .iter()
        .filter(|tool| !(request.denied)(&tool.name))
        .cloned()
        .collect();
    let denied_core: Vec<&ToolMatch> = core_matches
        .iter()
        .filter(|tool| (request.denied)(&tool.name))
        .collect();

    // Vocabulary is only useful when nothing matched (`harness.ts:4661-4674`).
    let available_tags = (selection.tools.is_empty()).then(|| vocabulary(request.pool));

    // A tag is unmatched only when it matches no searchable row AND no already-declared core row
    // (`harness.ts:4676-4681`). The single-tag probe keeps the same selector semantics.
    let unmatched_tags: Vec<String> = query
        .tags
        .iter()
        .filter(|tag| {
            let single = DiscoveryQuery {
                names: Vec::new(),
                regex: None,
                tags: vec![(*tag).clone()],
            };

            select_tools(request.pool, request.declared, &single).is_ok_and(|selection| {
                selection.names.is_empty()
                    && selection
                        .already_available
                        .as_ref()
                        .is_none_or(Vec::is_empty)
            })
        })
        .cloned()
        .collect();

    // The exact-name mirror: names that matched NOTHING selectable (`harness.ts:4703-4711`). A name
    // cut by `limit`/the cap is in `matched`/`omitted` instead, a different fact.
    let selectable: Vec<&str> = selection
        .names
        .iter()
        .map(String::as_str)
        .chain(core_matches.iter().map(|tool| tool.name.as_str()))
        .collect();
    let unmatched_names: Vec<String> = query
        .names
        .iter()
        .filter(|name| !name.is_empty() && !selectable.contains(&name.as_str()))
        .cloned()
        .collect();

    let mut result = json!({
        "enabled": outcome.enabled,
        "tools": returned.iter().map(ToolMatch::to_json).collect::<Vec<_>>(),
        "matched": selection.tools.len(),
        "omitted": selection.tools.len().saturating_sub(returned.len() + denied_capabilities.len()),
    });

    let map = result.as_object_mut().expect("a JSON object");

    if !unmatched_tags.is_empty() {
        map.insert("unmatchedTags".to_owned(), json!(unmatched_tags));
    }

    if !unmatched_names.is_empty() {
        map.insert("unmatchedNames".to_owned(), json!(unmatched_names));
    }

    if let Some(tags) = available_tags {
        map.insert("availableTags".to_owned(), json!(tags));
    }

    if !available.is_empty() {
        map.insert(
            "alreadyAvailable".to_owned(),
            json!(available.iter().map(ToolMatch::to_json).collect::<Vec<_>>()),
        );
    }

    if !outcome.evicted.is_empty() {
        map.insert("evicted".to_owned(), json!(outcome.evicted));
    }

    if !denied_capabilities.is_empty() || !denied_core.is_empty() {
        let forbidden: Vec<Value> = denied_capabilities
            .iter()
            .chain(denied_core.iter())
            .map(|tool| {
                json!({
                    "name": tool.name,
                    "reason": global_disable_discovery_reason(&tool.name),
                    // No run scope exists in this build (delegation is unported), so the allowlist
                    // is always empty - the reference states it as data even when only the operator
                    // denial is the reason (`harness.ts:4819-4826`).
                    "allowed": [],
                })
            })
            .collect();

        map.insert("forbidden".to_owned(), json!(forbidden));
    }

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool(name: &str, description: &str, tags: &[&str]) -> DiscoveryTool {
        DiscoveryTool {
            name: name.to_owned(),
            description: description.to_owned(),
            tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
            visibility: ToolVisibility::Searchable,
        }
    }

    /// The pure selector: exact names keep caller order, regex and tag hits follow, no row repeats.
    #[test]
    fn selection_is_the_union_ranked_by_strongest_criterion() {
        let pool = vec![
            tool("file-00", "file-00 fixture.", &["widgets"]),
            tool("file-01", "file-01 fixture.", &["widgets"]),
            tool("shell", "Run a command.", &["shell", "command"]),
        ];
        let query = DiscoveryQuery::parse(&json!({
            "names": ["file-01", "file-00"],
            "regex": "^shell$",
            "tags": ["widgets"],
        }));
        let selection = select_tools(&pool, &[], &query).expect("a valid query");

        assert_eq!(selection.names, vec!["file-01", "file-00", "shell"]);
        assert_eq!(selection.tools[2].name, "shell");
        assert_eq!(selection.already_available, None);
    }

    /// The searchable pool's tag ladder is fuzzy but ordered: exact beats prefix beats contains;
    /// breadth only breaks a tie (`discovery.ts:112-149`).
    #[test]
    fn tag_scores_are_or_style_and_breadth_only_breaks_ties() {
        let pool = vec![
            tool("weak", "A weak match.", &["file"]),
            tool("strong", "An exact match.", &["files"]),
            tool("broad", "A broad match.", &["files", "file-read"]),
        ];
        let query = DiscoveryQuery::parse(&json!({ "tags": ["files"] }));
        let selection = select_tools(&pool, &[], &query).expect("a valid query");

        // `files` is exact for `strong` and `broad`; `weak` only contains it. The exact pair is
        // ordered by name, and the contains match follows.
        assert_eq!(selection.names, vec!["broad", "strong", "weak"]);
    }

    /// An invalid query is an ERROR, not an empty answer (`discovery.ts:455-494`).
    #[test]
    fn an_invalid_regex_is_refused_with_the_reference_sentence() {
        let invalid = compile_selection_regex("[").unwrap_err().0;

        // The PREFIX is the reference's; the detail is the Rust engine's own diagnostic (JS says
        // "Invalid regular expression"), so only the stable half is pinned.
        assert!(invalid.starts_with("Invalid tool selection regex \"[\": regex parse error:"));
        assert_eq!(
            compile_selection_regex("").unwrap_err().0,
            "Invalid tool selection regex: pattern must not be empty."
        );
        assert!(compile_selection_regex("/foo/z").is_err());
        assert_eq!(
            compile_selection_regex("/foo/ii").unwrap_err().0,
            "Invalid tool selection regex \"/foo/ii\": duplicate flag \"i\".",
            "JavaScript rejects a repeated flag; the port must not accept a different request"
        );
        assert!(compile_selection_regex("/^read$/i").is_ok());
    }

    /// The cap kernel: newest matches lead, retained prior entries fill leftover capacity, and both
    /// `evicted` and `omitted` state what did not fit (`harness.ts:2818-2851`).
    #[test]
    fn enabling_keeps_newest_first_and_reports_eviction_and_omission() {
        let occupies = |_name: &str| true;
        let mut active: Vec<String> = (0..MAX_ENABLED_TOOLS)
            .map(|index| format!("old-{index}"))
            .collect();
        let requested: Vec<String> = vec!["new-a".to_owned(), "new-b".to_owned()];

        let outcome = enable_tools(&mut active, &requested, occupies);

        assert_eq!(outcome.enabled, requested);
        assert_eq!(outcome.omitted, Vec::<String>::new());
        assert_eq!(outcome.evicted.len(), 2);
        assert_eq!(active[0], "new-a");
        assert_eq!(active[1], "new-b");
        assert_eq!(active.len(), MAX_ENABLED_TOOLS);
        // The oldest two entries lost their slots, and the survivors keep their relative order.
        assert!(!active.contains(&"old-30".to_owned()));
        assert!(!active.contains(&"old-31".to_owned()));
        assert_eq!(active[2], "old-0");
    }

    /// `omitted` is what did not fit THIS call's ordered matches; a repeat call is idempotent.
    #[test]
    fn an_over_cap_request_reports_omitted_and_a_repeat_is_idempotent() {
        let occupies = |_name: &str| true;
        let mut active: Vec<String> = Vec::new();
        let requested: Vec<String> = (0..MAX_ENABLED_TOOLS + 2)
            .map(|index| format!("file-{index:02}"))
            .collect();

        let outcome = enable_tools(&mut active, &requested, occupies);

        assert_eq!(outcome.enabled.len(), MAX_ENABLED_TOOLS);
        assert_eq!(
            outcome.omitted,
            vec![
                format!("file-{MAX_ENABLED_TOOLS:02}"),
                format!("file-{:02}", MAX_ENABLED_TOOLS + 1)
            ]
        );
        assert_eq!(outcome.evicted, Vec::<String>::new());

        let before = active.clone();
        let repeat = enable_tools(&mut active, &outcome.enabled, occupies);

        assert_eq!(active, before);
        assert_eq!(repeat.enabled, outcome.enabled);
        assert_eq!(repeat.evicted, Vec::<String>::new());
    }
}
