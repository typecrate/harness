//! Observation contracts and deterministic snapshot formatting (S1).
//!
//! Text comes from `innerText`, ARIA from Chromium's accessibility tree, and HTML from fixed
//! `outerHTML` evaluation. Every form is paged as UTF-8 BYTE windows, never as UTF-16 offsets or
//! lossy byte slices. Returned markup is untrusted data. The pure paging and AX formatter functions
//! are browser-free so selector discovery and cursor boundaries can be tested without Chromium.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use super::EngineError;
use super::actionability::{InteractionFailure, selector_status_failure};

/// Default observation page width: 8192 UTF-8 bytes.
pub const DEFAULT_SNAPSHOT_MAX_BYTES: usize = 8192;

/// The three public observation grammars.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum SnapshotMode {
    /// Rendered body (or selector subtree) text.
    #[default]
    Text,
    /// Compact indented accessibility role/name/state/value tree.
    Aria,
    /// Raw document or selected-element `outerHTML`, treated strictly as untrusted markup data.
    Html,
}

impl SnapshotMode {
    /// Parse the public-door spelling without adding a second grammar at the dispatch layer.
    pub fn parse(value: &str) -> Result<Self, EngineError> {
        match value {
            "text" => Ok(Self::Text),
            "aria" => Ok(Self::Aria),
            "html" => Ok(Self::Html),
            _ => Err(EngineError::new(format!(
                "browser snapshot mode must be \"text\", \"aria\", or \"html\"; received {value:?}."
            ))),
        }
    }

    /// Stable wire spelling for later public integration.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Aria => "aria",
            Self::Html => "html",
        }
    }
}

/// Public-ready S1 arguments. `offset` and `nextOffset` are UTF-8 byte cursors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotSpec {
    /// Optional strict CSS/`>>` frame selector; `None` observes the whole document.
    pub selector: Option<String>,
    /// Text, accessibility-tree, or raw-HTML observation.
    pub mode: SnapshotMode,
    /// Maximum returned UTF-8 bytes; the default is [`DEFAULT_SNAPSHOT_MAX_BYTES`].
    pub max_bytes: usize,
    /// Starting UTF-8 byte offset; the default is zero.
    pub offset: usize,
}

impl Default for SnapshotSpec {
    fn default() -> Self {
        Self {
            selector: None,
            mode: SnapshotMode::Text,
            max_bytes: DEFAULT_SNAPSHOT_MAX_BYTES,
            offset: 0,
        }
    }
}

impl SnapshotSpec {
    /// Validate direct-call arguments before any CDP command is issued.
    pub fn validate(&self) -> Result<(), EngineError> {
        if self.max_bytes == 0 {
            return Err(EngineError::new(
                "browser snapshot maxBytes must be at least 1 UTF-8 byte.",
            ));
        }
        Ok(())
    }
}

/// One resumable observation page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotPage {
    /// Valid UTF-8 text for this page only.
    pub content: String,
    /// True exactly when unread content remains after `nextOffset`.
    pub truncated: bool,
    /// The next legal UTF-8 byte cursor; at EOF this equals the content's byte length.
    pub next_offset: usize,
}

fn align_start_forward(content: &str, offset: usize) -> usize {
    let mut start = offset;
    while start < content.len() && !content.is_char_boundary(start) {
        start += 1;
    }
    start
}

fn align_end_backward(content: &str, end: usize) -> usize {
    let mut end = end;
    while end > 0 && end < content.len() && !content.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// Page an already rendered snapshot without splitting a Unicode scalar.
///
/// A caller-supplied offset inside a code point advances forward to the next boundary. The end
/// moves backward to a boundary. If the next scalar cannot fit in `max_bytes`, the call fails
/// instead of returning an empty non-terminal page whose cursor would never advance.
///
/// # Errors
///
/// Zero `max_bytes`, an offset past EOF, or a positive width smaller than the next scalar.
pub fn page_utf8(
    content: &str,
    max_bytes: usize,
    requested_offset: usize,
) -> Result<SnapshotPage, EngineError> {
    if max_bytes == 0 {
        return Err(EngineError::new(
            "browser snapshot maxBytes must be at least 1 UTF-8 byte.",
        ));
    }
    if requested_offset > content.len() {
        return Err(EngineError::new(format!(
            "browser snapshot offset {requested_offset} is past EOF ({} UTF-8 bytes).",
            content.len()
        )));
    }

    let start = align_start_forward(content, requested_offset);
    if start == content.len() {
        return Ok(SnapshotPage {
            content: String::new(),
            truncated: false,
            next_offset: content.len(),
        });
    }

    let requested_end = start.saturating_add(max_bytes).min(content.len());
    let end = align_end_backward(content, requested_end);
    if end == start {
        let scalar_bytes = content[start..]
            .chars()
            .next()
            .map(char::len_utf8)
            .unwrap_or(0);
        return Err(EngineError::new(format!(
            "browser snapshot maxBytes {max_bytes} is too small for the next UTF-8 code point ({scalar_bytes} bytes)."
        )));
    }

    Ok(SnapshotPage {
        content: content[start..end].to_string(),
        truncated: end < content.len(),
        next_offset: end,
    })
}

/// Build the frame-aware `innerText` evaluator. Selector failures use the same strict-mode and
/// cross-origin grammar as click/type; a missing body is an honest empty observation.
#[must_use]
pub fn text_snapshot_script(selector: Option<&str>) -> String {
    let Some(selector) = selector else {
        return "(() => ({ status: 'ready', content: document.body ? document.body.innerText : '' }))()"
            .to_string();
    };

    let mut script = super::actionability::selector_resolver_prefix(selector);
    script.push_str(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return resolved;
    return { status: 'ready', content: resolved.el.innerText };
})()"#,
    );
    script
}

/// Decode one text evaluator answer, preserving strict-mode failures for the registry reshape.
pub fn parse_text_snapshot(
    value: &Value,
    selector: Option<&str>,
) -> Result<String, InteractionFailure> {
    if let Some(failure) = selector_status_failure(value, selector, "browser snapshot") {
        return Err(failure);
    }

    value
        .get("content")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            InteractionFailure::Other(EngineError::new(
                "browser snapshot returned no text content.",
            ))
        })
}

/// Practical renderer/CDP serialization ceiling measured in UTF-16 code units. This is deliberately
/// much larger than one public page: HTML remains pageable, while an oversized `outerHTML` string is
/// refused BEFORE its markup is transferred to Rust. The renderer has already allocated that full
/// string, so the 262,144-byte OUTPUT cap never claims to bound transient serialization memory.
pub const HTML_SNAPSHOT_SERIALIZATION_CHARS_MAX: usize = 4_194_304;

fn append_html_snapshot_result(script: &mut String, content_expression: &str) {
    script.push_str("    const content = ");
    script.push_str(content_expression);
    script.push_str(";\n    if (content.length > ");
    script.push_str(&HTML_SNAPSHOT_SERIALIZATION_CHARS_MAX.to_string());
    script.push_str(
        r#") {
        return { status: 'ready', contentTooLarge: true, serializationChars: content.length };
    }
    return { status: 'ready', content };
})()"#,
    );
}

/// Return raw markup through the same fixed internal evaluator/frame resolver as text. No selector
/// means `documentElement.outerHTML`; a selector naturally scopes the result to that element's
/// `outerHTML`, so the selector is never ignored. Markup remains data and is never injected as HTML.
#[must_use]
pub fn html_snapshot_script(selector: Option<&str>) -> String {
    let Some(selector) = selector else {
        let mut script = String::from("(() => {\n    const root = document.documentElement;\n");
        append_html_snapshot_result(&mut script, "root ? root.outerHTML : ''");
        return script;
    };

    let mut script = super::actionability::selector_resolver_prefix(selector);
    script.push_str(
        r#"    const resolved = resolve();
    if (resolved.status !== 'ready') return resolved;
"#,
    );
    append_html_snapshot_result(&mut script, "resolved.el.outerHTML");
    script
}

/// Decode raw HTML without interpreting it. Oversized serialization is an explicit refusal rather
/// than a silently truncated document; ordinary content continues through the shared UTF-8 pager.
pub fn parse_html_snapshot(
    value: &Value,
    selector: Option<&str>,
) -> Result<String, InteractionFailure> {
    if let Some(failure) = selector_status_failure(value, selector, "browser snapshot") {
        return Err(failure);
    }
    if value.get("contentTooLarge").and_then(Value::as_bool) == Some(true) {
        let reported = value
            .get("serializationChars")
            .and_then(Value::as_u64)
            .unwrap_or(HTML_SNAPSHOT_SERIALIZATION_CHARS_MAX as u64 + 1);
        return Err(InteractionFailure::Other(EngineError::new(format!(
            "browser snapshot HTML serialization exceeded {HTML_SNAPSHOT_SERIALIZATION_CHARS_MAX} UTF-16 code units ({reported} reported); use a narrower selector or a smaller document."
        ))));
    }

    value
        .get("content")
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| {
            InteractionFailure::Other(EngineError::new(
                "browser snapshot returned no HTML content.",
            ))
        })
}

/// Browser-independent AX node shape used by the compact formatter.
#[derive(Debug, Clone, PartialEq)]
pub struct AxSnapshotNode {
    pub id: String,
    pub parent_id: Option<String>,
    pub child_ids: Vec<String>,
    pub backend_node_id: Option<i64>,
    pub ignored: bool,
    pub role: Option<String>,
    pub name: Option<String>,
    pub value: Option<Value>,
    pub properties: Vec<(String, Value)>,
}

/// Concise DOM selector hints recovered from the corresponding DOM node.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AxSelectorHint {
    pub id: Option<String>,
    pub name: Option<String>,
}

fn quoted(value: &str) -> String {
    // Rust strings are valid UTF-8; serde_json supplies deterministic JSON/CSS-compatible quoting
    // for the ordinary identifier and name characters emitted by this compact representation.
    serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string())
}

fn css_identifier(value: &str) -> String {
    let mut output = String::new();
    for (index, character) in value.chars().enumerate() {
        let plain = character == '-'
            || character == '_'
            || character.is_alphanumeric()
            || (!character.is_ascii() && !character.is_whitespace());
        if plain && !(index == 0 && character.is_ascii_digit()) {
            output.push(character);
        } else {
            output.push_str(&format!("\\{:x} ", character as u32));
        }
    }
    output
}

fn css_string(value: &str) -> String {
    let mut output = String::from("\"");
    for character in value.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\a "),
            '\r' => output.push_str("\\d "),
            character if character.is_control() => {
                output.push_str(&format!("\\{:x} ", character as u32));
            }
            character => output.push(character),
        }
    }
    output.push('"');
    output
}

fn property<'a, 'b>(properties: &'a BTreeMap<String, &'b Value>, name: &str) -> Option<&'b Value> {
    properties.get(name).copied()
}

fn truth(properties: &BTreeMap<String, &Value>, name: &str) -> bool {
    property(properties, name)
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

fn push_boolean_state(line: &mut String, properties: &BTreeMap<String, &Value>, name: &str) {
    if truth(properties, name) {
        line.push(' ');
        line.push_str(name);
    }
}

fn push_tristate_state(
    line: &mut String,
    properties: &BTreeMap<String, &Value>,
    name: &str,
    negative: &str,
) {
    match property(properties, name) {
        Some(Value::Bool(true)) => {
            line.push(' ');
            line.push_str(name);
        }
        Some(Value::Bool(false)) => {
            line.push(' ');
            line.push_str(negative);
        }
        Some(Value::String(state)) if state == "mixed" => line.push_str(" mixed"),
        _ => {}
    }
}

fn push_number_property(line: &mut String, properties: &BTreeMap<String, &Value>, name: &str) {
    if let Some(value) = property(properties, name) {
        line.push(' ');
        line.push_str(name);
        line.push('=');
        line.push_str(&value.to_string());
    }
}

fn render_ax_node(
    nodes: &HashMap<String, &AxSnapshotNode>,
    hints: &HashMap<i64, AxSelectorHint>,
    id: &str,
    depth: usize,
    lines: &mut Vec<String>,
    visited: &mut HashSet<String>,
) {
    if !visited.insert(id.to_string()) {
        return;
    }
    let Some(node) = nodes.get(id).copied() else {
        return;
    };

    let role = node.role.as_deref().unwrap_or("generic");
    let name = node.name.clone().filter(|name| !name.is_empty());
    let properties: BTreeMap<String, &Value> = node
        .properties
        .iter()
        .map(|(name, value)| (name.clone(), value))
        .collect();
    let hint = node.backend_node_id.and_then(|backend| hints.get(&backend));
    let has_hint = hint.is_some_and(|hint| hint.id.is_some() || hint.name.is_some());
    let transparent = node.ignored
        || (matches!(role, "generic" | "none" | "presentation")
            && name.is_none()
            && node.value.is_none()
            && !has_hint);

    if transparent {
        // Ignored/generic wrappers do not consume indentation; their AX children remain discoverable.
        for child in &node.child_ids {
            render_ax_node(nodes, hints, child, depth, lines, visited);
        }
        return;
    }

    let display_role = if role == "StaticText" { "text" } else { role };
    let mut line = format!("{}{display_role}", "  ".repeat(depth));
    if let Some(name) = &name {
        line.push(' ');
        line.push_str(&quoted(name));
    }
    if role != "StaticText"
        && let Some(value) = node.value.as_ref().filter(|value| !value.is_null())
    {
        line.push_str(" value=");
        line.push_str(&value.to_string());
    }

    // State order is fixed rather than CDP property order, making snapshots deterministic.
    push_boolean_state(&mut line, &properties, "disabled");
    push_tristate_state(&mut line, &properties, "expanded", "collapsed");
    push_tristate_state(&mut line, &properties, "checked", "unchecked");
    push_tristate_state(&mut line, &properties, "selected", "unselected");
    push_tristate_state(&mut line, &properties, "pressed", "unpressed");
    for state in ["focused", "readonly", "required", "busy", "modal"] {
        push_boolean_state(&mut line, &properties, state);
    }
    push_number_property(&mut line, &properties, "level");
    push_number_property(&mut line, &properties, "valuemin");
    push_number_property(&mut line, &properties, "valuemax");
    if let Some(value) = property(&properties, "valuetext") {
        line.push_str(" valuetext=");
        line.push_str(&value.to_string());
    }

    if let Some(hint) = hint {
        if let Some(id) = &hint.id {
            line.push_str(" [#");
            line.push_str(&css_identifier(id));
            line.push(']');
        }
        if let Some(name) = &hint.name {
            line.push_str("[name=");
            line.push_str(&css_string(name));
            line.push(']');
        }
    }
    lines.push(line);

    // Widget names computed from their contents already carry the text; emitting the StaticText
    // child as well would duplicate every button/heading name in the compact tree.
    let suppress_static_text = name.is_some()
        && matches!(
            role,
            "button"
                | "heading"
                | "checkbox"
                | "radio"
                | "tab"
                | "option"
                | "link"
                | "textbox"
                | "combobox"
                | "slider"
                | "spinbutton"
                | "switch"
        );
    for child in &node.child_ids {
        let static_text_duplicate = nodes.get(child).is_some_and(|child| {
            suppress_static_text && child.role.as_deref() == Some("StaticText")
        });
        if !static_text_duplicate {
            render_ax_node(nodes, hints, child, depth + 1, lines, visited);
        }
    }
}

/// Format a CDP-derived AX forest as compact indented role/name/state/value lines.
///
/// `root_id` selects a partial-tree target. With `None`, every parentless AX root is rendered in
/// protocol order. Missing child references and cycles are skipped rather than looping forever.
///
/// # Errors
///
/// A requested partial-tree root is absent from the returned node set.
pub fn format_aria_snapshot(
    nodes: &[AxSnapshotNode],
    root_id: Option<&str>,
    hints: &HashMap<i64, AxSelectorHint>,
) -> Result<String, EngineError> {
    let by_id: HashMap<String, &AxSnapshotNode> =
        nodes.iter().map(|node| (node.id.clone(), node)).collect();
    let mut lines = Vec::new();
    let mut visited = HashSet::new();

    if let Some(root_id) = root_id {
        if !by_id.contains_key(root_id) {
            return Err(EngineError::new(
                "browser ARIA snapshot did not return the selected node.",
            ));
        }
        render_ax_node(&by_id, hints, root_id, 0, &mut lines, &mut visited);
    } else {
        for node in nodes.iter().filter(|node| node.parent_id.is_none()) {
            render_ax_node(&by_id, hints, &node.id, 0, &mut lines, &mut visited);
        }
    }

    Ok(lines.join("\n"))
}
