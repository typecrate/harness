//! General keyboard and focused typing (S3).
//!
//! `KeySpec::parse` accepts Playwright's `Control+Shift+a` spelling as well as the public
//! `{key, modifiers}` shape. `event_plan` is the pure boundary between that grammar and CDP:
//! printable keys carry `text`, control keys do not, and every keyUp carries the same per-event
//! modifier mask. No modifier is stored on the handle, so masks cannot leak into the next operation.

use super::EngineError;

/// CDP modifier bits: Alt=1, Ctrl=2, Meta=4, Shift=8.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeyModifiers {
    pub ctrl: bool,
    pub shift: bool,
    pub alt: bool,
    pub meta: bool,
}

impl KeyModifiers {
    /// Mask expected by `Input.dispatchKeyEvent` and `Input.dispatchMouseEvent`.
    #[must_use]
    pub const fn mask(self) -> i64 {
        (if self.alt { 1 } else { 0 })
            | (if self.ctrl { 2 } else { 0 })
            | (if self.meta { 4 } else { 0 })
            | (if self.shift { 8 } else { 0 })
    }

    fn parse(token: &str) -> Option<Self> {
        match token.to_ascii_lowercase().as_str() {
            "ctrl" | "control" => Some(Self {
                ctrl: true,
                ..Self::default()
            }),
            "shift" => Some(Self {
                shift: true,
                ..Self::default()
            }),
            "alt" | "option" => Some(Self {
                alt: true,
                ..Self::default()
            }),
            "meta" | "cmd" | "command" | "win" | "windows" => Some(Self {
                meta: true,
                ..Self::default()
            }),
            _ => None,
        }
    }

    fn combine(self, other: Self) -> Self {
        Self {
            ctrl: self.ctrl || other.ctrl,
            shift: self.shift || other.shift,
            alt: self.alt || other.alt,
            meta: self.meta || other.meta,
        }
    }
}

/// One general key request; `key` may also contain Playwright's `+`-separated modifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeySpec {
    pub key: String,
    pub modifiers: KeyModifiers,
}

impl KeySpec {
    /// Parse `Escape`, `Enter`, `Tab`, `ArrowDown`, `F5`, `a`, `Control+Shift+a`, etc.
    ///
    /// # Errors
    ///
    /// Unknown modifier tokens, empty keys, unknown multi-character key names, and unsupported
    /// function keys outside F1..F12.
    pub fn parse(input: &str) -> Result<Self, EngineError> {
        if input.is_empty() {
            return Err(EngineError::new(
                "browser key must be a non-empty Playwright key name.",
            ));
        }

        let mut parts: Vec<&str> = input.split('+').collect();
        let last = parts.pop().unwrap_or_default();
        let key = if last.is_empty() { "+" } else { last };
        // In `Control++`, the penultimate empty field belongs to the literal '+' key, not to a
        // modifier list. A lone '+' follows the same path with no modifiers.
        if last.is_empty() && parts.last() == Some(&"") {
            let _ = parts.pop();
        }

        let mut modifiers = KeyModifiers::default();
        for part in parts {
            let parsed = KeyModifiers::parse(part).ok_or_else(|| {
                EngineError::new(format!(
                    "browser key has unknown modifier {part:?}; use ctrl, shift, alt, or meta."
                ))
            })?;
            modifiers = modifiers.combine(parsed);
        }

        let spec = Self {
            key: key.to_string(),
            modifiers,
        };
        // Validate now, before a caller can accidentally issue a partial key sequence.
        let _ = spec.definition()?;
        Ok(spec)
    }

    fn definition(&self) -> Result<KeyDefinition, EngineError> {
        KeyDefinition::parse(&self.key)
    }

    /// Build the exact CDP-independent keydown/keyUp event plan.
    pub fn event_plan(&self) -> Result<KeyEventPlan, EngineError> {
        let definition = self.definition()?;
        let own_modifier = definition
            .modifier
            .map(KeyModifiers::from_bit)
            .unwrap_or_default();
        let modifiers = self.modifiers.combine(own_modifier);
        let shifted = shift_key(definition.key.clone(), self.modifiers.shift);
        let text = definition.text(&shifted, modifiers);
        let kind = if text.is_some() {
            KeyEventKind::KeyDown
        } else {
            KeyEventKind::RawKeyDown
        };

        let down = KeyEvent {
            kind,
            key: shifted.clone(),
            code: definition.code,
            text,
            modifiers: modifiers.mask(),
            windows_virtual_key_code: definition.windows_virtual_key_code,
            native_virtual_key_code: definition.windows_virtual_key_code,
        };
        // A physical modifier key releases its own bit on keyUp. Combined modifiers remain in the
        // per-event mask for the paired printable key; no handle-global modifier state exists.
        let own_bit = i64::from(definition.modifier.unwrap_or(0));
        let up = KeyEvent {
            kind: KeyEventKind::KeyUp,
            key: shifted,
            code: down.code.clone(),
            text: None,
            modifiers: down.modifiers & !own_bit,
            windows_virtual_key_code: down.windows_virtual_key_code,
            native_virtual_key_code: down.native_virtual_key_code,
        };

        Ok(KeyEventPlan {
            events: vec![down, up],
        })
    }
}

impl KeyModifiers {
    fn from_bit(bit: u8) -> Self {
        match bit {
            1 => Self {
                alt: true,
                ..Self::default()
            },
            2 => Self {
                ctrl: true,
                ..Self::default()
            },
            4 => Self {
                meta: true,
                ..Self::default()
            },
            8 => Self {
                shift: true,
                ..Self::default()
            },
            _ => Self::default(),
        }
    }
}

/// Focused typing request. `selector: None` types into the element that already has focus and
/// never moves focus or scroll; `Some` preserves the existing explicit D1/frame behavior.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypeTextSpec {
    pub selector: Option<String>,
    pub text: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyEventKind {
    KeyDown,
    RawKeyDown,
    KeyUp,
}

/// CDP-independent key event. `text: None` is load-bearing for arrows, Tab, Escape and function
/// keys: sending text on those events would incorrectly insert characters into the focused field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyEvent {
    pub kind: KeyEventKind,
    pub key: String,
    pub code: String,
    pub text: Option<String>,
    pub modifiers: i64,
    pub windows_virtual_key_code: i64,
    pub native_virtual_key_code: i64,
}

/// Ordered keydown/keyUp pair (or several pairs for sequential text).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KeyEventPlan {
    pub events: Vec<KeyEvent>,
}

#[derive(Debug, Clone)]
struct KeyDefinition {
    key: String,
    code: String,
    windows_virtual_key_code: i64,
    modifier: Option<u8>,
    named_text: Option<NamedText>,
    printable: bool,
}

#[derive(Debug, Clone, Copy)]
enum NamedText {
    Enter,
    Space,
}

impl KeyDefinition {
    fn parse(input: &str) -> Result<Self, EngineError> {
        let named = match input {
            "Backspace" => Some(("Backspace", 8)),
            "Tab" => Some(("Tab", 9)),
            "Enter" => Some(("Enter", 13)),
            "Shift" => Some(("Shift", 16)),
            "Control" => Some(("Control", 17)),
            "Alt" => Some(("Alt", 18)),
            "Meta" | "OS" => Some(("Meta", 91)),
            "Escape" => Some(("Escape", 27)),
            "Space" | "Spacebar" => Some((" ", 32)),
            "PageUp" => Some(("PageUp", 33)),
            "PageDown" => Some(("PageDown", 34)),
            "End" => Some(("End", 35)),
            "Home" => Some(("Home", 36)),
            "ArrowLeft" => Some(("ArrowLeft", 37)),
            "ArrowUp" => Some(("ArrowUp", 38)),
            "ArrowRight" => Some(("ArrowRight", 39)),
            "ArrowDown" => Some(("ArrowDown", 40)),
            "Insert" => Some(("Insert", 45)),
            "Delete" => Some(("Delete", 46)),
            _ => None,
        };

        if let Some((key, virtual_key)) = named {
            let code = if key == " " { "Space" } else { key }.to_string();
            let modifier = match key {
                "Shift" => Some(8),
                "Control" => Some(2),
                "Alt" => Some(1),
                "Meta" => Some(4),
                _ => None,
            };
            let named_text = match key {
                "Enter" => Some(NamedText::Enter),
                " " => Some(NamedText::Space),
                _ => None,
            };
            return Ok(Self {
                key: key.to_string(),
                code,
                windows_virtual_key_code: virtual_key,
                modifier,
                named_text,
                printable: named_text.is_some(),
            });
        }

        if let Some(function) = input
            .strip_prefix('F')
            .and_then(|number| number.parse::<u8>().ok())
            .filter(|number| (1..=12).contains(number))
            && input == format!("F{function}")
        {
            return Ok(Self {
                key: input.to_string(),
                code: input.to_string(),
                windows_virtual_key_code: i64::from(111 + function),
                modifier: None,
                named_text: None,
                printable: false,
            });
        }

        let mut characters = input.chars();
        let Some(character) = characters.next() else {
            return Err(EngineError::new("browser key must not be empty."));
        };
        if characters.next().is_some() {
            return Err(EngineError::new(format!(
                "browser key {input:?} is not a Playwright key name or one printable character."
            )));
        }
        if character.is_control() {
            return Err(EngineError::new(format!(
                "browser key contains unsupported control character U+{:04X}.",
                character as u32
            )));
        }

        let (code, virtual_key) = if character.is_ascii_alphabetic() {
            (
                format!("Key{}", character.to_ascii_uppercase()),
                i64::from(character.to_ascii_uppercase() as u8),
            )
        } else if character.is_ascii_digit() {
            (format!("Digit{character}"), i64::from(character as u8))
        } else {
            (String::new(), 0)
        };

        Ok(Self {
            key: character.to_string(),
            code,
            windows_virtual_key_code: virtual_key,
            modifier: None,
            named_text: None,
            printable: true,
        })
    }

    fn text(&self, key: &str, modifiers: KeyModifiers) -> Option<String> {
        if modifiers.ctrl || modifiers.alt || modifiers.meta {
            return None;
        }
        match self.named_text {
            Some(NamedText::Enter) => Some("\r".to_string()),
            Some(NamedText::Space) => Some(" ".to_string()),
            None if self.printable => Some(key.to_string()),
            None => None,
        }
    }
}

/// US-keyboard shift mapping for the printable ASCII keys Playwright callers commonly use. The
/// explicit `key` remains authoritative for non-ASCII text and for keys supplied already shifted.
fn shift_key(key: String, shift: bool) -> String {
    if !shift {
        return key;
    }
    let mut characters = key.chars();
    let Some(character) = characters.next() else {
        return key;
    };
    if characters.next().is_some() || !character.is_ascii() {
        return key;
    }
    let shifted = match character {
        'a'..='z' => character.to_ascii_uppercase(),
        'A'..='Z' => character,
        '0' => ')',
        '1' => '!',
        '2' => '@',
        '3' => '#',
        '4' => '$',
        '5' => '%',
        '6' => '^',
        '7' => '&',
        '8' => '*',
        '9' => '(',
        '`' => '~',
        '-' => '_',
        '=' => '+',
        '[' => '{',
        ']' => '}',
        '\\' => '|',
        ';' => ':',
        '\'' => '"',
        ',' => '<',
        '.' => '>',
        '/' => '?',
        other => other,
    };
    shifted.to_string()
}

/// Build sequential text events. Newline, tab, Backspace and Escape use their control-key plans;
/// every other Unicode scalar is sent as text on keydown and omitted on keyup.
pub fn text_event_plan(text: &str) -> Result<KeyEventPlan, EngineError> {
    let mut events = Vec::new();
    for character in text.chars() {
        let key = match character {
            '\n' | '\r' => "Enter".to_string(),
            '\t' => "Tab".to_string(),
            '\u{8}' => "Backspace".to_string(),
            '\u{1b}' => "Escape".to_string(),
            character if character.is_control() => {
                return Err(EngineError::new(format!(
                    "browser text contains unsupported control character U+{:04X}.",
                    character as u32
                )));
            }
            character => character.to_string(),
        };
        let plan = KeySpec {
            key,
            modifiers: KeyModifiers::default(),
        }
        .event_plan()?;
        events.extend(plan.events);
    }
    Ok(KeyEventPlan { events })
}
