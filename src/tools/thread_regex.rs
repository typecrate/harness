//! W8 — the `threadRead` regex engine: the trait boundary, the `/pattern/flags` parser and the
//! `regress` implementation behind it.
//!
//! TypeScript origin: `engine/tools/runtime/threadRead.ts` `parseThreadPattern` (`:679-698`),
//! `matchingFieldsOf` (`:740-778`), `threadReadMatchBudgetError` (`:702-705`) and the
//! `MATCH_SCRIPT` realm crossing (`:709-717`). The reference runs the per-field match inside a
//! `node:vm` context with a real deadline; this crate runs it on a scoped thread answered by
//! `recv_timeout`, because the released `regress` 0.12.0 has NO budget API
//! (`find_from_budgeted` is git-master-only — the completed research report's finding).
//!
//! WHY THE TRAIT EXISTS: the research's fallback engine (`corvus-regex-ecma262`, native
//! `Duration` timeouts, young) must be swappable WITHOUT the door noticing, so `thread_read.rs`
//! talks to [`ThreadRegexEngine`] only. [`RegressEngine`] is the one implementation today.
//!
//! THE DEADLINE, stated honestly: an exhausted budget is reported as the limit-exceeded error
//! ([`match_budget_error`], the reference's own sentence), never as a silent no-match — and the
//! thread CANNOT cancel a running match, exactly like the TS `node:vm` deadline (a V8 script keeps
//! burning after its timeout fires; the abandoned match here keeps burning too, on its own
//! thread). The budget is CUMULATIVE across the whole field list, like the reference's single
//! realm crossing.
//!
//! FLAG HANDLING, the two stated divergences:
//!   * `regress`'s `Flags` parse `i m s u v`; `g`/`y`/unknown characters are ignored by the
//!     engine, where the reference's `new RegExp` REJECTS an unknown flag and HONOURS `g`'s
//!     `lastIndex` state. The which-fields-matched contract only needs FIRST-match-per-field
//!     (the reference resets `lastIndex = 0` before every `test` anyway — `:713-714`), so the
//!     tolerance is harmless for THIS door and pinned by the module's tests.
//!   * The wall-clock bound here is [`DEFAULT_MATCH_BUDGET_MS`] (2 s), where the reference's
//!     `MAX_THREAD_MATCH_MILLIS` is 30 s (`threadRead.ts:178`): the reference injects a shorter
//!     budget in tests through a seam, so does this crate (the reader takes its budget as a
//!     parameter), and a synchronous tool door should not hold a run for half a minute on a
//!     pathological pattern. A pattern-length cap ([`MAX_PATTERN_CHARS`]) is a Rust-only bound
//!     the reference does not carry — parse time sits outside the match deadline's reach.

use std::sync::Arc;
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// The pattern-length bound (characters), the Rust-only addition the header states. A
/// model-supplied pattern past it is refused inside the invalid-pattern sentence's shape, so a
/// caller reading one error class learns one thing about it.
pub const MAX_PATTERN_CHARS: usize = 4_096;

/// The default matching budget: ~2 s per read (the header's stated divergence from the
/// reference's 30 s), measured cumulatively across every field of one read.
pub const DEFAULT_MATCH_BUDGET_MS: u64 = 2_000;

/// `threadReadMatchBudgetError` (`threadRead.ts:702-705`), byte-for-byte with the budget filled
/// in. Exported so a test asserts the exact wording instead of duplicating it.
#[must_use]
pub fn match_budget_error(budget_ms: u64) -> String {
    format!(
        "threadRead \"regex\" did not finish within its {budget_ms}ms matching budget and was \
         stopped. Simplify the pattern: nested quantifiers such as \"(a+)+\" can backtrack \
         exponentially."
    )
}

/// `parseThreadPattern` (`threadRead.ts:679-698`): split a caller-supplied pattern into source +
/// flags.
///
/// Two accepted spellings: a bare source with the optional `flags` parameter, and the delimited
/// literal `/pattern/flags` a model writes from habit. The DELIMITED flags WIN when both are
/// given, so the answer never depends on an invisible merge. The delimited form is only
/// recognised when the text after the final `/` is made of regex flag characters
/// (`^[dgimsuvy]*$`), which keeps a genuine pattern that merely CONTAINS a slash working:
/// `thread/1` and even a lone `/` stay literal sources.
#[must_use]
pub fn parse_pattern(regex: &str, flags: Option<&str>) -> (String, String) {
    let supplied = flags.unwrap_or("");

    if let Some(body) = regex.strip_prefix('/') {
        // The split is at the LAST slash of the remainder (`lastIndexOf` over the original), so
        // a source whose own body contains slashes (`/a/b/i`) splits at the final one.
        if let Some(end) = body.rfind('/') {
            let tail = &body[end + 1..];

            if tail.chars().all(|character| "dgimsuvy".contains(character)) {
                return (
                    body[..end].to_owned(),
                    if tail.is_empty() {
                        supplied.to_owned()
                    } else {
                        tail.to_owned()
                    },
                );
            }
        }
    }

    (regex.to_owned(), supplied.to_owned())
}

/// The match deadline's outcome: the budget was spent before the field list settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThreadRegexTimeout;

/// One compiled pattern, as the door consumes it: first-match-per-field across a field list,
/// under a wall-clock budget.
pub trait ThreadRegexMatcher: Send + Sync {
    /// The indices of `fields` the pattern matches (FIRST match per field — the reference tests
    /// each field with `lastIndex = 0`, `threadRead.ts:713-714`), or [`ThreadRegexTimeout`] when
    /// the budget ran out. An empty field list answers an empty hit list without spending time.
    fn matched(
        &self,
        fields: &[String],
        budget: Duration,
    ) -> Result<Vec<usize>, ThreadRegexTimeout>;
}

/// The engine seam `thread_read` talks to — the swap point the header states.
pub trait ThreadRegexEngine: Send + Sync {
    /// Compile `source` under `flags`. `Err` is the parser's own message, which the door folds
    /// into its invalid-pattern sentence.
    fn compile(&self, source: &str, flags: &str) -> Result<Arc<dyn ThreadRegexMatcher>, String>;
}

/// The `regress` implementation (the dependency's own rationale lives in `Cargo.toml`).
#[derive(Debug, Default, Clone, Copy)]
pub struct RegressEngine;

impl ThreadRegexEngine for RegressEngine {
    fn compile(&self, source: &str, flags: &str) -> Result<Arc<dyn ThreadRegexMatcher>, String> {
        if source.chars().count() > MAX_PATTERN_CHARS {
            return Err(format!(
                "pattern exceeds the {MAX_PATTERN_CHARS}-character bound"
            ));
        }

        regress::Regex::with_flags(source, flags)
            .map(|regex| {
                Arc::new(RegressMatcher {
                    regex: Arc::new(regex),
                }) as Arc<dyn ThreadRegexMatcher>
            })
            .map_err(|error| error.to_string())
    }
}

struct RegressMatcher {
    // `Arc` so the spawned match thread can hold the program without a clone the compiler might
    // not have (`regress::Regex`'s `Clone` is not part of its published contract).
    regex: Arc<regress::Regex>,
}

impl ThreadRegexMatcher for RegressMatcher {
    fn matched(
        &self,
        fields: &[String],
        budget: Duration,
    ) -> Result<Vec<usize>, ThreadRegexTimeout> {
        if fields.is_empty() {
            return Ok(Vec::new());
        }

        // The reference's zero-budget rule (`threadRead.ts:760-762`): a Node timeout of 0 means
        // "no timeout", so an exhausted budget must be refused here rather than handed over.
        if budget.is_zero() {
            return Err(ThreadRegexTimeout);
        }

        let started = Instant::now();
        let (sender, receiver) = mpsc::channel();
        // The match runs on ITS OWN thread: `regress` has no cancellation, so the only honest
        // deadline is a receive timeout — the abandoned thread keeps burning (the header's stated
        // parity with the `node:vm` deadline). The fields are cloned across (the borrow cannot
        // outlive the method); the haystack is the reader's page selection, bounded, and crossed
        // once per read.
        let regex = Arc::clone(&self.regex);
        let fields = fields.to_vec();

        std::thread::spawn(move || {
            let mut hits: Vec<usize> = Vec::new();

            for (index, field) in fields.iter().enumerate() {
                if regex.find(field).is_some() {
                    hits.push(index);
                }
            }

            // A disconnected receiver means the door already gave up; the send fails quietly and
            // the thread ends. Nothing reads the result either way.
            let _ = sender.send(hits);
        });

        // The budget is CUMULATIVE from this call's start, like the reference's deadline (its own
        // clock also starts at the realm crossing, `:757` — compile time sits outside it there
        // too).
        let remaining = budget.saturating_sub(started.elapsed());

        match receiver.recv_timeout(remaining) {
            Ok(hits) => Ok(hits),
            // `Disconnected` cannot happen while the worker holds the sender; treating it as a
            // timeout is the safe direction (an honest "the budget ran out" beats a fabricated
            // hit list).
            Err(_) => Err(ThreadRegexTimeout),
        }
    }
}

/// The module's own pins (the acceptance list's regex rows), kept beside the engine so a focused
/// `cargo test` answers them without a store fixture.
#[cfg(test)]
mod tests {
    use super::*;

    fn fields(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    /// `/pattern/flags` parsing: the delimited flags win, a slash-bearing source stays literal,
    /// and the flag character class is exactly `dgimsuvy`.
    #[test]
    fn the_delimited_form_wins_and_a_bare_pattern_stays_literal() {
        assert_eq!(
            parse_pattern("thread.*", Some("i")),
            ("thread.*".to_owned(), "i".to_owned())
        );
        assert_eq!(
            parse_pattern("/thread.*/", None),
            ("thread.*".to_owned(), String::new())
        );
        assert_eq!(
            parse_pattern("/abc/g", Some("i")),
            ("abc".to_owned(), "g".to_owned()),
            "the delimited flags win over the parameter"
        );
        assert_eq!(
            parse_pattern("/a/b/i", None),
            ("a/b".to_owned(), "i".to_owned()),
            "the split is at the LAST slash"
        );
        assert_eq!(
            parse_pattern("thread/1", None),
            ("thread/1".to_owned(), String::new()),
            "a source that merely contains a slash stays literal"
        );
        assert_eq!(parse_pattern("/", None), ("/".to_owned(), String::new()));
        assert_eq!(
            parse_pattern("/abc/q", Some("i")),
            ("/abc/q".to_owned(), "i".to_owned()),
            "a tail outside the flag class is not a delimited form"
        );
    }

    /// The engine's parity proof: a lookaround pattern matches, and `i`/`m`/`s` are honoured.
    #[test]
    fn the_engine_parses_lookarounds_and_honours_its_flags() {
        let engine = RegressEngine;
        let budget = Duration::from_secs(5);

        // Lookaround: parity with the reference's ES-syntax engine.
        let compiled = engine
            .compile(r"(?<=ab)cd", "")
            .expect("a lookbehind pattern compiles");
        assert_eq!(
            compiled.matched(&fields(&["abcd", "cd", "axcd"]), budget),
            Ok(vec![0])
        );

        // `i` — case-insensitive.
        let compiled = engine.compile("abc", "i").expect("i compiles");
        assert_eq!(
            compiled.matched(&fields(&["ABC", "zzz"]), budget),
            Ok(vec![0])
        );

        // `m` — multiline anchors.
        let compiled = engine.compile("^b$", "m").expect("m compiles");
        assert_eq!(compiled.matched(&fields(&["a\nb\nc"]), budget), Ok(vec![0]));

        // `s` — dot matches newline.
        let compiled = engine.compile("a.b", "s").expect("s compiles");
        assert_eq!(compiled.matched(&fields(&["a\nb"]), budget), Ok(vec![0]));

        // A backreference: the feature the linear-time `regex` crate cannot answer at all.
        let compiled = engine.compile(r"(\w)\1", "").expect("backrefs compile");
        assert_eq!(
            compiled.matched(&fields(&["ff", "ab"]), budget),
            Ok(vec![0])
        );
    }

    /// The pathological pattern: the deadline reports the LIMIT-EXCEEDED error, not a no-match.
    /// `(a+)+b` against a run of `a`s is the reference's own exhibit's failing half
    /// (`threadRead.ts:59`: `(a+)+$` costs ~8s in V8 at 31 bytes; the NON-matching shape is the
    /// one that forces the full backtrack). Measured on regress 0.12.0: 24 `a`s cost ~15s and
    /// 32 cost minutes, so a 300ms budget times out deterministically — and the abandoned thread
    /// keeps burning exactly like the reference's `node:vm` deadline (the header's stated parity).
    #[test]
    fn a_pathological_pattern_times_out_as_limit_exceeded() {
        let engine = RegressEngine;
        let compiled = engine.compile("(a+)+b", "").expect("the pattern compiles");
        let haystacks = vec!["a".repeat(32)];

        assert_eq!(
            compiled.matched(&haystacks, Duration::from_millis(300)),
            Err(ThreadRegexTimeout),
            "an exhausted budget is the timeout, never a silent no-match"
        );

        // The zero-budget rule (`threadRead.ts:760-762`).
        assert_eq!(
            compiled.matched(&haystacks, Duration::ZERO),
            Err(ThreadRegexTimeout)
        );
    }

    /// The trait boundary: the door compiles through the trait object, so a swap touches nothing
    /// else — and one matcher serves repeated calls (the shared program, not a per-call clone).
    #[test]
    fn the_engine_sits_behind_its_trait() {
        let concrete = RegressEngine;
        let engine: &dyn ThreadRegexEngine = &concrete;
        let compiled: Arc<dyn ThreadRegexMatcher> = engine.compile("a+", "").expect("compiles");
        let haystacks = fields(&["aaa"]);

        assert_eq!(
            compiled.matched(&haystacks, Duration::from_secs(5)),
            Ok(vec![0])
        );
        assert_eq!(
            compiled.matched(&haystacks, Duration::from_secs(5)),
            Ok(vec![0])
        );
    }
}
