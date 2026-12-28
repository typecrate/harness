//! Server configuration: provider settings + deployment runtime, and their rules.
//!
//! TypeScript origin: `packages/underload/harness/src/server/config.ts` (T28/R3/D4), plus the
//! `PATCH /config` credential semantics of `src/server/api.ts:1338-1461`.
//!
//! CREDENTIAL RULE (`config.ts:7-13`, the reason a settings merge is not a plain spread): the
//! server's configured key belongs to ONE provider - the origin and base path of the configured
//! base URL. A client may point a model listing or a session at any base URL it likes, but an
//! omitted/blank key then means "no key", NEVER "use the server key". Without this rule a foreign
//! base URL plus a blank key would send the server's credential to a host of the caller's
//! choosing.
//!
//! A bad runtime value is a DEPLOYMENT error (`config.ts:95-103`): it must abort startup with
//! the variable name and the accepted range rather than degrade into an inline server nobody
//! asked for. The Rust port surfaces it as the 400 the API layer can print, because in Rust the
//! same loader also backs a `PATCH`-style settings review, and `ApiError` is this crate's one
//! refusal type. `numberEnsures`-style coercion is deliberately NOT used: it maps a typo
//! (`HARNESS_WORKER_IDLE_MS=12s`) to 0, which would silently change a deployment's behaviour
//! (`config.ts:202-207`).
//!
//! THE API KEY IS NEVER SERIALIZED into any config document (this crate has no document that
//! carries it), which is what `persistence.ts` calls "the key is never persisted".

use std::collections::BTreeMap;

use regex::Regex;

use crate::contract::{
    ProviderDefaults, RunnerSettingsInput, RuntimeSettings, require_known_fields,
};
use crate::error::ApiError;
use crate::origin::{ParsedUrl, parse_url};

/// Safe default, kept deliberately (`config.ts:105-106`): today's behaviour, so no existing host
/// changes shape by upgrading.
pub const DEFAULT_BASE_URL: &str = "http://localhost:8800/providers/private/v1";
/// The default model (`config.ts:105-111`).
///
/// The LOCAL basalt model, which is the id the private provider at [`DEFAULT_BASE_URL`] actually
/// serves for it: that provider's `/models` catalogue lists `local/basalt`, a hosted
/// `merge/ds4-flash` request costs money, and a `localhost/basalt` request 404s. Every live preset
/// agent with no per-agent override resolves to this id, so the UI's agent deck shows it on every
/// tile. It is also the target a `PATCH /config` with `"model": null` restores, in both the
/// standalone route and [`apply_config_patch`].
pub const DEFAULT_MODEL: &str = "local/basalt";

/// How a session's logical threads get CPU (`config.ts:42`, `:113`). `worker` is a promise, not
/// a hint: a session whose harness cannot be rebuilt from durable data is REJECTED rather than
/// quietly executed inline.
///
/// THIS BUILD PARSES `worker` AND REFUSES IT. The loader ports TS verbatim and also backs
/// `GET /config`, which must keep reporting what the deployment asked for; the support statement
/// lives in `runtime::validate_supported_execution` / `runtime::SUPPORTED_EXECUTION_MODE`, which
/// refuses to construct a runtime on anything but `inline` (`knowledge.md` "T9").
pub const DEFAULT_THREAD_EXECUTION: &str = "inline";
/// How the durable writes get their CPU (`config.ts:60`, `:119`). Independent of
/// `thread_execution`: one lane worker isolates a turn's CPU, this one isolates the
/// checkpoint/journal syscalls, and a deployment may want either, both, or neither.
///
/// TS accepts exactly `inline` | `worker` (`parseIoExecutionMode` REUSES
/// `parseThreadExecutionMode`, `config.ts:249-250`); there is no `off` spelling.
pub const DEFAULT_IO_EXECUTION: &str = "inline";
/// The two accepted SPELLINGS for both execution knobs (`config.ts:237`). Accepted by the parser is
/// not the same as provided by this build: `runtime::SUPPORTED_EXECUTION_MODE` is `inline`, and the
/// runtime-support gate refuses every other value (`knowledge.md` "T9").
pub const EXECUTION_MODES: [&str; 2] = ["inline", "worker"];

/// Reclaim a lane worker after this much idle time; 0 keeps it alive until the session goes
/// (`config.ts:69-71`, default `:131`).
pub const DEFAULT_WORKER_IDLE_MS: u64 = 120_000;
/// Bounds exist so one typo cannot park every lane behind a 40-second handshake or fork 400
/// harness replicas. They are limits, not tuning advice (`config.ts:121-126`).
pub const WORKER_IDLE_MS_MAX: u64 = 3_600_000;
/// Upper bound on concurrently live lane workers per store; each worker owns a full harness
/// replica, so this is the memory guard (`config.ts:73-75`, default `:132`, max `:124`).
pub const DEFAULT_MAX_LANE_WORKERS: u32 = 16;
/// Same, the maximum.
pub const MAX_LANE_WORKERS_LIMIT: u32 = 64;
/// Upper bound on the hello handshake (import + build + capability report)
/// (`config.ts:76-77`, defaults `:125-126`, `:133`).
pub const DEFAULT_WORKER_HANDSHAKE_MS: u64 = 60_000;
/// Handshake floor.
pub const WORKER_HANDSHAKE_MS_MIN: u64 = 1_000;
/// Handshake ceiling.
pub const WORKER_HANDSHAKE_MS_MAX: u64 = 600_000;

/// Retries AFTER the initial attempt (`core/agent.ts:175`): one initial attempt plus TEN retries.
pub const DEFAULT_MAX_RETRIES: u32 = 10;
/// Base of the doubling backoff (`core/agent.ts:176`): waits of `1000 * 2 ** n` ms.
pub const DEFAULT_RETRY_DELAY_MS: u64 = 1_000;
/// No provider request timeout by default, because the TS transport sets none
/// (`transport/openai.ts` contains no timeout/abort of its own); `0` means "none".
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 0;

/// The largest accepted retry count (a Rust-side bound, so a typo cannot make a request
/// effectively infinite).
pub const MAX_RETRIES_LIMIT: u32 = 100;
/// The largest accepted backoff base.
pub const RETRY_DELAY_MS_MAX: u64 = 600_000;
/// The largest accepted request timeout.
pub const REQUEST_TIMEOUT_MS_MAX: u64 = 3_600_000;

/// Loopback host callback configuration. The URL enables the native remote bridge; an explicit
/// non-empty bearer token is required and the timeout is always bounded.
pub const REMOTE_CALLBACK_URL_ENV: &str = "HARNESS_REMOTE_CALLBACK_URL";
pub const REMOTE_CALLBACK_TOKEN_ENV: &str = "HARNESS_REMOTE_CALLBACK_TOKEN";
pub const REMOTE_CALLBACK_TIMEOUT_ENV: &str = "HARNESS_REMOTE_CALLBACK_TIMEOUT_MS";
pub const DEFAULT_REMOTE_CALLBACK_TIMEOUT_MS: u64 = 30_000;
pub const REMOTE_CALLBACK_TIMEOUT_MS_MAX: u64 = 300_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteCallbackConfig {
    pub url: String,
    pub token: Option<String>,
    pub timeout_ms: u64,
}

impl RemoteCallbackConfig {
    /// Validates the security boundary shared by environment loading and every reusable callback
    /// client. Only literal loopback IPs and the reserved `localhost` name are accepted; redirects
    /// are disabled by the transport rather than re-resolved here.
    pub fn validate(&self) -> Result<(), String> {
        let parsed = reqwest::Url::parse(&self.url)
            .map_err(|_| "Remote callback URL must be an absolute http or https URL.".to_owned())?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err("Remote callback URL must be an absolute http or https URL.".to_owned());
        }

        let host = parsed.host_str().unwrap_or_default();
        let loopback = host.parse::<std::net::IpAddr>().is_ok_and(|ip| {
            if ip.is_loopback() {
                return true;
            }
            match ip {
                std::net::IpAddr::V6(ip) => ip.to_ipv4().is_some_and(|mapped| mapped.is_loopback()),
                std::net::IpAddr::V4(_) => false,
            }
        }) || host.eq_ignore_ascii_case("localhost")
            || host.to_ascii_lowercase().ends_with(".localhost");
        if !loopback {
            return Err(format!(
                "Remote callback URL host \"{host}\" is not loopback; only loopback IP addresses and localhost are allowed."
            ));
        }

        if self
            .token
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
        {
            return Err(format!(
                "{REMOTE_CALLBACK_TOKEN_ENV} must be a non-empty bearer token when {REMOTE_CALLBACK_URL_ENV} is configured."
            ));
        }
        if self.timeout_ms == 0 || self.timeout_ms > REMOTE_CALLBACK_TIMEOUT_MS_MAX {
            return Err(format!(
                "{REMOTE_CALLBACK_TIMEOUT_ENV} must be between 1 and {REMOTE_CALLBACK_TIMEOUT_MS_MAX} ms."
            ));
        }
        Ok(())
    }
}

/// The provider settings a session runs with (`harnesses/types` `RunnerSettings`): the trio the
/// credential rule scopes together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessRuntimeSettings {
    pub base_url: String,
    pub api_key: String,
    pub model: String,
}

/// Everything the process was started with: provider defaults plus the deployment runtime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    /// Effective provider endpoint.
    pub base_url: String,
    /// The process credential. Never serialized into a document, never advertised to a client.
    pub api_key: String,
    /// Effective model id.
    pub model: String,
    /// Model-request retries after the initial attempt (`core/agent.ts:175`).
    pub max_retries: u32,
    /// Backoff base for the doubling retry sequence (`core/agent.ts:176`).
    pub retry_delay_ms: u64,
    /// Per-request timeout; `0` = none (`DEFAULT_REQUEST_TIMEOUT_MS`).
    pub request_timeout_ms: u64,
    /// Explicit native remote tool/plugin callback bridge. `None` preserves the original server.
    pub remote_callback: Option<RemoteCallbackConfig>,
    /// `inline` | `worker` (`config.ts:42`).
    pub thread_execution: String,
    /// `inline` | `worker` (`config.ts:60`).
    pub io_execution: String,
    /// Lane-worker reclaim interval, `0..=WORKER_IDLE_MS_MAX`.
    pub worker_idle_ms: u64,
    /// Concurrent lane-worker ceiling, `1..=MAX_LANE_WORKERS_LIMIT`.
    pub max_lane_workers: u32,
    /// Handshake budget, `WORKER_HANDSHAKE_MS_MIN..=WORKER_HANDSHAKE_MS_MAX`.
    pub worker_handshake_ms: u64,
    /// Explicit path to the built lane worker entry; `None` means "the host resolves it"
    /// (`config.ts:78-80`).
    pub worker_entry: Option<String>,
    /// Explicit path to the built IO worker entry (`config.ts:81-86`).
    pub io_worker_entry: Option<String>,
}

impl ServerConfig {
    /// The provider trio this deployment runs with, i.e. TS `ServerConfiguration.settings`.
    #[must_use]
    pub fn settings(&self) -> HarnessRuntimeSettings {
        HarnessRuntimeSettings {
            base_url: self.base_url.clone(),
            api_key: self.api_key.clone(),
            model: self.model.clone(),
        }
    }
}

/// The configuration of a process with an EMPTY environment: `config.ts:119-133`'s defaults, which is
/// byte-for-byte what `load_server_config(&{})` produces without validating anything.
///
/// A host that owns only the provider trio — a bare `Store::open`, a test, an embedder — takes every
/// runtime knob from here, so `runtime_execution` never depends on an environment read happening
/// inside a request (`knowledge.md` T3's "runtime_snapshot" simplification, now a named default).
impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_owned(),
            api_key: String::new(),
            model: DEFAULT_MODEL.to_owned(),
            max_retries: DEFAULT_MAX_RETRIES,
            retry_delay_ms: DEFAULT_RETRY_DELAY_MS,
            request_timeout_ms: DEFAULT_REQUEST_TIMEOUT_MS,
            remote_callback: None,
            thread_execution: DEFAULT_THREAD_EXECUTION.to_owned(),
            io_execution: DEFAULT_IO_EXECUTION.to_owned(),
            worker_idle_ms: DEFAULT_WORKER_IDLE_MS,
            max_lane_workers: DEFAULT_MAX_LANE_WORKERS,
            worker_handshake_ms: DEFAULT_WORKER_HANDSHAKE_MS,
            worker_entry: None,
            io_worker_entry: None,
        }
    }
}

/// Reads the configuration from an environment map (`config.ts:367-381` +
/// `loadRuntimeConfiguration`, `:253-294`).
///
/// Idempotent and side-effect free: the map is passed in rather than read from the process, so
/// a caller (or a test) controls exactly which values are in force; `crate::environment`'s
/// [`crate::environment::harness_runtime_env`] is what produces the real one.
///
/// EVERY problem is collected and reported in one refusal, because a deployment that sets three
/// bad variables should fix them in one pass instead of one per restart.
///
/// # Errors
///
/// [`ApiError::bad_request`] prefixed `Invalid runtime settings: ` and listing each issue, when
/// any provider or runtime value is unusable.
pub fn load_server_config(env: &BTreeMap<String, String>) -> Result<ServerConfig, ApiError> {
    let mut issues: Vec<String> = Vec::new();

    // `||` semantics (`config.ts:368`, `:370`): a blank or whitespace-only variable falls back to
    // the default, so a blank `HARNESS_BASE_URL` is "not configured", never "configured empty".
    let base_url = trimmed_or(env, "HARNESS_BASE_URL", DEFAULT_BASE_URL);
    // `??` semantics (`config.ts:369`): an explicitly EMPTY `HARNESS_API_KEY` is still "present",
    // so it suppresses the `OPENAI_API_KEY` fallback. That distinction is the whole point of the
    // credential rule, so it is preserved with `get`, not with a truthiness test.
    let api_key = env
        .get("HARNESS_API_KEY")
        .or_else(|| env.get("OPENAI_API_KEY"))
        .cloned()
        .unwrap_or_default();
    let model = trimmed_or(env, "HARNESS_MODEL", DEFAULT_MODEL);

    validate_provider(&base_url, &model, &mut issues);

    let thread_execution = parse_execution_mode(
        env.get("HARNESS_THREAD_EXECUTION"),
        "HARNESS_THREAD_EXECUTION",
        DEFAULT_THREAD_EXECUTION,
        &mut issues,
    );
    let io_execution = parse_execution_mode(
        env.get("HARNESS_IO_EXECUTION"),
        "HARNESS_IO_EXECUTION",
        DEFAULT_IO_EXECUTION,
        &mut issues,
    );

    let worker_idle_ms = integer_within(
        env.get("HARNESS_WORKER_IDLE_MS"),
        "HARNESS_WORKER_IDLE_MS",
        0,
        WORKER_IDLE_MS_MAX,
        DEFAULT_WORKER_IDLE_MS,
        &mut issues,
    );
    let max_lane_workers = integer_within(
        env.get("HARNESS_MAX_LANE_WORKERS"),
        "HARNESS_MAX_LANE_WORKERS",
        1,
        u64::from(MAX_LANE_WORKERS_LIMIT),
        u64::from(DEFAULT_MAX_LANE_WORKERS),
        &mut issues,
    ) as u32;
    let worker_handshake_ms = integer_within(
        env.get("HARNESS_WORKER_HANDSHAKE_MS"),
        "HARNESS_WORKER_HANDSHAKE_MS",
        WORKER_HANDSHAKE_MS_MIN,
        WORKER_HANDSHAKE_MS_MAX,
        DEFAULT_WORKER_HANDSHAKE_MS,
        &mut issues,
    );

    // Transport bounds (Rust-side: the TS retry policy is an AGENT option, not an env var, and
    // the TS transport sets no timeout at all).
    let max_retries = integer_within(
        env.get("HARNESS_MAX_RETRIES"),
        "HARNESS_MAX_RETRIES",
        0,
        u64::from(MAX_RETRIES_LIMIT),
        u64::from(DEFAULT_MAX_RETRIES),
        &mut issues,
    ) as u32;
    let retry_delay_ms = integer_within(
        env.get("HARNESS_RETRY_DELAY_MS"),
        "HARNESS_RETRY_DELAY_MS",
        0,
        RETRY_DELAY_MS_MAX,
        DEFAULT_RETRY_DELAY_MS,
        &mut issues,
    );
    let request_timeout_ms = integer_within(
        env.get("HARNESS_REQUEST_TIMEOUT_MS"),
        "HARNESS_REQUEST_TIMEOUT_MS",
        0,
        REQUEST_TIMEOUT_MS_MAX,
        DEFAULT_REQUEST_TIMEOUT_MS,
        &mut issues,
    );

    // The remote bridge is opt-in. A blank URL is the same as an absent one; a configured URL must
    // be absolute HTTP(S), and its callback budget is always finite so Critic cannot hang forever.
    let remote_url = non_empty_trimmed(env.get(REMOTE_CALLBACK_URL_ENV));
    let remote_callback = remote_url.map(|url| {
        let token = non_empty_trimmed(env.get(REMOTE_CALLBACK_TOKEN_ENV));
        let timeout_ms = integer_within(
            env.get(REMOTE_CALLBACK_TIMEOUT_ENV),
            REMOTE_CALLBACK_TIMEOUT_ENV,
            1,
            REMOTE_CALLBACK_TIMEOUT_MS_MAX,
            DEFAULT_REMOTE_CALLBACK_TIMEOUT_MS,
            &mut issues,
        );
        let callback = RemoteCallbackConfig {
            url,
            token,
            timeout_ms,
        };
        if let Err(issue) = callback.validate() {
            issues.push(issue);
        }
        callback
    });

    // A blank override means "not set", exactly like an absent variable: the host then resolves
    // the shipped bundle, which is the value that survives a rebuild (`config.ts:276-283`).
    let worker_entry = non_empty_trimmed(env.get("HARNESS_WORKER_ENTRY"));
    let io_worker_entry = non_empty_trimmed(env.get("HARNESS_IO_WORKER_ENTRY"));

    if !issues.is_empty() {
        return Err(ApiError::bad_request(format_server_runtime_issues(&issues)));
    }

    Ok(ServerConfig {
        base_url,
        api_key,
        model,
        max_retries,
        retry_delay_ms,
        request_timeout_ms,
        remote_callback,
        thread_execution,
        io_execution,
        worker_idle_ms,
        max_lane_workers,
        worker_handshake_ms,
        worker_entry,
        io_worker_entry,
    })
}

/// The one message prefix the deployment reports bad configuration under.
pub const RUNTIME_ISSUE_PREFIX: &str = "Invalid runtime settings: ";

/// Joins the collected issues the way a deployment operator needs to read them: the shared
/// prefix, then each issue naming its variable and its accepted range, separated by `; `.
///
/// (The TS original raises one `ServerRuntimeError` per problem from
/// `config.ts:221`/`:241`; this is the aggregated form the Rust port uses so one start reports
/// every mistake.)
#[must_use]
pub fn format_server_runtime_issues(issues: &[String]) -> String {
    let mut message = String::from(RUNTIME_ISSUE_PREFIX);

    message.push_str(&issues.join("; "));

    message
}

/// Validates the provider trio, appending every problem instead of stopping at the first.
///
/// Rules, in TS order MINUS the retired length caps (`MAX_BASE_URL_LENGTH` /
/// `MAX_MODEL_LENGTH` were removed by the unrestricted-admission wave): non-empty
/// (`api.ts:1420-1422`), absolute http(s) (`transport/models.ts:99-127`), non-empty model.
/// A base URL or model of any length is admitted when it is a valid value.
fn validate_provider(base_url: &str, model: &str, issues: &mut Vec<String>) {
    if base_url.trim().is_empty() {
        issues.push("A provider base URL cannot be empty.".to_string());
    } else {
        match parse_url(base_url.trim()) {
            None => issues.push(format!("\"{}\" is not an absolute URL.", base_url.trim())),
            Some(url) if !(url.is_http() || url.is_https()) => {
                issues.push(format!("\"{}\" must use http or https.", display_url(&url)));
            }
            _ => {}
        }
    }

    if model.trim().is_empty() {
        issues.push("A model name cannot be empty.".to_string());
    }
}

/// A URL safe to quote in an error: no userinfo, no query string, no fragment - defence in depth
/// against a base URL that embeds credentials (`transport/models.ts:94-97`).
fn display_url(url: &ParsedUrl) -> String {
    format!("{}://{}", url.scheme, url.host)
}

/// `env[key].trim()`, or `default` when the variable is absent or blank (`config.ts:368`, `:370`).
fn trimmed_or(env: &BTreeMap<String, String>, key: &str, default: &str) -> String {
    let value = env.get(key).map(String::as_str).unwrap_or("").trim();

    if value.is_empty() {
        return default.to_string();
    }

    value.to_string()
}

/// A trimmed value, `None` when blank: a blank override is treated exactly like an absent one
/// (`config.ts:276-292`).
fn non_empty_trimmed(value: Option<&String>) -> Option<String> {
    value
        .map(|raw| raw.trim().to_string())
        .filter(|trimmed| !trimmed.is_empty())
}

/// `integerWithin` (`config.ts:209-231`): validate, never coerce.
///
/// Digits only - no sign, no exponent, no trailing text - so `1_000` and `1e3` are refused
/// rather than guessed at, and an out-of-range value is refused with the variable name and the
/// accepted bounds.
fn integer_within(
    raw: Option<&String>,
    variable: &str,
    minimum: u64,
    maximum: u64,
    default: u64,
    issues: &mut Vec<String>,
) -> u64 {
    let range_error = || format!("{variable} must be an integer between {minimum} and {maximum}.");

    let Some(value) = raw.map(|raw| raw.trim()) else {
        return default;
    };

    // An empty variable is "not supplied" (`config.ts:215`).
    if value.is_empty() {
        return default;
    }

    // Digits only, the same `/^\d+$/` the TS validator applies (`config.ts:220`): `[0-9]`
    // because JS `\d` is ASCII-only, and Rust's `\d` is not.
    if !is_digits_only(value) {
        issues.push(range_error());

        return default;
    }

    let Ok(parsed) = value.parse::<u64>() else {
        issues.push(range_error());

        return default;
    };

    // `Number.isSafeInteger` is the TS guard against a 19-digit overflow; a value that parsed
    // into a `u64` but exceeds the range is the same refusal.
    if !(minimum..=maximum).contains(&parsed) {
        issues.push(range_error());

        return default;
    }

    parsed
}

/// `parseThreadExecutionMode` (`config.ts:233-244`), shared with `ioExecution` exactly as
/// `parseIoExecutionMode` shares it (`:249-250`).
///
/// The error names the wrong value AND both accepted spellings: an operator who typed `threads`
/// or `workr` should not have to read the source.
fn parse_execution_mode(
    raw: Option<&String>,
    variable: &str,
    default: &str,
    issues: &mut Vec<String>,
) -> String {
    let Some(raw_value) = raw else {
        return default.to_string();
    };

    let trimmed = raw_value.trim().to_lowercase();
    if trimmed.is_empty() {
        return default.to_string();
    }

    if EXECUTION_MODES.contains(&trimmed.as_str()) {
        return trimmed;
    }

    // TS prints `JSON.stringify(raw)`; `{:?}` on a `&str` is the same quoted form for the
    // values an operator can actually type into a variable.
    issues.push(format!(
        "{variable} must be \"inline\" or \"worker\"; received {raw_value:?}."
    ));

    default.to_string()
}

// ---------------------------------------------------------------------------
// The credential rule
// ---------------------------------------------------------------------------

/// Canonical comparison form for a provider URL: scheme + host + base path, with trailing
/// slashes removed (`config.ts:176-187`).
///
/// Query and hash are KEPT on purpose - a client that appends `?redirect=...` to the configured
/// base URL is not asking for the same provider endpoint, so it must not receive the configured
/// key. The parser also lowercases the host and normalizes a default port, which is why
/// `http://Provider.test:80/v1/` and `http://provider.test/v1` compare equal. A value the parser
/// rejects falls back to trimmed, slash-normalized text, so the comparison never throws.
#[must_use]
pub fn normalize_provider_url(value: &str) -> String {
    let trimmed = value.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }

    match parse_url(trimmed) {
        Some(url) => format!(
            "{}//{}{}{}{}",
            url.scheme,
            url.host,
            url.pathname.trim_end_matches('/'),
            url.search,
            url.hash
        ),
        None => trimmed.to_string(),
    }
}

/// True when both values describe the same provider endpoint (`config.ts:191-196`).
///
/// An empty base URL never matches: "no provider configured" is not a provider.
#[must_use]
pub fn is_same_provider(left: &str, right: &str) -> bool {
    let a = normalize_provider_url(left);
    let b = normalize_provider_url(right);

    !a.is_empty() && a == b
}

/// `mergeSettings` (`config.ts:408-449`): merge a client's per-session settings over the server
/// defaults.
///
/// Key resolution, in the TS order:
///   1. an explicit non-blank client key is used as given (trimmed);
///   2. otherwise the server key is used ONLY when the effective base URL is the provider the
///      key belongs to (`is_same_provider` against `defaults.base_url`);
///   3. otherwise the key is empty - the request goes out unauthenticated.
///
/// `base_url: ""` is kept as empty, which is how a live preset reports that it needs one;
/// `model: ""` falls back to the server model, like before.
///
/// # Errors
///
/// [`ApiError::bad_request`] only for the shape rules this function can still reach; the retired
/// length caps (`MAX_BASE_URL_LENGTH` / `MAX_MODEL_LENGTH`) no longer exist, so a long-but-valid
/// pair is accepted.
pub fn merge_settings(
    defaults: &HarnessRuntimeSettings,
    input: &RunnerSettingsInput,
) -> Result<HarnessRuntimeSettings, ApiError> {
    let base_url = match input.base_url.as_deref() {
        // An explicit value is used as given, trimmed; `""` stays empty, which is how a live
        // preset reports that it still needs one.
        Some(raw) => raw.trim().to_string(),
        None => defaults.base_url.clone(),
    };

    // `model: ''` falls back to the server model, like before (`config.ts:420`).
    let model = match input.model.as_deref().map(str::trim) {
        Some(raw) if !raw.is_empty() => raw.to_string(),
        _ => defaults.model.clone(),
    };

    // NO length admission: the old 2048/256 caps were removed by the unrestricted-admission wave.

    let explicit_key = input.api_key.as_deref().unwrap_or("").trim();

    let api_key = if explicit_key.is_empty() {
        if is_same_provider(&base_url, &defaults.base_url) {
            defaults.api_key.trim().to_string()
        } else {
            String::new()
        }
    } else {
        explicit_key.to_string()
    };

    Ok(HarnessRuntimeSettings {
        base_url: base_url.to_string(),
        api_key,
        model,
    })
}

/// Applies one global `settings` patch, i.e. the `PATCH {root}/config` semantics of
/// `api.ts:2199-2311`.
///
/// The patch is DECIDED on a candidate copy and only a fully valid candidate is committed
/// (`api.ts:2231-2243`: a refused patch must mutate nothing), and the scope of a credential is
/// assigned from the FINAL base URL, never from the order the body's keys arrived in.
///
/// `shipped` IS THE RESET TARGET - TS's separate shipped-default channel (`api.ts:2249-2258`:
/// "`null` = \"back to the shipped default\" (the reset target is `defaults`)"). The LIVE settings
/// (`current`) are the shipped defaults overlaid with every saved/injected patch; the reset goes
/// to the SHIPPED pair, which is NOT the same value whenever the boot environment or an earlier
/// patch moved it - the route path carries the same channel as `CredentialState`'s boot trio
/// (`runtime.rs`, `api/config.rs`), and this pure helper takes it as an argument instead. The
/// credential reset restores the shipped key (`bootCredential.apiKey`, `api.ts:2254-2256`); the
/// provider-scope half of that reset (`credentialBaseURL`) lives on the route's channel and has no
/// value here to move.
///
/// THE CREDENTIAL RULE IN THIS FORM: when the patch moves `base_url` to a DIFFERENT provider
/// and does not supply a key in the same body, the effective key becomes empty - the shipped
/// key belongs to the provider it was issued for, so it never travels to a host the caller chose.
///
/// # Errors
///
/// [`ApiError::bad_request`] for an unknown field, an empty patch, a non-string non-null value,
/// or an empty base URL.
pub fn apply_settings_patch(
    current: &HarnessRuntimeSettings,
    shipped: &HarnessRuntimeSettings,
    patch: &serde_json::Value,
) -> Result<HarnessRuntimeSettings, ApiError> {
    let fields = match patch {
        serde_json::Value::Object(fields) => fields,
        _ => {
            return Err(ApiError::bad_request(
                "A config patch requires a \"settings\" object.",
            ));
        }
    };

    // `api.ts:2246` allows exactly these three keys; a runtime knob is refused by the same call
    // because it is not in the set, and `api.ts:2247-2248` explains that a deployment-only knob
    // stays enforceable rather than being prose.
    require_known_fields(patch, &["base_url", "model", "api_key"])?;

    if fields.is_empty() {
        return Err(ApiError::bad_request(
            "A config patch must change at least one setting.",
        ));
    }

    let mut next_base_url = current.base_url.clone();
    let mut next_model = current.model.clone();
    let mut next_api_key = current.api_key.clone();
    let mut issued_key = false;

    // `null` means "back to the shipped default" (`api.ts:2249-2258`), and the reset target is
    // the SHIPPED channel the caller hands in - not this crate's built-in constants, which are
    // only the shipped values when the boot environment stated nothing.
    for (key, value) in fields {
        match value {
            serde_json::Value::Null => match key.as_str() {
                "base_url" => next_base_url = shipped.base_url.clone(),
                "model" => next_model = shipped.model.clone(),
                // Resetting the key restores the SHIPPED credential (`api.ts:2254-2256`).
                _ => next_api_key = shipped.api_key.clone(),
            },
            serde_json::Value::String(text) => match key.as_str() {
                "base_url" => next_base_url = text.trim().to_string(),
                "model" => next_model = text.trim().to_string(),
                _ => {
                    next_api_key = text.trim().to_string();
                    issued_key = true;
                }
            },
            // `"settings.<key>" must be a string or null.` (`api.ts:2260-2262`).
            _ => {
                return Err(ApiError::bad_request(format!(
                    "\"settings.{key}\" must be a string or null."
                )));
            }
        }
    }

    // Bounds and the non-empty rule, ALL before the commit (`api.ts:1410-1422`). The non-empty
    // rule measures the TRIMMED value, because that is the string the provider request later
    // sends. The 2048/256 length caps were removed by the unrestricted-admission wave, so an
    // arbitrarily long base URL or model is accepted when it is otherwise valid.
    if next_base_url.trim().is_empty() {
        return Err(ApiError::bad_request(
            "A provider base URL cannot be empty.",
        ));
    }

    // T28 credential scope, evaluated on the FINAL base URL: a body that sets `base_url` and
    // `api_key` together issues the key FOR that provider, and nothing else may receive it.
    if !issued_key && !is_same_provider(&next_base_url, &current.base_url) {
        next_api_key.clear();
    }

    Ok(HarnessRuntimeSettings {
        base_url: next_base_url,
        api_key: next_api_key,
        model: next_model,
    })
}

/// The key-free endpoint view advertised to clients (`api-reads.ts:149-153`): the contract never
/// leaks a credential, only its presence.
#[must_use]
pub fn provider_defaults(settings: &HarnessRuntimeSettings) -> ProviderDefaults {
    ProviderDefaults {
        base_url: settings.base_url.clone(),
        model: settings.model.clone(),
        has_api_key: !settings.api_key.trim().is_empty(),
    }
}

/// The read-only runtime block (`api-reads.ts:156-164`), projected snake_case from the
/// deployment configuration.
#[must_use]
pub fn runtime_settings(config: &ServerConfig) -> RuntimeSettings {
    RuntimeSettings {
        thread_execution: config.thread_execution.clone(),
        worker_idle_ms: config.worker_idle_ms,
        max_lane_workers: config.max_lane_workers,
        worker_handshake_ms: config.worker_handshake_ms,
        // Present only when an explicit entry exists, and it states "is one configured", never
        // the path itself (`api-reads.ts:161-163`).
        worker_entry_configured: config
            .worker_entry
            .as_ref()
            .map(|entry| !entry.trim().is_empty()),
    }
}

/// The digits-only test the runtime validators share, i.e. TS's `/^\d+$/` (`config.ts:220`).
///
/// `[0-9]` rather than `\d`: JS `\d` is ASCII-only while Rust's `\d` is Unicode, and
/// `\A..\z` rather than `^..$` so a trailing newline cannot sneak through. No coercion: the
/// rule is "validate, never coerce" (`config.ts:202-207`).
#[must_use]
pub fn is_digits_only(value: &str) -> bool {
    static DIGITS: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();

    DIGITS
        .get_or_init(|| Regex::new(r"\A[0-9]+\z").expect("the static digits pattern must compile"))
        .is_match(value)
}

// ---------------------------------------------------------------------------
// The browser dependency posture (T10/W2): `HARNESS_BROWSER_*` settings
// ---------------------------------------------------------------------------
//
// Spec: `docs/tasks/2026-11-28-screenshot-tool.md` §8's env table, with the two defaults the
// task brief corrects against the TS reference (`max_concurrency` 2 — TS
// `DEFAULT_BROWSER_MAX_CONCURRENCY`; `max_tiles` 4 — TS `MAX_TILES`).
//
// There is no enable/disable variable: these settings describe the engine dependency, while the
// tool's registration/availability is decided by the per-tool UI policy. Executable and endpoint
// discovery remain lazy at first use.

/// Pool concurrency default (TS `playwright.ts:120`).
pub const DEFAULT_BROWSER_MAX_CONCURRENCY: u64 = 2;
/// Per-session instance-cap default (TS `DEFAULT_BROWSER_MAX_INSTANCES`, `instances.ts:78`).
/// Restated here the way the canvas posture restates its scene default; the engine's own
/// constant (`tools::browser::instances::DEFAULT_MAX_INSTANCES`) is the source of the number.
pub const DEFAULT_BROWSER_MAX_INSTANCES: u64 =
    crate::tools::browser::instances::DEFAULT_MAX_INSTANCES as u64;
/// Tile cap default (TS `MAX_TILES`; the spec's `0 = no cap` reading is W3's, not the
/// deployment default the brief pins).
pub const DEFAULT_BROWSER_MAX_TILES: u64 = 4;
/// Op-timeout default (TS `DEFAULT_INSTANCE_TIMEOUT_MS`).
pub const DEFAULT_BROWSER_TIMEOUT_MS: u64 = 30_000;
/// The op-timeout bounds (the tool schema's `timeoutMs` range).
pub const BROWSER_TIMEOUT_MS_MIN: u64 = 1_000;
/// The op-timeout ceiling.
pub const BROWSER_TIMEOUT_MS_MAX: u64 = 120_000;
/// Concurrency ceiling (a typo cannot fork a hundred Chromiums).
pub const BROWSER_MAX_CONCURRENCY_MAX: u64 = 32;
/// Instance-cap ceiling (same reasoning: a typo cannot make the per-session cap unbounded —
/// TS floors a non-positive value to 1, and this family's strict loader names the bound
/// instead of clamping silently).
pub const BROWSER_MAX_INSTANCES_MAX: u64 = 32;
/// Tile-cap ceiling.
pub const BROWSER_MAX_TILES_MAX: u64 = 16;
/// Max-bytes ceiling (1 GiB; the attachment profile is the real bound — this only stops a
/// typo).
pub const BROWSER_MAX_BYTES_MAX: u64 = 1_073_741_824;

/// The browser dependency posture, resolved once from the environment. W3/W4 consume it through
/// [`crate::tools::browser`]. [`load_browser_config`] always returns options when the remaining
/// settings parse; executable and endpoint are optional until first use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserOptions {
    /// `HARNESS_BROWSER_EXECUTABLE`: the Chromium/Chrome path; absent means auto-detect.
    pub executable: Option<String>,
    /// `HARNESS_BROWSER_ENDPOINT`: a CDP endpoint (ws://, or http resolved via
    /// `/json/version`). WINS over the executable (TS `playwright.ts:2255-2278`).
    pub endpoint: Option<String>,
    /// `HARNESS_BROWSER_HEADLESS`, default true.
    pub headless: bool,
    /// `HARNESS_BROWSER_NO_SANDBOX`, default false (containers may opt in).
    pub no_sandbox: bool,
    /// `HARNESS_BROWSER_ALLOW_PRIVATE`, default false.
    pub allow_private_hosts: bool,
    /// `HARNESS_BROWSER_ALLOWED_HOSTS`: comma-separated exact hosts / `*.suffix`.
    pub allowed_hosts: Vec<String>,
    /// `HARNESS_BROWSER_MAX_BYTES`, default 0 (the attachment profile is the bound).
    pub max_bytes: u64,
    /// `HARNESS_BROWSER_MAX_TILES`, default 4 (TS `MAX_TILES`).
    pub max_tiles: u64,
    /// `HARNESS_BROWSER_TIMEOUT_MS`, default 30000.
    pub timeout_ms: u64,
    /// `HARNESS_BROWSER_MAX_CONCURRENCY`, default 2 (TS `DEFAULT_BROWSER_MAX_CONCURRENCY`).
    pub max_concurrency: u64,
    /// `HARNESS_BROWSER_MAX_INSTANCES`, default 4 (TS `configuration.browser.maxInstances` /
    /// `DEFAULT_BROWSER_MAX_INSTANCES`): the per-session live-instance cap the registry
    /// mints with (W2/W4b). TS reads it off the configuration card; this family's spelling
    /// is the env knob, and [`crate::tools::browser::BrowserHostMap::new`] wires it.
    pub max_instances: u64,
}

impl BrowserOptions {
    /// The lenient read for [`crate::tools::Options::default`]: `None` only when a remaining
    /// dependency setting is unusable (a library/test posture — the DEPLOYMENT path is
    /// [`load_browser_config`], which refuses with every issue named).
    #[must_use]
    pub fn from_environment() -> Option<Self> {
        let env = std::env::vars().collect::<BTreeMap<String, String>>();

        load_browser_config(&env).ok().flatten()
    }
}

/// THE STRICT DEPLOYMENT LOADER: every problem collected into one refusal, the same shape
/// [`load_server_config`] uses.
///
/// # Errors
///
/// [`ApiError::bad_request`] prefixed [`RUNTIME_ISSUE_PREFIX`] listing each unusable
/// `HARNESS_BROWSER_*` dependency setting. This function never consumes a family enable switch.
pub fn load_browser_config(
    env: &BTreeMap<String, String>,
) -> Result<Option<BrowserOptions>, ApiError> {
    let mut issues: Vec<String> = Vec::new();

    let executable = non_empty_trimmed(env.get("HARNESS_BROWSER_EXECUTABLE"));
    let endpoint = non_empty_trimmed(env.get("HARNESS_BROWSER_ENDPOINT"));

    let headless = parse_bool_env(
        env.get("HARNESS_BROWSER_HEADLESS"),
        "HARNESS_BROWSER_HEADLESS",
        true,
        &mut issues,
    );
    let no_sandbox = parse_bool_env(
        env.get("HARNESS_BROWSER_NO_SANDBOX"),
        "HARNESS_BROWSER_NO_SANDBOX",
        false,
        &mut issues,
    );
    let allow_private_hosts = parse_bool_env(
        env.get("HARNESS_BROWSER_ALLOW_PRIVATE"),
        "HARNESS_BROWSER_ALLOW_PRIVATE",
        false,
        &mut issues,
    );

    let allowed_hosts = env
        .get("HARNESS_BROWSER_ALLOWED_HOSTS")
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|host| !host.is_empty())
                .map(str::to_string)
                .collect::<Vec<String>>()
        })
        .unwrap_or_default();

    let max_bytes = integer_within(
        env.get("HARNESS_BROWSER_MAX_BYTES"),
        "HARNESS_BROWSER_MAX_BYTES",
        0,
        BROWSER_MAX_BYTES_MAX,
        0,
        &mut issues,
    );
    let max_tiles = integer_within(
        env.get("HARNESS_BROWSER_MAX_TILES"),
        "HARNESS_BROWSER_MAX_TILES",
        1,
        BROWSER_MAX_TILES_MAX,
        DEFAULT_BROWSER_MAX_TILES,
        &mut issues,
    );
    let timeout_ms = integer_within(
        env.get("HARNESS_BROWSER_TIMEOUT_MS"),
        "HARNESS_BROWSER_TIMEOUT_MS",
        BROWSER_TIMEOUT_MS_MIN,
        BROWSER_TIMEOUT_MS_MAX,
        DEFAULT_BROWSER_TIMEOUT_MS,
        &mut issues,
    );
    let max_concurrency = integer_within(
        env.get("HARNESS_BROWSER_MAX_CONCURRENCY"),
        "HARNESS_BROWSER_MAX_CONCURRENCY",
        1,
        BROWSER_MAX_CONCURRENCY_MAX,
        DEFAULT_BROWSER_MAX_CONCURRENCY,
        &mut issues,
    );
    let max_instances = integer_within(
        env.get("HARNESS_BROWSER_MAX_INSTANCES"),
        "HARNESS_BROWSER_MAX_INSTANCES",
        1,
        BROWSER_MAX_INSTANCES_MAX,
        DEFAULT_BROWSER_MAX_INSTANCES,
        &mut issues,
    );

    if !issues.is_empty() {
        return Err(ApiError::bad_request(format_server_runtime_issues(&issues)));
    }

    Ok(Some(BrowserOptions {
        executable,
        endpoint,
        headless,
        no_sandbox,
        allow_private_hosts,
        allowed_hosts,
        max_bytes,
        max_tiles,
        timeout_ms,
        max_concurrency,
        max_instances,
    }))
}

/// A boolean env value: `1/true/yes` and `0/false/no` (case-insensitive), blank means
/// "not supplied" (the default stands), anything else is an issue naming the variable.
fn parse_bool_env(
    raw: Option<&String>,
    variable: &str,
    default: bool,
    issues: &mut Vec<String>,
) -> bool {
    let Some(value) = raw.map(|raw| raw.trim().to_lowercase()) else {
        return default;
    };

    if value.is_empty() {
        return default;
    }

    match value.as_str() {
        "1" | "true" | "yes" => true,
        "0" | "false" | "no" => false,
        _ => {
            issues.push(format!(
                "{variable} must be \"1\" or \"0\"; received \"{value}\"."
            ));

            default
        }
    }
}

// ---------------------------------------------------------------------------
// The canvas dependency posture (T22/W11): `HARNESS_CANVAS_*` settings
// ---------------------------------------------------------------------------
//
// TS origin: `HarnessConfiguration.canvas` (`CanvasToolConfiguration`) with its nested
// `canvas.browser` launch posture (`executablePath | endpoint | headless | maxConcurrency | dns`).
// The env spelling mirrors the browser family's `HARNESS_BROWSER_*` surface: the nested posture
// reads `HARNESS_CANVAS_BROWSER_*`. There is no family enable switch; a missing launch target is
// an invocation-time dependency condition, not a registration decision.

/// Max-instances ceiling (a typo cannot make the cap unbounded).
pub const CANVAS_MAX_INSTANCES_MAX: u64 = 256;
/// The geometry-ceiling ceiling (the capture ceiling is the honest bound — a canvas over
/// it could tile, and the family promises it never does).
pub const CANVAS_MAX_DIMENSION_MAX: u64 = 4_096;
/// The batch-ceiling ceiling.
pub const CANVAS_MAX_OPS_PER_CALL_MAX: u64 = 4_096;
/// The scene-op ceiling.
pub const CANVAS_MAX_SCENE_OPS_MAX: u64 = 65_536;
/// The scene-byte ceiling (16 MiB; the serialized scene is the SVG's size class).
pub const CANVAS_MAX_SCENE_BYTES_MAX: u64 = 16 * 1024 * 1024;
/// The encoding-target ceiling (the browser posture's own bound).
pub const CANVAS_MAX_BYTES_MAX: u64 = BROWSER_MAX_BYTES_MAX;

/// The canvas dependency posture, resolved once from the environment. W11 consumes it through
/// [`crate::tools::canvas`]. [`load_canvas_config`] always returns options when the remaining
/// settings parse; a missing launch target is resolved at `userView` invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanvasOptions {
    /// `HARNESS_CANVAS_MAX_INSTANCES`, default 8, floored 1.
    pub max_instances: u64,
    /// `HARNESS_CANVAS_MAX_WIDTH`, default 4096, floored 64.
    pub max_width: u64,
    /// `HARNESS_CANVAS_MAX_HEIGHT`, default 4096, floored 64.
    pub max_height: u64,
    /// `HARNESS_CANVAS_MAX_OPS_PER_CALL`, default 256.
    pub max_ops_per_call: u64,
    /// `HARNESS_CANVAS_MAX_SCENE_OPS`, default 4096.
    pub max_scene_ops: u64,
    /// `HARNESS_CANVAS_MAX_SCENE_BYTES`, default 1 MiB.
    pub max_scene_bytes: u64,
    /// `HARNESS_CANVAS_MAX_BYTES` — the middle clause of the `clamp_target` formula;
    /// 0/absent means "no tool target beyond the media profile".
    pub max_bytes: u64,
    /// `HARNESS_CANVAS_BROWSER_EXECUTABLE`: the Chromium/Chrome path; absent means
    /// auto-detect.
    pub executable: Option<String>,
    /// `HARNESS_CANVAS_BROWSER_ENDPOINT`: a CDP endpoint. WINS over the executable.
    pub endpoint: Option<String>,
    /// `HARNESS_CANVAS_BROWSER_HEADLESS`, default true.
    pub headless: bool,
    /// `HARNESS_CANVAS_BROWSER_MAX_CONCURRENCY`, default 2.
    pub max_concurrency: u64,
    /// `HARNESS_CANVAS_BROWSER_ALLOW_PRIVATE`, default false (the gate's blunt override).
    pub allow_private_hosts: bool,
    /// `HARNESS_CANVAS_BROWSER_ALLOWED_HOSTS`: comma-separated exact hosts / `*.suffix`.
    pub allowed_hosts: Vec<String>,
}

impl CanvasOptions {
    /// The lenient read for [`crate::tools::Options::default`]: `None` only when a remaining
    /// dependency setting is unusable (a library/test posture — the DEPLOYMENT path is
    /// [`load_canvas_config`], which refuses with every issue named).
    #[must_use]
    pub fn from_environment() -> Option<Self> {
        let env = std::env::vars().collect::<BTreeMap<String, String>>();

        load_canvas_config(&env).ok().flatten()
    }
}

/// THE STRICT DEPLOYMENT LOADER: every problem collected into one refusal, the same shape
/// [`load_browser_config`] uses.
///
/// # Errors
///
/// [`ApiError::bad_request`] prefixed [`RUNTIME_ISSUE_PREFIX`] listing each unusable
/// `HARNESS_CANVAS_*` dependency setting. This function never consumes a family enable switch.
pub fn load_canvas_config(
    env: &BTreeMap<String, String>,
) -> Result<Option<CanvasOptions>, ApiError> {
    let mut issues: Vec<String> = Vec::new();

    let executable = non_empty_trimmed(env.get("HARNESS_CANVAS_BROWSER_EXECUTABLE"));
    let endpoint = non_empty_trimmed(env.get("HARNESS_CANVAS_BROWSER_ENDPOINT"));

    let headless = parse_bool_env(
        env.get("HARNESS_CANVAS_BROWSER_HEADLESS"),
        "HARNESS_CANVAS_BROWSER_HEADLESS",
        true,
        &mut issues,
    );
    let allow_private_hosts = parse_bool_env(
        env.get("HARNESS_CANVAS_BROWSER_ALLOW_PRIVATE"),
        "HARNESS_CANVAS_BROWSER_ALLOW_PRIVATE",
        false,
        &mut issues,
    );

    let allowed_hosts = env
        .get("HARNESS_CANVAS_BROWSER_ALLOWED_HOSTS")
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|host| !host.is_empty())
                .map(str::to_string)
                .collect::<Vec<String>>()
        })
        .unwrap_or_default();

    let max_instances = integer_within(
        env.get("HARNESS_CANVAS_MAX_INSTANCES"),
        "HARNESS_CANVAS_MAX_INSTANCES",
        1,
        CANVAS_MAX_INSTANCES_MAX,
        crate::tools::canvas::scene::DEFAULT_CANVAS_MAX_INSTANCES,
        &mut issues,
    );
    let max_width = integer_within(
        env.get("HARNESS_CANVAS_MAX_WIDTH"),
        "HARNESS_CANVAS_MAX_WIDTH",
        crate::tools::canvas::scene::CANVAS_MIN_DIMENSION,
        CANVAS_MAX_DIMENSION_MAX,
        crate::tools::canvas::scene::DEFAULT_CANVAS_MAX_WIDTH,
        &mut issues,
    );
    let max_height = integer_within(
        env.get("HARNESS_CANVAS_MAX_HEIGHT"),
        "HARNESS_CANVAS_MAX_HEIGHT",
        crate::tools::canvas::scene::CANVAS_MIN_DIMENSION,
        CANVAS_MAX_DIMENSION_MAX,
        crate::tools::canvas::scene::DEFAULT_CANVAS_MAX_HEIGHT,
        &mut issues,
    );
    let max_ops_per_call = integer_within(
        env.get("HARNESS_CANVAS_MAX_OPS_PER_CALL"),
        "HARNESS_CANVAS_MAX_OPS_PER_CALL",
        1,
        CANVAS_MAX_OPS_PER_CALL_MAX,
        crate::tools::canvas::scene::DEFAULT_CANVAS_MAX_OPS_PER_CALL,
        &mut issues,
    );
    let max_scene_ops = integer_within(
        env.get("HARNESS_CANVAS_MAX_SCENE_OPS"),
        "HARNESS_CANVAS_MAX_SCENE_OPS",
        1,
        CANVAS_MAX_SCENE_OPS_MAX,
        crate::tools::canvas::scene::DEFAULT_CANVAS_MAX_SCENE_OPS,
        &mut issues,
    );
    let max_scene_bytes = integer_within(
        env.get("HARNESS_CANVAS_MAX_SCENE_BYTES"),
        "HARNESS_CANVAS_MAX_SCENE_BYTES",
        1,
        CANVAS_MAX_SCENE_BYTES_MAX,
        crate::tools::canvas::scene::DEFAULT_CANVAS_MAX_SCENE_BYTES,
        &mut issues,
    );
    let max_bytes = integer_within(
        env.get("HARNESS_CANVAS_MAX_BYTES"),
        "HARNESS_CANVAS_MAX_BYTES",
        0,
        CANVAS_MAX_BYTES_MAX,
        0,
        &mut issues,
    );
    let max_concurrency = integer_within(
        env.get("HARNESS_CANVAS_BROWSER_MAX_CONCURRENCY"),
        "HARNESS_CANVAS_BROWSER_MAX_CONCURRENCY",
        1,
        BROWSER_MAX_CONCURRENCY_MAX,
        DEFAULT_BROWSER_MAX_CONCURRENCY,
        &mut issues,
    );

    if !issues.is_empty() {
        return Err(ApiError::bad_request(format_server_runtime_issues(&issues)));
    }

    Ok(Some(CanvasOptions {
        max_instances,
        max_width,
        max_height,
        max_ops_per_call,
        max_scene_ops,
        max_scene_bytes,
        max_bytes,
        executable,
        endpoint,
        headless,
        max_concurrency,
        allow_private_hosts,
        allowed_hosts,
    }))
}
