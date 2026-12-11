//! The minimal URL reader shared by the provider-settings rules and the models route.
//!
//! WHAT THIS MODULE NO LONGER OWNS (2026-12-11)
//! -------------------------------------------
//! It used to be the browser-origin gate: the loopback/Pages policy, the REST `403
//! Cross-origin requests are not allowed.` sentence and the stream `403 Cross-origin stream
//! upgrades are not allowed.` sentence were all deleted by the unrestricted-admission wave. Every
//! origin is admitted now; the listener's wildcard CORS layer (`server.rs`) is the only
//! cross-origin statement the server makes.
//!
//! WHAT REMAINS
//! ------------
//! [`parse_url`] - a small URL reader for exactly the forms the provider rules need,
//! `scheme://host[:port]/path?query#fragment`, including the WHATWG behaviours those rules depend
//! on: a lowercased host, a default port that is dropped from `host`, and IPv6 brackets that are
//! KEPT in the hostname. `config.rs` uses it to validate a provider base URL and to compare two
//! endpoints; `api/models.rs` uses it to project a display origin.
//!
//! NO `url` CRATE: this crate's dependency set is fixed, so the reader stays local.

/// A parsed `scheme://host/path?query#fragment`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedUrl {
    /// Lowercased scheme WITHOUT the colon, e.g. `https`.
    pub(crate) scheme: String,
    /// Lowercased authority WITH the port, minus a default port - the WHATWG `host` getter,
    /// which is what `service.ts:175` compares against the request `Host` header.
    pub(crate) host: String,
    /// Authority minus the port. IPv6 brackets are KEPT, which is why `LOOPBACK_HOSTNAMES`
    /// spells `[::1]` (`origin.ts:18-19`).
    pub(crate) hostname: String,
    /// Path beginning at `/` (empty when the URL has no path).
    pub(crate) pathname: String,
    /// `?...` INCLUDING the leading `?`, or empty.
    pub(crate) search: String,
    /// `#...` INCLUDING the leading `#`, or empty.
    pub(crate) hash: String,
}

impl ParsedUrl {
    #[must_use]
    pub(crate) fn is_http(&self) -> bool {
        self.scheme == "http"
    }

    #[must_use]
    pub(crate) fn is_https(&self) -> bool {
        self.scheme == "https"
    }
}

/// Parses the forms the origin policy and the provider-URL comparison need.
///
/// `None` means "not an absolute URL with an authority", which every caller treats as
/// "untrusted" / "fall back to text" - the same posture `origin.ts:46` documents
/// ("Throwing on a malformed candidate is deliberately avoided").
pub(crate) fn parse_url(value: &str) -> Option<ParsedUrl> {
    let trimmed = value.trim();

    // A scheme is `[A-Za-z][A-Za-z0-9+.-]*:`; anything else (`//host`, `evil.example`,
    // `javascript:alert(1)`) has no authority to compare.
    let (scheme, rest) = trimmed.split_once(':')?;
    if scheme.is_empty()
        || !scheme
            .chars()
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic())
        || !scheme
            .chars()
            .all(|glyph| glyph.is_ascii_alphanumeric() || matches!(glyph, '+' | '-' | '.'))
    {
        return None;
    }

    let remainder = rest.strip_prefix("//")?;

    // The authority ends at the first path/query/fragment delimiter.
    let authority_end = remainder.find(['/', '?', '#']).unwrap_or(remainder.len());
    let (authority, tail) = remainder.split_at(authority_end);
    if authority.is_empty() {
        return None;
    }

    let (raw_hostname, port) = split_authority(authority);
    // The host is lowercased ONCE here, so every comparison downstream (`service.ts:175`'s
    // case-insensitive host match included) sees the same normalized form `URL` produces.
    let hostname = raw_hostname.to_lowercase();
    let scheme = scheme.to_lowercase();

    // WHATWG drops a default port from `host`, which is why `http://Provider.test:80/v1/` and
    // `http://provider.test/v1` compare equal (see the comment above `normalizeProviderURL` in
    // `config.ts:167-175`).
    let is_default_port = match (scheme.as_str(), port) {
        ("http", Some(p)) => p == "80",
        ("https", Some(p)) => p == "443",
        _ => false,
    };
    let host = if hostname.is_empty() {
        return None;
    } else if is_default_port {
        hostname.clone()
    } else {
        match port {
            Some(p) => format!("{hostname}:{p}"),
            None => hostname.clone(),
        }
    };

    let (path_and_query, hash) = split_once_or_empty(tail, '#');
    let (pathname, search) = split_once_or_empty(path_and_query, '?');

    Some(ParsedUrl {
        scheme,
        host,
        hostname,
        pathname: pathname.to_owned(),
        search: search.to_owned(),
        hash: hash.to_owned(),
    })
}

/// Splits `host:port` from an authority, keeping IPv6 brackets in the hostname.
fn split_authority(authority: &str) -> (&str, Option<&str>) {
    // Strip any userinfo: credentials never participate in an origin comparison (and the
    // transport refuses them outright, see `types/index.ts:1672`).
    let host_and_port = match authority.rsplit_once('@') {
        Some((_, rest)) => rest,
        None => authority,
    };

    if host_and_port.starts_with('[') {
        let Some(end) = host_and_port.find(']') else {
            return (host_and_port, None);
        };
        let hostname = &host_and_port[..=end];
        let remainder = &host_and_port[end + 1..];

        return match remainder.strip_prefix(':') {
            Some(port) if !port.is_empty() => (hostname, Some(port)),
            _ => (hostname, None),
        };
    }

    match host_and_port.rsplit_once(':') {
        // A colon that is not followed by digits is not a port (a bare IPv6 literal without
        // brackets, for instance); the whole value stays the hostname then.
        Some((head, port))
            if !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            (head, Some(port))
        }
        _ => (host_and_port, None),
    }
}

/// Splits on `separator` and returns `(before, INCLUDING-separator-after)`, so `search` and
/// `hash` keep their leading marker exactly as `URL.search` / `URL.hash` do.
fn split_once_or_empty(value: &str, separator: char) -> (&str, &str) {
    match value.find(separator) {
        Some(index) => (&value[..index], &value[index..]),
        None => (value, ""),
    }
}
