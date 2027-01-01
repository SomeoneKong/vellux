use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::time::Duration;

use reqwest::redirect::Policy;
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use url::Url;

pub const MAX_WEBFETCH_REDIRECTS: usize = 5;

#[derive(Debug, Error)]
pub enum WebFetchError {
    #[error("invalid URL `{0}`")]
    InvalidUrl(String),
    #[error("unsupported URL scheme `{0}`; only http and https are permitted")]
    UnsupportedScheme(String),
    #[error("URL missing host")]
    MissingHost,
    #[error("DNS resolution failed for `{host}`: {detail}")]
    DnsFailed { host: String, detail: String },
    #[error("SSRF protection blocked private/loopback/metadata IP `{ip}` for host `{host}`")]
    SsrfBlocked { host: String, ip: IpAddr },
    #[error("exceeded maximum redirect hops ({MAX_WEBFETCH_REDIRECTS})")]
    TooManyRedirects,
    #[error("request cancelled")]
    Cancelled,
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SafeWebFetchResponse {
    pub final_url: String,
    pub status: u16,
    pub content_type: Option<String>,
    pub body: String,
    pub truncated: bool,
}

/// Returns `true` if `ip` belongs to loopback, private, link-local, cloud-metadata,
/// CGNAT, multicast, broadcast, or unspecified address ranges.
#[must_use]
pub fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_v4(v4),
        IpAddr::V6(v6) => is_forbidden_v6(v6),
    }
}

fn is_forbidden_v4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_multicast()
        || ip.is_unspecified()
        // 100.64.0.0/10 shared CGNAT
        || (octets[0] == 100 && (octets[1] & 0b1100_0000) == 64)
        // 169.254.169.254 cloud metadata (covered by link_local, explicit for clarity)
        || (octets[0] == 169 && octets[1] == 254)
}

fn is_forbidden_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_forbidden_v4(v4);
    }
    let seg0 = ip.segments()[0];
    ip.is_loopback()
        || ip.is_unspecified()
        || ip.is_multicast()
        // fc00::/7 unique local
        || (seg0 & 0xfe00) == 0xfc00
        // fe80::/10 link-local
        || (seg0 & 0xffc0) == 0xfe80
}

fn resolve_and_validate_host(url: &Url) -> Result<(String, u16, IpAddr), WebFetchError> {
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(WebFetchError::UnsupportedScheme(scheme.to_string()));
    }
    let host = url
        .host_str()
        .ok_or(WebFetchError::MissingHost)?
        .to_string();
    let port = url.port_or_known_default().unwrap_or(80);

    // Check literal IP first
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
        if is_forbidden_ip(ip) {
            return Err(WebFetchError::SsrfBlocked { host, ip });
        }
        return Ok((host, port, ip));
    }

    let ips = dns_lookup::lookup_host(&host).map_err(|err| WebFetchError::DnsFailed {
        host: host.clone(),
        detail: err.to_string(),
    })?;
    let mut chosen = None;
    for ip in ips {
        if is_forbidden_ip(ip) {
            return Err(WebFetchError::SsrfBlocked { host, ip });
        }
        if chosen.is_none() {
            chosen = Some(ip);
        }
    }
    let ip = chosen.ok_or_else(|| WebFetchError::DnsFailed {
        host: host.clone(),
        detail: "no addresses returned".to_string(),
    })?;
    Ok((host, port, ip))
}

/// Fetches a web page with manual per-hop redirect handling (<= 5 hops), DNS pinning to the
/// validated IP on every hop (anti-DNS-rebinding SSRF), zero sensitive auth headers, and cancellation.
pub async fn safe_web_fetch(
    raw_url: &str,
    max_bytes: usize,
    timeout: Duration,
    cancel: CancellationToken,
) -> Result<SafeWebFetchResponse, WebFetchError> {
    let mut current_url =
        Url::parse(raw_url).map_err(|_| WebFetchError::InvalidUrl(raw_url.to_string()))?;

    for hop in 0..=MAX_WEBFETCH_REDIRECTS {
        if cancel.is_cancelled() {
            return Err(WebFetchError::Cancelled);
        }
        let (host, port, validated_ip) = resolve_and_validate_host(&current_url)?;
        let pinned_addr = SocketAddr::new(validated_ip, port);

        let client = reqwest::Client::builder()
            .redirect(Policy::none())
            .timeout(timeout)
            .resolve(&host, pinned_addr)
            .build()?;

        let req_fut = client
            .get(current_url.clone())
            .header(reqwest::header::USER_AGENT, "vellux-webfetch/0.1")
            .send();

        let resp = tokio::select! {
            () = cancel.cancelled() => return Err(WebFetchError::Cancelled),
            res = req_fut => res?,
        };

        let status = resp.status();
        if status.is_redirection() {
            if hop >= MAX_WEBFETCH_REDIRECTS {
                return Err(WebFetchError::TooManyRedirects);
            }
            let Some(loc) = resp
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
            else {
                return Err(WebFetchError::InvalidUrl("redirect missing Location".to_string()));
            };
            current_url = current_url
                .join(loc)
                .map_err(|_| WebFetchError::InvalidUrl(loc.to_string()))?;
            continue;
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);

        let bytes = tokio::select! {
            () = cancel.cancelled() => return Err(WebFetchError::Cancelled),
            res = resp.bytes() => res?,
        };
        let truncated = max_bytes > 0 && bytes.len() > max_bytes;
        let slice = if truncated {
            &bytes[..max_bytes]
        } else {
            &bytes[..]
        };
        let raw_body = String::from_utf8_lossy(slice).into_owned();
        let body = if content_type
            .as_deref()
            .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/html"))
        {
            html_to_readable_markdown(&raw_body)
        } else {
            raw_body
        };
        return Ok(SafeWebFetchResponse {
            final_url: current_url.to_string(),
            status: status.as_u16(),
            content_type,
            body,
            truncated,
        });
    }

    Err(WebFetchError::TooManyRedirects)
}

/// Posts a JSON webhook payload to `url` with SSRF host/IP filtering and disabled redirects.
/// Returns the parsed JSON response body on 2xx responses, or `None` on blocked/failed calls.
pub async fn post_hook_json(
    url: &str,
    body: &serde_json::Value,
    timeout: Duration,
) -> Option<serde_json::Value> {
    let parsed = Url::parse(url).ok()?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?;
    if host.eq_ignore_ascii_case("localhost") {
        return None;
    }
    let port = parsed.port_or_known_default().unwrap_or(443);
    let addrs = tokio::net::lookup_host((host, port)).await.ok()?;
    let mut pinned = None;
    for addr in addrs {
        if is_forbidden_ip(addr.ip()) {
            return None;
        }
        if pinned.is_none() {
            pinned = Some(addr);
        }
    }
    let pinned_addr = pinned?;
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .resolve(host, pinned_addr)
        .build()
        .ok()?;
    let payload = serde_json::to_vec(body).ok()?;
    let resp = client
        .post(parsed)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(payload)
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let bytes = resp.bytes().await.ok()?;
    serde_json::from_slice::<serde_json::Value>(&bytes).ok()
}

/// Converts raw HTML into clean readable plain/Markdown text by stripping script/style blocks
/// and normalizing HTML tags and common entities.
#[must_use]
pub fn html_to_readable_markdown(html: &str) -> String {
    let mut cleaned = strip_tag_blocks(html, "script");
    cleaned = strip_tag_blocks(&cleaned, "style");

    let mut out = String::with_capacity(cleaned.len());
    let mut in_tag = false;
    let mut tag_buf = String::new();
    for ch in cleaned.chars() {
        match ch {
            '<' => {
                in_tag = true;
                tag_buf.clear();
            }
            '>' if in_tag => {
                in_tag = false;
                let tag = tag_buf.trim().to_ascii_lowercase();
                if tag.starts_with("br")
                    || tag.starts_with("/p")
                    || tag.starts_with("/div")
                    || tag.starts_with("/li")
                    || tag.starts_with("/h1")
                    || tag.starts_with("/h2")
                    || tag.starts_with("/h3")
                {
                    out.push('\n');
                } else if tag.starts_with("li") {
                    out.push_str("\n- ");
                } else if tag.starts_with("h1") {
                    out.push_str("\n# ");
                } else if tag.starts_with("h2") {
                    out.push_str("\n## ");
                } else if tag.starts_with("h3") {
                    out.push_str("\n### ");
                }
            }
            _ if in_tag => tag_buf.push(ch),
            _ => out.push(ch),
        }
    }

    out.replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .lines()
        .map(str::trim_end)
        .collect::<Vec<_>>()
        .join("\n")
        .trim()
        .to_string()
}

fn strip_tag_blocks(input: &str, tag: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    let mut result = String::with_capacity(input.len());
    let mut pos = 0;
    while let Some(rel_start) = lower[pos..].find(&open) {
        let start = pos + rel_start;
        result.push_str(&input[pos..start]);
        if let Some(rel_end) = lower[start..].find(&close) {
            pos = start + rel_end + close.len();
        } else {
            return result;
        }
    }
    result.push_str(&input[pos..]);
    result
}

/// Bounded in-memory URL response cache with TTL for `WebFetch`.
#[derive(Debug, Default)]
pub struct WebFetchCache {
    max_entries: usize,
    ttl: Duration,
    entries: std::collections::BTreeMap<String, (std::time::Instant, SafeWebFetchResponse)>,
}

impl WebFetchCache {
    #[must_use]
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries: max_entries.max(1),
            ttl,
            entries: std::collections::BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn get(&self, url: &str) -> Option<SafeWebFetchResponse> {
        let (ts, resp) = self.entries.get(url)?;
        (ts.elapsed() <= self.ttl).then(|| resp.clone())
    }

    pub fn insert(&mut self, url: impl Into<String>, resp: SafeWebFetchResponse) {
        let ttl = self.ttl;
        self.entries.retain(|_, (ts, _)| ts.elapsed() <= ttl);
        if self.entries.len() >= self.max_entries
            && let Some(oldest_key) = self
                .entries
                .iter()
                .min_by_key(|(_, (ts, _))| *ts)
                .map(|(k, _)| k.clone())
        {
            self.entries.remove(&oldest_key);
        }
        self.entries.insert(url.into(), (std::time::Instant::now(), resp));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_loopback_private_link_local_metadata_and_ipv6_mapped_ips() {
        assert!(is_forbidden_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(is_forbidden_ip(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        assert!(is_forbidden_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 5))));
        assert!(is_forbidden_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254))));
        assert!(is_forbidden_ip(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1))));
        assert!(is_forbidden_ip(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(is_forbidden_ip(IpAddr::V6(
            Ipv4Addr::new(127, 0, 0, 1).to_ipv6_mapped()
        )));
        assert!(!is_forbidden_ip(IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))));
    }

    #[tokio::test]
    async fn rejects_file_scheme_and_localhost_immediately() {
        let cancel = CancellationToken::new();
        let err_file = safe_web_fetch("file:///etc/passwd", 4096, Duration::from_secs(2), cancel.clone()).await;
        assert!(matches!(err_file, Err(WebFetchError::UnsupportedScheme(_))));

        let err_ssrf = safe_web_fetch("http://127.0.0.1:8080/secret", 4096, Duration::from_secs(2), cancel).await;
        assert!(matches!(err_ssrf, Err(WebFetchError::SsrfBlocked { .. })));
    }
}
