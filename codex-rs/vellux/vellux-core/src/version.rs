use std::sync::OnceLock;
use std::sync::RwLock;

/// Vellux's own semantic version (evolves independently of upstream Codex releases).
pub const VELLUX_VERSION: &str = "1.0.1";

/// Official upstream Codex CLI version that this Vellux build is based on and compatible with.
pub const CODEX_COMPAT_VERSION: &str = "0.179.0";

/// SemVer 2.0.0 dual-version string embedding both Vellux's version and the upstream Codex baseline.
pub const VELLUX_SEMVER: &str = "1.0.1+codex.0.179.0";

fn configured_upstream_version_slot() -> &'static RwLock<Option<String>> {
    static SLOT: OnceLock<RwLock<Option<String>>> = OnceLock::new();
    SLOT.get_or_init(|| RwLock::new(None))
}

/// Registers the `[vellux].upstream_client_version` value loaded from configuration/profile.
/// Passing `None` or a blank string clears any previous config override and restores default resolution.
pub fn set_configured_upstream_client_version(version: Option<&str>) {
    let normalized = version
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    if let Ok(mut guard) = configured_upstream_version_slot().write() {
        *guard = normalized;
    }
}

/// Returns the currently configured `[vellux].upstream_client_version` override, if any.
#[must_use]
pub fn configured_upstream_client_version() -> Option<String> {
    configured_upstream_version_slot()
        .read()
        .ok()
        .and_then(|g| g.clone())
}

/// Resolves the Codex-compatible client version reported to upstream OpenAI and OpenAI-compatible endpoints
/// (`/v1/models?client_version=...`, `User-Agent`, and client handshake).
///
/// Precedence:
/// 1. `VELLUX_CLIENT_VERSION` environment variable (non-empty)
/// 2. `[vellux].upstream_client_version` in `config.toml` / profile
/// 3. Compile-time `pkg_version` if it is not the placeholder `"0.0.0"`
/// 4. Built-in `CODEX_COMPAT_VERSION` baseline (`"0.179.0"`)
#[must_use]
pub fn effective_upstream_client_version(pkg_version: &str) -> String {
    resolve_upstream_client_version(
        std::env::var("VELLUX_CLIENT_VERSION").ok().as_deref(),
        configured_upstream_client_version().as_deref(),
        pkg_version,
    )
}

#[must_use]
pub fn resolve_upstream_client_version(
    env_override: Option<&str>,
    config_override: Option<&str>,
    pkg_version: &str,
) -> String {
    if let Some(v) = env_override.map(str::trim).filter(|s| !s.is_empty()) {
        return v.to_string();
    }
    if let Some(v) = config_override.map(str::trim).filter(|s| !s.is_empty()) {
        return v.to_string();
    }
    let pkg = pkg_version.trim();
    if !pkg.is_empty() && pkg != "0.0.0" {
        return pkg.to_string();
    }
    CODEX_COMPAT_VERSION.to_string()
}

/// Formats Vellux's dual-version banner for CLI `--version` / diagnostics.
#[must_use]
pub fn format_vellux_version_banner() -> String {
    let upstream = effective_upstream_client_version("0.0.0");
    if upstream == CODEX_COMPAT_VERSION {
        format!("vellux {VELLUX_SEMVER}")
    } else {
        format!("vellux {VELLUX_SEMVER} (upstream-override {upstream})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_upstream_version_by_strict_precedence() {
        assert_eq!(
            resolve_upstream_client_version(Some("0.181.0"), Some("0.180.0"), "0.178.0"),
            "0.181.0"
        );
        assert_eq!(
            resolve_upstream_client_version(None, Some("0.180.0"), "0.178.0"),
            "0.180.0"
        );
        assert_eq!(
            resolve_upstream_client_version(None, None, "0.178.0"),
            "0.178.0"
        );
        assert_eq!(
            resolve_upstream_client_version(None, None, "0.0.0"),
            CODEX_COMPAT_VERSION
        );
        assert_eq!(
            resolve_upstream_client_version(Some("  "), Some(""), "0.0.0"),
            CODEX_COMPAT_VERSION
        );
    }

    #[test]
    fn semver_embeds_both_vellux_and_codex_versions() {
        assert_eq!(VELLUX_SEMVER, format!("{VELLUX_VERSION}+codex.{CODEX_COMPAT_VERSION}"));
    }
}
