// Modified by Vellux (https://github.com/SomeoneKong/vellux)
pub mod cache;
mod catalog;
pub mod collaboration_mode_presets;
pub(crate) mod config;
mod etag;
mod lookup;
pub mod manager;
pub mod model_info;
pub mod model_presets;
mod originator;
pub mod test_support;

pub use catalog::CatalogModel;
pub use catalog::ModelOrigin;
pub use codex_protocol::auth::AuthMode;
pub use config::ModelsManagerConfig;
pub use etag::EtagHint;
pub use lookup::CatalogLookupPurpose;
pub use originator::ModelCatalogOriginator;

/// Load the bundled model catalog shipped with `codex-models-manager`.
pub fn bundled_models_response()
-> std::result::Result<codex_protocol::openai_models::ModelsResponse, serde_json::Error> {
    serde_json::from_str(include_str!("../models.json"))
}

/// Default client version advertised to `/v1/models` when built from source without a release tag.
pub const DEFAULT_COMPAT_CLIENT_VERSION: &str = vellux_core::CODEX_COMPAT_VERSION;

/// Convert the client version string to a whole version string (e.g. "1.2.3-alpha.4" -> "1.2.3").
/// Uses `vellux_core::effective_upstream_client_version` so `[vellux].upstream_client_version`,
/// `VELLUX_CLIENT_VERSION`, and the upstream Codex compatibility baseline (`0.179.0`) apply
/// consistently across model discovery and upstream requests.
pub fn client_version_to_whole() -> String {
    let pkg = format!(
        "{}.{}.{}",
        env!("CARGO_PKG_VERSION_MAJOR"),
        env!("CARGO_PKG_VERSION_MINOR"),
        env!("CARGO_PKG_VERSION_PATCH")
    );
    vellux_core::effective_upstream_client_version(&pkg)
}
