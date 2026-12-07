//! 运行设置的纯值、校验与编译结果

pub(crate) mod compiled;
pub mod privacy;
pub mod request_profiles;
mod values;
pub use values::{
    CodexSystemPromptMode, SettingsValues, client_min_versions,
    default_cached_tokens_multiplier_bps, default_codex_system_prompt_enabled, response_body_limit,
    validate_request_limits,
};

#[derive(Debug, thiserror::Error)]
#[error("request settings are invalid")]
pub struct InvalidSettings;
