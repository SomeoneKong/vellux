use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;
use vellux_core::ChannelBindingEpoch;
use vellux_core::InputProvenance;
use vellux_core::VelluxChannelsConfig;

pub const CHANNEL_NOTIFICATION_METHOD: &str = "notifications/claude/channel";
pub const PERMISSION_REQUEST_METHOD: &str = "notifications/claude/channel/permission_request";
pub const PERMISSION_REPLY_METHOD: &str = "notifications/claude/channel/permission";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum NoticeError {
    #[error("channel notification params must be a JSON object")]
    ParamsNotObject,
    #[error("channel notification missing non-empty `content` string")]
    MissingContent,
    #[error("channel notification `meta` must be a JSON object of string values")]
    InvalidMetaObject,
    #[error("invalid channel notification meta key `{0}`")]
    InvalidMetaKey(String),
}

/// Validated inbound `notifications/claude/channel` notification.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct InboundChannelNotice {
    pub server_name: String,
    pub content: String,
    pub meta: BTreeMap<String, String>,
    pub raw_message_id: Option<String>,
}

/// Envelope stored alongside queued items so provenance and dual-epoch checks survive queueing.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct VelluxQueueEnvelope {
    pub delivery_id: String,
    pub provenance: InputProvenance,
    pub binding_epoch: Option<ChannelBindingEpoch>,
}

impl VelluxQueueEnvelope {
    #[must_use]
    pub fn for_channel(notice: &InboundChannelNotice, epoch: ChannelBindingEpoch) -> Self {
        Self {
            delivery_id: Uuid::new_v4().to_string(),
            provenance: InputProvenance::ExternalChannel {
                server_name: notice.server_name.clone(),
                raw_message_id: notice.raw_message_id.clone(),
            },
            binding_epoch: Some(epoch),
        }
    }

    #[must_use]
    pub fn for_unattributed_queue() -> Self {
        Self {
            delivery_id: Uuid::new_v4().to_string(),
            provenance: InputProvenance::UnattributedQueue,
            binding_epoch: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueAdmissionDecision {
    AdmitAutoWakeup(VelluxQueueEnvelope),
    ManualClaimOnly { reason: String },
}

/// Governs admission of an unattributed upstream `codex queue` item according to `[vellux.channels]`.
#[must_use]
pub fn admit_unattributed_queue_item(cfg: &VelluxChannelsConfig) -> QueueAdmissionDecision {
    if cfg.allow_unattributed_queue_wakeup {
        QueueAdmissionDecision::AdmitAutoWakeup(VelluxQueueEnvelope::for_unattributed_queue())
    } else {
        QueueAdmissionDecision::ManualClaimOnly {
            reason: "allow_unattributed_queue_wakeup is disabled; unattributed queue items require explicit manual claim".to_string(),
        }
    }
}

fn is_valid_meta_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 64
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
}

/// Parses and validates an inbound `notifications/claude/channel` JSON-RPC payload.
/// `content` is required; `meta` and `meta.message_id` are optional
/// (compatible with Claude Code MCP channel notifications).
pub fn parse_channel_notice(
    server_name: impl Into<String>,
    params: &Value,
) -> Result<InboundChannelNotice, NoticeError> {
    let obj = params.as_object().ok_or(NoticeError::ParamsNotObject)?;
    let content = obj
        .get("content")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(NoticeError::MissingContent)?
        .to_string();

    let mut meta = BTreeMap::new();
    if let Some(meta_val) = obj.get("meta")
        && !meta_val.is_null()
    {
        let meta_obj = meta_val.as_object().ok_or(NoticeError::InvalidMetaObject)?;
        for (k, v) in meta_obj {
            if !is_valid_meta_key(k) {
                return Err(NoticeError::InvalidMetaKey(k.clone()));
            }
            let val_str = v.as_str().ok_or(NoticeError::InvalidMetaObject)?;
            meta.insert(k.clone(), val_str.to_string());
        }
    }

    let raw_message_id = meta.get("message_id").cloned();
    Ok(InboundChannelNotice {
        server_name: server_name.into(),
        content,
        meta,
        raw_message_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_notice_with_optional_meta_and_rejects_bad_keys() {
        let minimal = parse_channel_notice("demo-channel", &json!({ "content": "hello" }));
        assert!(minimal.is_ok());

        let bad = parse_channel_notice(
            "demo-channel",
            &json!({ "content": "hi", "meta": { "bad key\n": "x" } }),
        );
        assert!(matches!(bad, Err(NoticeError::InvalidMetaKey(_))));
    }

    #[test]
    fn unattributed_queue_wakeup_defaults_enabled_and_can_be_disabled() {
        let default_cfg = VelluxChannelsConfig::default();
        assert!(matches!(
            admit_unattributed_queue_item(&default_cfg),
            QueueAdmissionDecision::AdmitAutoWakeup(env)
                if env.provenance == InputProvenance::UnattributedQueue
                    && !env.provenance.can_grant_user_authorization()
        ));

        let strict_cfg = VelluxChannelsConfig {
            allow_unattributed_queue_wakeup: false,
            ..Default::default()
        };
        assert!(matches!(
            admit_unattributed_queue_item(&strict_cfg),
            QueueAdmissionDecision::ManualClaimOnly { .. }
        ));
    }
}
