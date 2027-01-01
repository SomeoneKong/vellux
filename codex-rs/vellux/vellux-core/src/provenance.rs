use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

/// Non-forgeable provenance attached to every queued item, turn input, and action record.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InputProvenance {
    InteractiveUser,
    HeadlessClient,
    ExternalChannel {
        server_name: String,
        raw_message_id: Option<String>,
    },
    /// Upstream `codex queue` item without structured channel provenance.
    /// Permitted to auto-wake when `allow_unattributed_queue_wakeup = true`,
    /// but never treated as user authorization evidence.
    UnattributedQueue,
    SubagentReport {
        agent_id: String,
    },
    BackgroundShell {
        task_id: String,
    },
    MonitorEvent {
        monitor_id: String,
    },
    CronSchedule {
        job_id: String,
    },
    WorkflowEvent {
        workflow_id: String,
    },
    SystemHook {
        hook_name: String,
    },
}

impl InputProvenance {
    /// Only direct user / headless controller inputs may act as authorization evidence.
    #[must_use]
    pub fn can_grant_user_authorization(&self) -> bool {
        matches!(self, Self::InteractiveUser | Self::HeadlessClient)
    }

    /// Returns `true` for external or unattributed sources that must never escalate privileges.
    #[must_use]
    pub fn is_external_untrusted(&self) -> bool {
        matches!(
            self,
            Self::ExternalChannel { .. } | Self::UnattributedQueue
        )
    }

    /// Returns the originating external server name if this input came from a channel.
    #[must_use]
    pub fn channel_server(&self) -> Option<&str> {
        match self {
            Self::ExternalChannel { server_name, .. } => Some(server_name.as_str()),
            _ => None,
        }
    }
}

/// Dual-epoch binding identity for queued external items (V6).
///
/// `session_instance_id` is a per-process boot UUID preventing cold-restart epoch collisions.
/// `session_epoch` increments on session switch / `/clear`.
/// `binding_epoch` increments per-server on reconnect / re-grant within the same session.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema)]
pub struct ChannelBindingEpoch {
    pub session_instance_id: String,
    pub thread_id: String,
    pub session_epoch: u64,
    pub server_name: String,
    pub binding_epoch: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_and_unattributed_inputs_cannot_grant_authorization() {
        assert!(InputProvenance::InteractiveUser.can_grant_user_authorization());
        assert!(InputProvenance::HeadlessClient.can_grant_user_authorization());
        assert!(!InputProvenance::UnattributedQueue.can_grant_user_authorization());
        assert!(
            !InputProvenance::ExternalChannel {
                server_name: "demo-channel".to_string(),
                raw_message_id: Some("m1".to_string()),
            }
            .can_grant_user_authorization()
        );
        assert!(InputProvenance::UnattributedQueue.is_external_untrusted());
    }
}
