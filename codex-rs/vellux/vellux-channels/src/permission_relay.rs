use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;
use vellux_core::VelluxChannelsConfig;

use crate::binding::ChannelBindingTable;

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PermissionBehavior {
    Allow,
    Deny,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct RemotePermissionReply {
    pub request_id: String,
    pub server_name: String,
    pub behavior: PermissionBehavior,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionDecisionOutcome {
    Accepted(PermissionBehavior),
    Ignored { reason: &'static str },
}

#[derive(Debug, Clone)]
struct PendingApproval {
    session_epoch: u64,
    eligible_servers: BTreeMap<String, u64>,
    recused_servers: BTreeSet<String>,
    resolved: bool,
}

/// Optional permission relay guard with strict origin recusal and first-decision-wins semantics.
#[derive(Debug, Default)]
pub struct PermissionRelayGuard {
    pending: BTreeMap<String, PendingApproval>,
}

impl PermissionRelayGuard {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a pending approval and returns the list of independent authorized servers
    /// eligible to receive `notifications/claude/channel/permission_request`.
    pub fn open_request(
        &mut self,
        request_id: impl Into<String>,
        cfg: &VelluxChannelsConfig,
        bindings: &ChannelBindingTable,
        origin_recusal_servers: &[String],
    ) -> Vec<String> {
        let request_id = request_id.into();
        let recused: BTreeSet<String> = origin_recusal_servers.iter().cloned().collect();
        let mut eligible = BTreeMap::new();

        if cfg.allow_permission_requests {
            for server in &cfg.allowed_permission_servers {
                if recused.contains(server) {
                    continue;
                }
                if let Some(binding) = bindings.get(server)
                    && binding.active
                    && binding.capabilities.permission
                {
                    eligible.insert(server.clone(), binding.binding_epoch);
                }
            }
        }

        let targets: Vec<String> = eligible.keys().cloned().collect();
        self.pending.insert(
            request_id,
            PendingApproval {
                session_epoch: bindings.current_session_epoch(),
                eligible_servers: eligible,
                recused_servers: recused,
                resolved: false,
            },
        );
        targets
    }

    /// Marks the approval resolved locally, cancelled, or invalidated by Hook rewrite/tightening.
    pub fn resolve_or_invalidate(&mut self, request_id: &str) {
        if let Some(entry) = self.pending.get_mut(request_id) {
            entry.resolved = true;
        }
    }

    /// Evaluates an incoming `notifications/claude/channel/permission` reply.
    pub fn handle_remote_reply(
        &mut self,
        reply: &RemotePermissionReply,
        bindings: &ChannelBindingTable,
    ) -> PermissionDecisionOutcome {
        let Some(entry) = self.pending.get_mut(&reply.request_id) else {
            return PermissionDecisionOutcome::Ignored {
                reason: "unknown request_id",
            };
        };
        if entry.resolved {
            return PermissionDecisionOutcome::Ignored {
                reason: "request already resolved or invalidated",
            };
        }
        if entry.session_epoch != bindings.current_session_epoch() {
            entry.resolved = true;
            return PermissionDecisionOutcome::Ignored {
                reason: "session_epoch changed",
            };
        }
        if entry.recused_servers.contains(&reply.server_name) {
            return PermissionDecisionOutcome::Ignored {
                reason: "origin server is recused from approving its own operation",
            };
        }
        let Some(&expected_binding_epoch) = entry.eligible_servers.get(&reply.server_name) else {
            return PermissionDecisionOutcome::Ignored {
                reason: "server not eligible for this permission request",
            };
        };
        let Some(active_binding) = bindings.get(&reply.server_name).filter(|b| b.active) else {
            return PermissionDecisionOutcome::Ignored {
                reason: "server binding no longer active",
            };
        };
        if active_binding.binding_epoch != expected_binding_epoch {
            return PermissionDecisionOutcome::Ignored {
                reason: "server rebound after permission request was issued",
            };
        }

        entry.resolved = true;
        PermissionDecisionOutcome::Accepted(reply.behavior)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binding::ChannelCapabilities;

    #[test]
    fn enforces_origin_recusal_and_invalidates_late_remote_replies() {
        let mut bindings = ChannelBindingTable::new("t1");
        bindings.mark_session_start_outcome(false);
        bindings.bind_server(
            "origin-srv",
            ChannelCapabilities {
                channel: true,
                permission: true,
            },
            true,
        );
        bindings.bind_server(
            "approver-srv",
            ChannelCapabilities {
                channel: true,
                permission: true,
            },
            true,
        );

        let cfg = VelluxChannelsConfig {
            allow_unattributed_queue_wakeup: true,
            allow_permission_requests: true,
            allowed_permission_servers: vec!["origin-srv".to_string(), "approver-srv".to_string()],
            ..Default::default()
        };

        let mut guard = PermissionRelayGuard::new();
        let targets = guard.open_request("req-1", &cfg, &bindings, &["origin-srv".to_string()]);
        assert_eq!(targets, vec!["approver-srv".to_string()]);

        // Origin server attempting self-approval is rejected
        let self_reply = RemotePermissionReply {
            request_id: "req-1".to_string(),
            server_name: "origin-srv".to_string(),
            behavior: PermissionBehavior::Allow,
        };
        assert!(matches!(
            guard.handle_remote_reply(&self_reply, &bindings),
            PermissionDecisionOutcome::Ignored { .. }
        ));

        // Independent approver wins
        let ok_reply = RemotePermissionReply {
            request_id: "req-1".to_string(),
            server_name: "approver-srv".to_string(),
            behavior: PermissionBehavior::Allow,
        };
        assert_eq!(
            guard.handle_remote_reply(&ok_reply, &bindings),
            PermissionDecisionOutcome::Accepted(PermissionBehavior::Allow)
        );

        // Late second reply ignored
        assert!(matches!(
            guard.handle_remote_reply(&ok_reply, &bindings),
            PermissionDecisionOutcome::Ignored { .. }
        ));
    }
}
