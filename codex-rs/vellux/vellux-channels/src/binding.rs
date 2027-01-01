use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use uuid::Uuid;
use vellux_core::ChannelBindingEpoch;

/// Negotiated MCP experimental channel capabilities for one server.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChannelCapabilities {
    pub channel: bool,
    pub permission: bool,
}

/// Active process-local binding for one MCP channel server (D6).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ChannelBinding {
    pub session_instance_id: String,
    pub server_name: String,
    pub thread_id: String,
    pub session_epoch: u64,
    pub binding_epoch: u64,
    pub capabilities: ChannelCapabilities,
    pub external_registered: bool,
    pub active: bool,
}

/// Readiness state displayed to users / callers (prevents false-online status).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelReadiness {
    Ready,
    BlockedBySessionStart,
    UnregisteredLimited,
    Unavailable,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum BindingValidationError {
    #[error(
        "queued item session instance `{item_instance}` does not match active runtime `{current_instance}`"
    )]
    StaleSessionInstance {
        item_instance: String,
        current_instance: String,
    },
    #[error("queued item thread `{expected}` does not match active thread `{actual}`")]
    ThreadMismatch { expected: String, actual: String },
    #[error("queued item session_epoch {item_epoch} is stale (current: {current_epoch})")]
    StaleSessionEpoch { item_epoch: u64, current_epoch: u64 },
    #[error("no active binding for server `{server_name}`")]
    BindingMissing { server_name: String },
    #[error(
        "queued item binding_epoch {item_epoch} for server `{server_name}` is stale (current: {current_epoch})"
    )]
    StaleBindingEpoch {
        server_name: String,
        item_epoch: u64,
        current_epoch: u64,
    },
    #[error("component approval (O7a) for server `{server_name}` is no longer valid")]
    ComponentNotApproved { server_name: String },
}

/// Process-local channel binding table separating per-boot `session_instance_id`,
/// `session_epoch`, and per-server `binding_epoch`.
#[derive(Debug, Clone)]
pub struct ChannelBindingTable {
    session_instance_id: String,
    current_thread_id: String,
    current_session_epoch: u64,
    next_binding_epochs: BTreeMap<String, u64>,
    bindings: BTreeMap<String, ChannelBinding>,
    session_start_completed: bool,
    session_start_blocked: bool,
}

impl ChannelBindingTable {
    #[must_use]
    pub fn new(thread_id: impl Into<String>) -> Self {
        Self {
            session_instance_id: Uuid::new_v4().to_string(),
            current_thread_id: thread_id.into(),
            current_session_epoch: 1,
            next_binding_epochs: BTreeMap::new(),
            bindings: BTreeMap::new(),
            session_start_completed: false,
            session_start_blocked: false,
        }
    }

    #[must_use]
    pub fn session_instance_id(&self) -> &str {
        &self.session_instance_id
    }

    #[must_use]
    pub fn current_thread_id(&self) -> &str {
        &self.current_thread_id
    }

    #[must_use]
    pub fn current_session_epoch(&self) -> u64 {
        self.current_session_epoch
    }

    /// Records the result of eager `SessionStart` hooks.
    pub fn mark_session_start_outcome(&mut self, blocked: bool) {
        self.session_start_completed = true;
        self.session_start_blocked = blocked;
        if blocked {
            self.invalidate_all_bindings();
        }
    }

    /// Registers or rebinds a single MCP server within the current session.
    /// Rebinding Server A increments ONLY Server A's `binding_epoch`, leaving Server B intact.
    pub fn bind_server(
        &mut self,
        server_name: impl Into<String>,
        capabilities: ChannelCapabilities,
        external_registered: bool,
    ) -> ChannelBinding {
        let server_name = server_name.into();
        let next_epoch = self
            .next_binding_epochs
            .entry(server_name.clone())
            .and_modify(|e| *e += 1)
            .or_insert(1);
        let binding = ChannelBinding {
            session_instance_id: self.session_instance_id.clone(),
            server_name: server_name.clone(),
            thread_id: self.current_thread_id.clone(),
            session_epoch: self.current_session_epoch,
            binding_epoch: *next_epoch,
            capabilities,
            external_registered,
            active: capabilities.channel && !self.session_start_blocked,
        };
        self.bindings.insert(server_name, binding.clone());
        binding
    }

    /// Records external registration confirmation ONLY when the receipt matches the active
    /// `(session_instance_id, thread_id, session_epoch, server_name, binding_epoch)`.
    /// Late receipts from a prior reconnect or session cannot mark a new binding registered.
    pub fn set_external_registered(
        &mut self,
        epoch: &ChannelBindingEpoch,
        registered: bool,
    ) -> Result<(), BindingValidationError> {
        self.validate_epoch(epoch, /*component_approved*/ true)?;
        if let Some(binding) = self.bindings.get_mut(&epoch.server_name) {
            binding.external_registered = registered;
            Ok(())
        } else {
            Err(BindingValidationError::BindingMissing {
                server_name: epoch.server_name.clone(),
            })
        }
    }

    /// Unbinds one server without affecting other servers in the same session.
    pub fn unbind_server(&mut self, server_name: &str) {
        if let Some(binding) = self.bindings.get_mut(server_name) {
            binding.active = false;
        }
    }

    /// Invalidates all bindings and advances `session_epoch` (on `/clear`, session switch, or fork).
    pub fn advance_session(&mut self, new_thread_id: impl Into<String>) {
        self.current_thread_id = new_thread_id.into();
        self.current_session_epoch += 1;
        self.invalidate_all_bindings();
        self.session_start_completed = false;
        self.session_start_blocked = false;
    }

    fn invalidate_all_bindings(&mut self) {
        for binding in self.bindings.values_mut() {
            binding.active = false;
        }
    }

    #[must_use]
    pub fn get(&self, server_name: &str) -> Option<&ChannelBinding> {
        self.bindings.get(server_name)
    }

    /// Returns the sole active binding on this session when exactly one channel server is bound.
    #[must_use]
    pub fn single_active_binding(&self) -> Option<&ChannelBinding> {
        let mut active = self.bindings.values().filter(|b| b.active);
        let first = active.next()?;
        if active.next().is_some() {
            None
        } else {
            Some(first)
        }
    }

    /// Computes readiness requiring capability negotiation, root thread match,
    /// `SessionStart` non-block, AND confirmed external registration (e.g. external channel bridge).
    #[must_use]
    pub fn readiness(&self, server_name: &str) -> ChannelReadiness {
        if self.session_start_blocked {
            return ChannelReadiness::BlockedBySessionStart;
        }
        let Some(binding) = self.bindings.get(server_name) else {
            return ChannelReadiness::Unavailable;
        };
        if !binding.active || !binding.capabilities.channel {
            return ChannelReadiness::Unavailable;
        }
        if !self.session_start_completed || !binding.external_registered {
            return ChannelReadiness::UnregisteredLimited;
        }
        ChannelReadiness::Ready
    }

    /// Dual-epoch validation executed both at enqueue and again right before dequeue consumption.
    pub fn validate_epoch(
        &self,
        epoch: &ChannelBindingEpoch,
        component_approved: bool,
    ) -> Result<(), BindingValidationError> {
        if epoch.session_instance_id != self.session_instance_id {
            return Err(BindingValidationError::StaleSessionInstance {
                item_instance: epoch.session_instance_id.clone(),
                current_instance: self.session_instance_id.clone(),
            });
        }
        if epoch.thread_id != self.current_thread_id {
            return Err(BindingValidationError::ThreadMismatch {
                expected: epoch.thread_id.clone(),
                actual: self.current_thread_id.clone(),
            });
        }
        if epoch.session_epoch != self.current_session_epoch {
            return Err(BindingValidationError::StaleSessionEpoch {
                item_epoch: epoch.session_epoch,
                current_epoch: self.current_session_epoch,
            });
        }
        let Some(binding) = self.bindings.get(&epoch.server_name).filter(|b| b.active) else {
            return Err(BindingValidationError::BindingMissing {
                server_name: epoch.server_name.clone(),
            });
        };
        if epoch.binding_epoch != binding.binding_epoch {
            return Err(BindingValidationError::StaleBindingEpoch {
                server_name: epoch.server_name.clone(),
                item_epoch: epoch.binding_epoch,
                current_epoch: binding.binding_epoch,
            });
        }
        if !component_approved {
            return Err(BindingValidationError::ComponentNotApproved {
                server_name: epoch.server_name.clone(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebinding_server_a_does_not_invalidate_server_b() {
        let mut table = ChannelBindingTable::new("thread-1");
        table.mark_session_start_outcome(false);
        let a1 = table.bind_server(
            "server-a",
            ChannelCapabilities {
                channel: true,
                permission: false,
            },
            true,
        );
        let b1 = table.bind_server(
            "server-b",
            ChannelCapabilities {
                channel: true,
                permission: false,
            },
            true,
        );

        let a_epoch_old = ChannelBindingEpoch {
            session_instance_id: a1.session_instance_id,
            thread_id: a1.thread_id,
            session_epoch: a1.session_epoch,
            server_name: a1.server_name,
            binding_epoch: a1.binding_epoch,
        };
        let b_epoch = ChannelBindingEpoch {
            session_instance_id: b1.session_instance_id,
            thread_id: b1.thread_id,
            session_epoch: b1.session_epoch,
            server_name: b1.server_name,
            binding_epoch: b1.binding_epoch,
        };

        // Reconnect server-a only
        let a2 = table.bind_server(
            "server-a",
            ChannelCapabilities {
                channel: true,
                permission: false,
            },
            true,
        );
        assert_eq!(a2.binding_epoch, 2);
        assert!(matches!(
            table.validate_epoch(&a_epoch_old, true),
            Err(BindingValidationError::StaleBindingEpoch { .. })
        ));
        assert!(table.validate_epoch(&b_epoch, true).is_ok());
    }

    #[test]
    fn advancing_session_invalidates_all_servers_and_unregistered_shows_limited() {
        let mut table = ChannelBindingTable::new("thread-1");
        table.mark_session_start_outcome(false);
        let b = table.bind_server(
            "demo-channel",
            ChannelCapabilities {
                channel: true,
                permission: true,
            },
            false,
        );
        let epoch = ChannelBindingEpoch {
            session_instance_id: b.session_instance_id.clone(),
            thread_id: b.thread_id.clone(),
            session_epoch: b.session_epoch,
            server_name: b.server_name.clone(),
            binding_epoch: b.binding_epoch,
        };
        assert_eq!(
            table.readiness("demo-channel"),
            ChannelReadiness::UnregisteredLimited
        );
        assert!(table.set_external_registered(&epoch, true).is_ok());
        assert_eq!(table.readiness("demo-channel"), ChannelReadiness::Ready);

        // Reconnect demo-channel -> late receipt from epoch 1 MUST NOT mark epoch 2 registered
        let _b2 = table.bind_server(
            "demo-channel",
            ChannelCapabilities {
                channel: true,
                permission: true,
            },
            false,
        );
        assert_eq!(
            table.readiness("demo-channel"),
            ChannelReadiness::UnregisteredLimited
        );
        assert!(matches!(
            table.set_external_registered(&epoch, true),
            Err(BindingValidationError::StaleBindingEpoch { .. })
        ));
        assert_eq!(
            table.readiness("demo-channel"),
            ChannelReadiness::UnregisteredLimited
        );

        table.advance_session("thread-2");
        assert!(matches!(
            table.validate_epoch(&epoch, true),
            Err(BindingValidationError::ThreadMismatch { .. })
        ));
    }

    #[test]
    fn cold_restart_rejects_pre_crash_first_epoch_binding() {
        let mut before_crash = ChannelBindingTable::new("thread-1");
        before_crash.mark_session_start_outcome(false);
        let b_old = before_crash.bind_server(
            "demo-channel",
            ChannelCapabilities {
                channel: true,
                permission: false,
            },
            true,
        );
        let old_epoch = ChannelBindingEpoch {
            session_instance_id: b_old.session_instance_id,
            thread_id: b_old.thread_id,
            session_epoch: b_old.session_epoch,
            server_name: b_old.server_name,
            binding_epoch: b_old.binding_epoch,
        };

        let mut after_restart = ChannelBindingTable::new("thread-1");
        after_restart.mark_session_start_outcome(false);
        let _b_new = after_restart.bind_server(
            "demo-channel",
            ChannelCapabilities {
                channel: true,
                permission: false,
            },
            true,
        );
        assert!(matches!(
            after_restart.validate_epoch(&old_epoch, true),
            Err(BindingValidationError::StaleSessionInstance { .. })
        ));
    }
}
