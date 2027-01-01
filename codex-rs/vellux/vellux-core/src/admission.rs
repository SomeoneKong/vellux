use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

use crate::config::VelluxChannelsConfig;
use crate::provenance::InputProvenance;

pub const DEFAULT_MAX_CONSECUTIVE_AUTO_TURNS: usize = 12;

/// Unified execution ownership inherited by all derived executions (subagents, skills,
/// workflows, background jobs, and auxiliary requests).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ExecutionOwnership {
    pub root_run_id: String,
    pub parent_attempt_id: Option<String>,
    pub attempt_id: String,
    pub worktree_root: PathBuf,
    pub provenance: InputProvenance,
    pub cancellation_epoch: u64,
}

impl ExecutionOwnership {
    #[must_use]
    pub fn derive_child(
        &self,
        child_attempt_id: impl Into<String>,
        worktree_root: PathBuf,
        provenance: InputProvenance,
    ) -> Self {
        Self {
            root_run_id: self.root_run_id.clone(),
            parent_attempt_id: Some(self.attempt_id.clone()),
            attempt_id: child_attempt_id.into(),
            worktree_root,
            provenance,
            cancellation_epoch: self.cancellation_epoch,
        }
    }
}

/// One pending automated wakeup item submitted to the root session admission controller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingAutoInput {
    pub delivery_id: String,
    /// Stable producer key used for per-source single-in-flight coalescing
    /// (e.g. `monitor:build`, `cron:job-1`, `subagent:a1`, `channel:demo-channel`, `queue:unattributed`).
    pub source_key: String,
    pub provenance: InputProvenance,
    pub payload: String,
    /// When `true`, a newer event from the same `source_key` replaces the queued one
    /// (used for continuous Monitor/Cron sources).
    pub coalesce_by_source: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AutoAdmissionVerdict {
    Admitted(PendingAutoInput),
    DeferredBusy,
    DeferredApprovalActive,
    PausedByUserInterrupt,
    PausedAutoTurnBudgetExceeded { limit: usize },
    ManualClaimRequired,
    Empty,
}

/// Unified root-session turn admission controller coordinating user turns, subagent notifications,
/// background shell/monitor/cron/workflow events, and queue/channel messages.
#[derive(Debug, Clone)]
pub struct RootTurnAdmissionController {
    turn_active: bool,
    approval_overlay_active: bool,
    paused_by_interrupt: bool,
    consecutive_auto_turns: usize,
    max_consecutive_auto_turns: usize,
    pending_order: VecDeque<String>,
    pending_items: BTreeMap<String, PendingAutoInput>,
}

impl Default for RootTurnAdmissionController {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_CONSECUTIVE_AUTO_TURNS)
    }
}

impl RootTurnAdmissionController {
    #[must_use]
    pub fn new(max_consecutive_auto_turns: usize) -> Self {
        Self {
            turn_active: false,
            approval_overlay_active: false,
            paused_by_interrupt: false,
            consecutive_auto_turns: 0,
            max_consecutive_auto_turns: max_consecutive_auto_turns.max(1),
            pending_order: VecDeque::new(),
            pending_items: BTreeMap::new(),
        }
    }

    pub fn set_turn_active(&mut self, active: bool) {
        self.turn_active = active;
    }

    pub fn set_approval_overlay_active(&mut self, active: bool) {
        self.approval_overlay_active = active;
    }

    /// Marks root session interrupted by user; pauses all automatic wakeups until explicit resume or user turn.
    pub fn on_user_interrupt(&mut self) {
        self.paused_by_interrupt = true;
    }

    /// Genuine interactive user or headless client turn clears interrupt pause and resets auto-turn budget.
    pub fn on_genuine_user_turn(&mut self) {
        self.paused_by_interrupt = false;
        self.consecutive_auto_turns = 0;
    }

    pub fn resume_auto_wakeups(&mut self) {
        self.paused_by_interrupt = false;
        self.consecutive_auto_turns = 0;
    }

    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.paused_by_interrupt
    }

    #[must_use]
    pub fn consecutive_auto_turns(&self) -> usize {
        self.consecutive_auto_turns
    }

    #[must_use]
    pub fn pending_len(&self) -> usize {
        self.pending_items.len()
    }

    /// Enqueues an automated event with optional per-source coalescing (single in-flight per continuous source).
    pub fn enqueue(&mut self, item: PendingAutoInput) {
        let key = if item.coalesce_by_source {
            format!("src:{}", item.source_key)
        } else {
            format!("id:{}", item.delivery_id)
        };
        if let Some(existing) = self.pending_items.get_mut(&key) {
            *existing = item;
        } else {
            self.pending_order.push_back(key.clone());
            self.pending_items.insert(key, item);
        }
    }

    /// Cancels all queued events originating from `source_key` (e.g. after `CronDelete` or `TaskStop`).
    pub fn cancel_source(&mut self, source_key: &str) -> usize {
        let before = self.pending_items.len();
        self.pending_items
            .retain(|_, item| item.source_key != source_key);
        self.pending_order
            .retain(|key| self.pending_items.contains_key(key));
        before.saturating_sub(self.pending_items.len())
    }

    /// Evaluates whether the next automated event may start a root turn now.
    pub fn try_admit_next(&mut self, channels_cfg: &VelluxChannelsConfig) -> AutoAdmissionVerdict {
        if self.turn_active {
            return AutoAdmissionVerdict::DeferredBusy;
        }
        if self.approval_overlay_active {
            return AutoAdmissionVerdict::DeferredApprovalActive;
        }
        if self.paused_by_interrupt {
            return AutoAdmissionVerdict::PausedByUserInterrupt;
        }
        if self.consecutive_auto_turns >= self.max_consecutive_auto_turns {
            return AutoAdmissionVerdict::PausedAutoTurnBudgetExceeded {
                limit: self.max_consecutive_auto_turns,
            };
        }

        let mut skipped_unattributed = false;
        let len = self.pending_order.len();
        for _ in 0..len {
            let Some(key) = self.pending_order.pop_front() else {
                break;
            };
            let Some(item) = self.pending_items.remove(&key) else {
                continue;
            };
            if item.provenance == InputProvenance::UnattributedQueue
                && !channels_cfg.allow_unattributed_queue_wakeup
            {
                // Keep queued for explicit manual claim without starving attributed items.
                self.pending_order.push_back(key.clone());
                self.pending_items.insert(key, item);
                skipped_unattributed = true;
                continue;
            }
            self.turn_active = true;
            self.consecutive_auto_turns += 1;
            return AutoAdmissionVerdict::Admitted(item);
        }

        if skipped_unattributed {
            AutoAdmissionVerdict::ManualClaimRequired
        } else {
            AutoAdmissionVerdict::Empty
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn auto_item(id: &str, source: &str, prov: InputProvenance, coalesce: bool) -> PendingAutoInput {
        PendingAutoInput {
            delivery_id: id.to_string(),
            source_key: source.to_string(),
            provenance: prov,
            payload: format!("payload-{id}"),
            coalesce_by_source: coalesce,
        }
    }

    #[test]
    fn respects_interrupt_pause_approval_and_auto_turn_budget() {
        let cfg = VelluxChannelsConfig::default();
        let mut ctrl = RootTurnAdmissionController::new(2);

        ctrl.enqueue(auto_item(
            "d1",
            "monitor:build",
            InputProvenance::MonitorEvent {
                monitor_id: "build".to_string(),
            },
            true,
        ));
        // Coalesces into single pending item for monitor:build
        ctrl.enqueue(auto_item(
            "d2",
            "monitor:build",
            InputProvenance::MonitorEvent {
                monitor_id: "build".to_string(),
            },
            true,
        ));
        assert_eq!(ctrl.pending_len(), 1);

        // Approval overlay blocks auto wakeup
        ctrl.set_approval_overlay_active(true);
        assert_eq!(
            ctrl.try_admit_next(&cfg),
            AutoAdmissionVerdict::DeferredApprovalActive
        );
        ctrl.set_approval_overlay_active(false);

        // User interrupt pauses auto wakeups
        ctrl.on_user_interrupt();
        assert_eq!(
            ctrl.try_admit_next(&cfg),
            AutoAdmissionVerdict::PausedByUserInterrupt
        );

        // Genuine user turn clears pause and resets budget
        ctrl.on_genuine_user_turn();
        assert!(matches!(
            ctrl.try_admit_next(&cfg),
            AutoAdmissionVerdict::Admitted(ref item) if item.delivery_id == "d2"
        ));
        ctrl.set_turn_active(false);

        // Second auto turn succeeds; third hits cap
        ctrl.enqueue(auto_item(
            "d3",
            "cron:c1",
            InputProvenance::CronSchedule {
                job_id: "c1".to_string(),
            },
            true,
        ));
        assert!(matches!(
            ctrl.try_admit_next(&cfg),
            AutoAdmissionVerdict::Admitted(_)
        ));
        ctrl.set_turn_active(false);

        ctrl.enqueue(auto_item(
            "d4",
            "cron:c1",
            InputProvenance::CronSchedule {
                job_id: "c1".to_string(),
            },
            true,
        ));
        assert_eq!(
            ctrl.try_admit_next(&cfg),
            AutoAdmissionVerdict::PausedAutoTurnBudgetExceeded { limit: 2 }
        );
    }

    #[test]
    fn strict_queue_flag_defers_unattributed_without_starving_attributed_channel() {
        let strict_cfg = VelluxChannelsConfig {
            allow_unattributed_queue_wakeup: false,
            ..Default::default()
        };
        let mut ctrl = RootTurnAdmissionController::default();
        ctrl.enqueue(auto_item(
            "q1",
            "queue:unattributed",
            InputProvenance::UnattributedQueue,
            false,
        ));
        ctrl.enqueue(auto_item(
            "ch1",
            "channel:demo-channel",
            InputProvenance::ExternalChannel {
                server_name: "demo-channel".to_string(),
                raw_message_id: Some("m1".to_string()),
            },
            false,
        ));

        assert!(matches!(
            ctrl.try_admit_next(&strict_cfg),
            AutoAdmissionVerdict::Admitted(ref item) if item.delivery_id == "ch1"
        ));
        ctrl.set_turn_active(false);
        assert_eq!(
            ctrl.try_admit_next(&strict_cfg),
            AutoAdmissionVerdict::ManualClaimRequired
        );
    }
}
