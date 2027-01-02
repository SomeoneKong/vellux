use chrono::Utc;
use vellux_core::InteractionMode;
use vellux_core::PendingDeliveryRecord;
use vellux_core::derive_delivery_id;
use vellux_memory::SaveHoldOutcome;
use vellux_memory::SaveHoldQueue;

use crate::worktree_guard::WorktreeInspection;
use crate::worktree_guard::WorktreeOutcomeAction;
use crate::worktree_guard::decide_worktree_action;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubagentExecutionEnd {
    Completed,
    Failed,
    Cancelled,
    TimedOut,
}

/// Parameters for strict sequential 3-stage subagent finalization (O4 -> O3 -> O8 -> D11).
#[derive(Debug, Clone)]
pub struct FinalizationRequest {
    pub agent_id: String,
    pub execution_attempt_id: String,
    pub event_seq: u64,
    pub parent_thread_id: String,
    pub end_reason: SubagentExecutionEnd,
    pub worktree: Option<WorktreeInspection>,
    pub parent_mode: InteractionMode,
    pub cleanup_permitted: bool,
    pub summary: String,
}

/// Result of running strict sequential 3-stage finalization (O4 -> O3 -> O8 -> D11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalizationReport {
    pub agent_id: String,
    pub end_reason: SubagentExecutionEnd,
    pub save_hold_outcomes: Vec<(String, SaveHoldOutcome)>,
    pub worktree_action: Option<WorktreeOutcomeAction>,
    pub delivery_record: PendingDeliveryRecord,
}

/// Orchestrates strict sequential subagent finalization:
/// 1. Settle all O3 Save Hold proposals (including `PartialCommitted`, never cleaning worktree yet)
/// 2. Inspect & decide O8 worktree disposition
/// 3. Emit durable idempotent D11 `PendingDeliveryRecord` (confirmed only after parent history write)
pub struct SubagentFinalizer;

impl SubagentFinalizer {
    /// Executes Stage 1 -> Stage 2 -> Stage 3 strictly in sequence.
    pub fn finalize<F>(
        req: FinalizationRequest,
        save_hold: &mut SaveHoldQueue,
        settle_save_hold: F,
    ) -> FinalizationReport
    where
        F: FnOnce(&mut SaveHoldQueue),
    {
        // Stage 1: Settle O3 Save Hold completely before touching O8
        match req.end_reason {
            SubagentExecutionEnd::Completed => settle_save_hold(save_hold),
            SubagentExecutionEnd::Failed
            | SubagentExecutionEnd::Cancelled
            | SubagentExecutionEnd::TimedOut => {
                save_hold.discard_unwritten();
            }
        }
        debug_assert!(save_hold.all_settled());

        let wrote_memory = save_hold.any_wrote_to_disk();
        let save_hold_outcomes: Vec<(String, SaveHoldOutcome)> = save_hold
            .entries()
            .iter()
            .map(|e| (e.entry_id.clone(), e.outcome.clone()))
            .collect();

        // Stage 2: Inspect O8 worktree with updated Stage 1 memory-write flag
        let worktree_action = req.worktree.map(|mut insp| {
            insp.save_hold_wrote_to_disk |= wrote_memory;
            decide_worktree_action(&insp, req.parent_mode, req.cleanup_permitted)
        });

        let artifacts_note = worktree_action.as_ref().map(|a| format!("{a:?}"));

        // Stage 3: Build durable D11 delivery record with deterministic attempt/event ID
        let delivery_id = derive_delivery_id(
            &req.parent_thread_id,
            &req.agent_id,
            &req.execution_attempt_id,
            req.event_seq,
        );
        let delivery_record = PendingDeliveryRecord {
            delivery_id,
            agent_id: req.agent_id.clone(),
            execution_attempt_id: req.execution_attempt_id,
            event_seq: req.event_seq,
            parent_thread_id: req.parent_thread_id,
            summary: req.summary,
            artifacts_note,
            confirmed_in_parent_history: false,
            created_at: Utc::now(),
        };

        FinalizationReport {
            agent_id: req.agent_id,
            end_reason: req.end_reason,
            save_hold_outcomes,
            worktree_action,
            delivery_record,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use vellux_memory::CommitOutcome;
    use vellux_memory::GitBasis;
    use vellux_memory::MemoryProposal;
    use vellux_memory::PartialCommitSummary;

    use super::*;

    #[test]
    fn partial_commit_in_stage_1_prevents_worktree_cleanup_in_stage_2() {
        let mut queue = SaveHoldQueue::default();
        let prop = MemoryProposal {
            proposal_id: "p1".to_string(),
            producer: "agent-1".to_string(),
            git_basis: GitBasis {
                worktree_root: PathBuf::from("D:/wt/1"),
                git_branch: "main".to_string(),
                git_head_oid: "oid-1".to_string(),
            },
            base_index_hash: None,
            base_topic_hashes: BTreeMap::new(),
            ops: Vec::new(),
            is_user_explicit: false,
        };
        assert!(queue.stage("e1", prop).is_ok());

        let wt = WorktreeInspection {
            agent_id: "agent-1".to_string(),
            worktree_path: PathBuf::from("D:/wt/1"),
            base_commit_oid: "oid-1".to_string(),
            current_head_oid: "oid-1".to_string(),
            has_uncommitted_changes: false,
            has_untracked_files: false,
            save_hold_wrote_to_disk: false,
        };

        let report = SubagentFinalizer::finalize(
            FinalizationRequest {
                agent_id: "agent-1".to_string(),
                execution_attempt_id: "attempt-1".to_string(),
                event_seq: 1,
                parent_thread_id: "parent-1".to_string(),
                end_reason: SubagentExecutionEnd::Completed,
                worktree: Some(wt),
                parent_mode: InteractionMode::Default,
                cleanup_permitted: true,
                summary: "done".to_string(),
            },
            &mut queue,
            |q| {
                q.apply_commit_outcome(
                    "e1",
                    CommitOutcome::PartialCommitted {
                        summary: PartialCommitSummary {
                            applied_topics: vec!["a.md".to_string()],
                            failed_topics: vec![("b.md".to_string(), "io err".to_string())],
                            mutated_stages: vec!["topic:a.md".to_string()],
                        },
                        recovery_ref: "p1".to_string(),
                    },
                );
            },
        );

        assert!(matches!(
            report.worktree_action,
            Some(WorktreeOutcomeAction::RetainWithDirtyArtifacts { .. })
        ));
        assert!(!report.delivery_record.confirmed_in_parent_history);

        let expected_id = derive_delivery_id("parent-1", "agent-1", "attempt-1", 1);
        assert_eq!(report.delivery_record.delivery_id, expected_id);
        assert_ne!(
            expected_id,
            derive_delivery_id("parent-1", "agent-1", "attempt-1", 2)
        );
    }
}
