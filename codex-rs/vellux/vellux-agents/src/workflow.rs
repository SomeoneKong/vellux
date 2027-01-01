use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use vellux_core::TasksMode;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum WorkflowError {
    #[error("Workflow tool is disabled because [vellux].enable_code_mode = false")]
    CodeModeDisabled,
    #[error("workflow `{0}` has no stages")]
    EmptyStages(String),
    #[error("workflow `{0}` is already cancelled or terminal")]
    AlreadyTerminal(String),
    #[error("workflow item `{0}` not found")]
    ItemNotFound(String),
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowItemState {
    Pending,
    Running,
    ConvergingCancel,
    Completed,
    PartialSucceeded,
    Failed,
    Cancelled,
    OutcomeUncertain,
}

impl WorkflowItemState {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed
                | Self::PartialSucceeded
                | Self::Failed
                | Self::Cancelled
                | Self::OutcomeUncertain
        )
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct WorkflowItem {
    pub item_id: String,
    pub stage_index: usize,
    pub prompt: String,
    pub isolated_worktree: Option<PathBuf>,
    pub state: WorkflowItemState,
    pub summary: Option<String>,
    pub retained_branch_or_path: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkflowRunState {
    Running,
    Cancelling,
    Completed,
    PartialSucceeded,
    Failed,
    Cancelled,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct WorkflowSummary {
    pub workflow_id: String,
    pub run_state: WorkflowRunState,
    pub uses_shared_task_graph: bool,
    pub ordered_results: Vec<WorkflowItem>,
}

/// Deterministic stage & `/batch` workflow orchestrator built over native `code-mode` V8 runtime.
/// Produces identical stage progression and ordered aggregation regardless of parallel completion order.
/// On cancellation, never deletes subagent worktrees directly: cancels unstarted items, signals
/// in-flight subagents to complete their own standard finalization sequence, and emits one terminal summary.
#[derive(Debug, Clone)]
pub struct WorkflowOrchestrator {
    workflow_id: String,
    uses_shared_task_graph: bool,
    run_state: WorkflowRunState,
    current_stage: usize,
    total_stages: usize,
    /// Stable declaration order of item IDs guaranteeing deterministic aggregation.
    item_order: Vec<String>,
    items: BTreeMap<String, WorkflowItem>,
}

impl WorkflowOrchestrator {
    pub fn start(
        workflow_id: impl Into<String>,
        enable_code_mode: bool,
        tasks_mode: TasksMode,
        stages: Vec<Vec<(String, String, Option<PathBuf>)>>,
    ) -> Result<Self, WorkflowError> {
        let workflow_id = workflow_id.into();
        if !enable_code_mode {
            return Err(WorkflowError::CodeModeDisabled);
        }
        if stages.is_empty() || stages.iter().all(Vec::is_empty) {
            return Err(WorkflowError::EmptyStages(workflow_id));
        }

        let mut item_order = Vec::new();
        let mut items = BTreeMap::new();
        for (stage_index, stage_items) in stages.iter().enumerate() {
            for (item_id, prompt, worktree) in stage_items {
                item_order.push(item_id.clone());
                items.insert(
                    item_id.clone(),
                    WorkflowItem {
                        item_id: item_id.clone(),
                        stage_index,
                        prompt: prompt.clone(),
                        isolated_worktree: worktree.clone(),
                        state: WorkflowItemState::Pending,
                        summary: None,
                        retained_branch_or_path: None,
                    },
                );
            }
        }

        Ok(Self {
            workflow_id,
            uses_shared_task_graph: tasks_mode == TasksMode::CcTaskGraph,
            run_state: WorkflowRunState::Running,
            current_stage: 0,
            total_stages: stages.len(),
            item_order,
            items,
        })
    }

    /// Returns items ready to dispatch in the current stage in deterministic declaration order.
    pub fn next_stage_dispatch(&mut self) -> Vec<WorkflowItem> {
        if self.run_state != WorkflowRunState::Running {
            return Vec::new();
        }
        let mut dispatch = Vec::new();
        for id in &self.item_order {
            if let Some(item) = self.items.get_mut(id)
                && item.stage_index == self.current_stage
                && item.state == WorkflowItemState::Pending
            {
                item.state = WorkflowItemState::Running;
                dispatch.push(item.clone());
            }
        }
        dispatch
    }

    /// Records a subagent's settled terminal outcome (after subagent finalization) and advances stages
    /// or finishes cancellation convergence once all active items settle.
    pub fn record_item_settled(
        &mut self,
        item_id: &str,
        state: WorkflowItemState,
        summary: Option<String>,
        retained_branch_or_path: Option<String>,
    ) -> Result<(), WorkflowError> {
        let item = self
            .items
            .get_mut(item_id)
            .ok_or_else(|| WorkflowError::ItemNotFound(item_id.to_string()))?;
        item.state = state;
        item.summary = summary;
        item.retained_branch_or_path = retained_branch_or_path;
        self.recompute_run_state();
        Ok(())
    }

    /// Safe cancellation sequence:
    /// 1. Stop admitting new items
    /// 2. Immediately cancel all `Pending` items
    /// 3. Mark all `Running` items `ConvergingCancel` (returning their IDs so subagents run finalization)
    pub fn request_cancel(&mut self) -> Result<Vec<String>, WorkflowError> {
        if matches!(
            self.run_state,
            WorkflowRunState::Completed
                | WorkflowRunState::PartialSucceeded
                | WorkflowRunState::Failed
                | WorkflowRunState::Cancelled
        ) {
            return Err(WorkflowError::AlreadyTerminal(self.workflow_id.clone()));
        }

        self.run_state = WorkflowRunState::Cancelling;
        let mut inflight_to_converge = Vec::new();
        for id in &self.item_order {
            if let Some(item) = self.items.get_mut(id) {
                match item.state {
                    WorkflowItemState::Pending => {
                        item.state = WorkflowItemState::Cancelled;
                    }
                    WorkflowItemState::Running => {
                        item.state = WorkflowItemState::ConvergingCancel;
                        inflight_to_converge.push(id.clone());
                    }
                    _ => {}
                }
            }
        }
        self.recompute_run_state();
        Ok(inflight_to_converge)
    }

    fn recompute_run_state(&mut self) {
        if self.run_state == WorkflowRunState::Cancelling {
            let still_converging = self
                .items
                .values()
                .any(|i| matches!(i.state, WorkflowItemState::ConvergingCancel | WorkflowItemState::Running));
            if !still_converging {
                let any_completed = self.items.values().any(|i| {
                    matches!(
                        i.state,
                        WorkflowItemState::Completed | WorkflowItemState::PartialSucceeded
                    )
                });
                self.run_state = if any_completed {
                    WorkflowRunState::PartialSucceeded
                } else {
                    WorkflowRunState::Cancelled
                };
            }
            return;
        }

        if self.run_state != WorkflowRunState::Running {
            return;
        }

        let current_stage_done = self
            .items
            .values()
            .filter(|i| i.stage_index == self.current_stage)
            .all(|i| i.state.is_terminal());

        if !current_stage_done {
            return;
        }

        if self.current_stage + 1 < self.total_stages {
            self.current_stage += 1;
        } else {
            let all_ok = self
                .items
                .values()
                .all(|i| i.state == WorkflowItemState::Completed);
            let any_ok = self.items.values().any(|i| {
                matches!(
                    i.state,
                    WorkflowItemState::Completed | WorkflowItemState::PartialSucceeded
                )
            });
            self.run_state = if all_ok {
                WorkflowRunState::Completed
            } else if any_ok {
                WorkflowRunState::PartialSucceeded
            } else {
                WorkflowRunState::Failed
            };
        }
    }

    #[must_use]
    pub fn run_state(&self) -> WorkflowRunState {
        self.run_state
    }

    /// Produces a deterministic summary in declaration order regardless of async completion order.
    #[must_use]
    pub fn summary(&self) -> WorkflowSummary {
        let ordered_results = self
            .item_order
            .iter()
            .filter_map(|id| self.items.get(id).cloned())
            .collect();
        WorkflowSummary {
            workflow_id: self.workflow_id.clone(),
            run_state: self.run_state,
            uses_shared_task_graph: self.uses_shared_task_graph,
            ordered_results,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workflow_aggregates_deterministically_and_converges_inflight_on_cancel()
    -> Result<(), Box<dyn std::error::Error>> {
        // Respects enable_code_mode = false
        assert!(matches!(
            WorkflowOrchestrator::start(
                "wf-0",
                false,
                TasksMode::CcTaskGraph,
                vec![vec![("a".to_string(), "p".to_string(), None)]]
            ),
            Err(WorkflowError::CodeModeDisabled)
        ));

        let mut wf = WorkflowOrchestrator::start(
            "wf-batch",
            true,
            TasksMode::CodexPlan,
            vec![
                vec![
                    ("item-1".to_string(), "migrate crate A".to_string(), Some(PathBuf::from("D:/wt/a"))),
                    ("item-2".to_string(), "migrate crate B".to_string(), Some(PathBuf::from("D:/wt/b"))),
                ],
                vec![("item-3".to_string(), "final integration".to_string(), None)],
            ],
        )?;
        assert!(!wf.summary().uses_shared_task_graph);

        let batch = wf.next_stage_dispatch();
        assert_eq!(batch.len(), 2);

        // Complete item-2 BEFORE item-1, then user cancels while item-1 is still running
        wf.record_item_settled(
            "item-2",
            WorkflowItemState::Completed,
            Some("done B".to_string()),
            Some("vellux/agent-b".to_string()),
        )?;
        let to_converge = wf.request_cancel()?;
        assert_eq!(to_converge, vec!["item-1".to_string()]);
        assert_eq!(wf.run_state(), WorkflowRunState::Cancelling);

        // Stage 2 pending item-3 was immediately cancelled; item-1 settles through subagent finalization
        wf.record_item_settled(
            "item-1",
            WorkflowItemState::Cancelled,
            Some("converged".to_string()),
            Some("D:/wt/a".to_string()),
        )?;
        assert_eq!(wf.run_state(), WorkflowRunState::PartialSucceeded);

        // Summary stays in declaration order [item-1, item-2, item-3]
        let summary = wf.summary();
        let ids: Vec<&str> = summary
            .ordered_results
            .iter()
            .map(|i| i.item_id.as_str())
            .collect();
        assert_eq!(ids, vec!["item-1", "item-2", "item-3"]);
        assert_eq!(
            summary.ordered_results[1].retained_branch_or_path.as_deref(),
            Some("vellux/agent-b")
        );
        Ok(())
    }
}
