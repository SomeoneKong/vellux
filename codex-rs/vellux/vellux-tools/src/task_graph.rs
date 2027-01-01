use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;

use chrono::DateTime;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum TaskGraphError {
    #[error("task `{0}` not found")]
    NotFound(String),
    #[error("task `{0}` already exists")]
    AlreadyExists(String),
    #[error("dependency `{dep}` on task `{task}` does not exist")]
    MissingDependency { task: String, dep: String },
    #[error("adding dependency `{dep}` to `{task}` would create a cycle")]
    CycleDetected { task: String, dep: String },
    #[error("task `{task}` is already owned by `{owner}`")]
    AlreadyClaimed { task: String, owner: String },
    #[error("task `{task}` is blocked by incomplete dependencies: {blocked_by:?}")]
    BlockedByDependencies {
        task: String,
        blocked_by: Vec<String>,
    },
    #[error("task `{task}` cannot transition from `{from:?}` to `{to:?}`")]
    InvalidTransition {
        task: String,
        from: TaskStatus,
        to: TaskStatus,
    },
    #[error("caller `{caller}` is not the current owner `{owner:?}` of task `{task}`")]
    OwnerMismatch {
        task: String,
        caller: String,
        owner: Option<String>,
    },
    #[error("completion gate for task `{task}` is stale (submitted rev {submitted_rev}, current rev {current_rev})")]
    StaleCompletionGate {
        task: String,
        submitted_rev: u64,
        current_rev: u64,
    },
    #[error("task creation blocked by TaskCreated hook: {reason}")]
    BlockedByCreateHook { reason: String },
    #[error("task completion rejected by TaskCompleted hook: {reason}")]
    RejectedByCompleteHook { reason: String },
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    InProgress,
    PendingCompletionGate,
    Completed,
    Cancelled,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct SharedTask {
    pub id: String,
    pub subject: String,
    pub description: String,
    pub status: TaskStatus,
    pub owner: Option<String>,
    pub blocked_by: BTreeSet<String>,
    pub blocks: BTreeSet<String>,
    /// Incremented whenever description, acceptance criteria, or dependencies change.
    pub content_revision: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Token issued when a task enters `PendingCompletionGate`, bound to owner + content revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionGateTicket {
    pub task_id: String,
    pub owner: String,
    pub content_revision: u64,
}

/// Shared cross-turn dependency task graph (`tasks_mode = "cc_task_graph"`).
/// Guarantees exclusive compare-and-swap claim and completion-gate re-verification before
/// releasing downstream dependents.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct SharedTaskGraph {
    next_id: u64,
    tasks: BTreeMap<String, SharedTask>,
}

impl SharedTaskGraph {
    pub fn create_task(
        &mut self,
        subject: impl Into<String>,
        description: impl Into<String>,
        blocked_by: Vec<String>,
        hook_allowed: Result<(), String>,
    ) -> Result<SharedTask, TaskGraphError> {
        if let Err(reason) = hook_allowed {
            return Err(TaskGraphError::BlockedByCreateHook { reason });
        }
        self.next_id += 1;
        let id = self.next_id.to_string();

        let mut dep_set = BTreeSet::new();
        for dep in blocked_by {
            if dep == id {
                return Err(TaskGraphError::CycleDetected { task: id, dep });
            }
            if !self.tasks.contains_key(&dep) {
                return Err(TaskGraphError::MissingDependency { task: id, dep });
            }
            dep_set.insert(dep);
        }

        let now = Utc::now();
        let task = SharedTask {
            id: id.clone(),
            subject: subject.into(),
            description: description.into(),
            status: TaskStatus::Pending,
            owner: None,
            blocked_by: dep_set.clone(),
            blocks: BTreeSet::new(),
            content_revision: 1,
            created_at: now,
            updated_at: now,
        };
        for dep in &dep_set {
            if let Some(parent) = self.tasks.get_mut(dep) {
                parent.blocks.insert(id.clone());
            }
        }
        self.tasks.insert(id, task.clone());
        Ok(task)
    }

    pub fn add_dependency(&mut self, task_id: &str, dep_id: &str) -> Result<(), TaskGraphError> {
        if !self.tasks.contains_key(task_id) {
            return Err(TaskGraphError::NotFound(task_id.to_string()));
        }
        if !self.tasks.contains_key(dep_id) {
            return Err(TaskGraphError::MissingDependency {
                task: task_id.to_string(),
                dep: dep_id.to_string(),
            });
        }
        if task_id == dep_id || self.is_reachable_dep(dep_id, task_id) {
            return Err(TaskGraphError::CycleDetected {
                task: task_id.to_string(),
                dep: dep_id.to_string(),
            });
        }
        if let Some(task) = self.tasks.get_mut(task_id) {
            task.blocked_by.insert(dep_id.to_string());
            task.content_revision += 1;
            task.updated_at = Utc::now();
        }
        if let Some(dep) = self.tasks.get_mut(dep_id) {
            dep.blocks.insert(task_id.to_string());
        }
        Ok(())
    }

    fn is_reachable_dep(&self, start: &str, target: &str) -> bool {
        let mut visited = BTreeSet::new();
        let mut queue = VecDeque::new();
        queue.push_back(start.to_string());
        while let Some(cur) = queue.pop_front() {
            if cur == target {
                return true;
            }
            if !visited.insert(cur.clone()) {
                continue;
            }
            if let Some(task) = self.tasks.get(&cur) {
                for dep in &task.blocked_by {
                    queue.push_back(dep.clone());
                }
            }
        }
        false
    }

    #[must_use]
    pub fn unsatisfied_dependencies(&self, task_id: &str) -> Vec<String> {
        let Some(task) = self.tasks.get(task_id) else {
            return Vec::new();
        };
        task.blocked_by
            .iter()
            .filter(|dep| {
                self.tasks
                    .get(*dep)
                    .is_none_or(|t| t.status != TaskStatus::Completed)
            })
            .cloned()
            .collect()
    }

    /// Atomically claims `task_id` for `owner`. Rejects if already claimed, completed/cancelled,
    /// or any dependency is not yet `Completed`.
    pub fn claim_task(&mut self, task_id: &str, owner: impl Into<String>) -> Result<&SharedTask, TaskGraphError> {
        let owner = owner.into();
        let blocked = self.unsatisfied_dependencies(task_id);
        let task = self
            .tasks
            .get_mut(task_id)
            .ok_or_else(|| TaskGraphError::NotFound(task_id.to_string()))?;

        if !matches!(task.status, TaskStatus::Pending) {
            if let Some(existing) = &task.owner {
                return Err(TaskGraphError::AlreadyClaimed {
                    task: task_id.to_string(),
                    owner: existing.clone(),
                });
            }
            return Err(TaskGraphError::InvalidTransition {
                task: task_id.to_string(),
                from: task.status,
                to: TaskStatus::InProgress,
            });
        }
        if !blocked.is_empty() {
            return Err(TaskGraphError::BlockedByDependencies {
                task: task_id.to_string(),
                blocked_by: blocked,
            });
        }
        task.owner = Some(owner);
        task.status = TaskStatus::InProgress;
        task.updated_at = Utc::now();
        Ok(task)
    }

    /// Releases ownership when an owner exits, crashes, or is reassigned.
    pub fn release_owner(&mut self, task_id: &str) -> Result<(), TaskGraphError> {
        let task = self
            .tasks
            .get_mut(task_id)
            .ok_or_else(|| TaskGraphError::NotFound(task_id.to_string()))?;
        if matches!(
            task.status,
            TaskStatus::InProgress | TaskStatus::PendingCompletionGate
        ) {
            task.owner = None;
            task.status = TaskStatus::Pending;
            task.content_revision += 1;
            task.updated_at = Utc::now();
        }
        Ok(())
    }

    /// Submits an in-progress task to `PendingCompletionGate` before `TaskCompleted` Hook runs.
    /// Does NOT unblock downstream dependents yet.
    pub fn submit_for_completion(
        &mut self,
        task_id: &str,
        caller: &str,
    ) -> Result<CompletionGateTicket, TaskGraphError> {
        let blocked = self.unsatisfied_dependencies(task_id);
        let task = self
            .tasks
            .get_mut(task_id)
            .ok_or_else(|| TaskGraphError::NotFound(task_id.to_string()))?;
        if task.owner.as_deref() != Some(caller) {
            return Err(TaskGraphError::OwnerMismatch {
                task: task_id.to_string(),
                caller: caller.to_string(),
                owner: task.owner.clone(),
            });
        }
        if task.status != TaskStatus::InProgress {
            return Err(TaskGraphError::InvalidTransition {
                task: task_id.to_string(),
                from: task.status,
                to: TaskStatus::PendingCompletionGate,
            });
        }
        if !blocked.is_empty() {
            return Err(TaskGraphError::BlockedByDependencies {
                task: task_id.to_string(),
                blocked_by: blocked,
            });
        }
        task.status = TaskStatus::PendingCompletionGate;
        task.updated_at = Utc::now();
        Ok(CompletionGateTicket {
            task_id: task.id.clone(),
            owner: caller.to_string(),
            content_revision: task.content_revision,
        })
    }

    /// Applies the `TaskCompleted` Hook verdict while re-verifying current owner, status,
    /// all dependencies, and content revision before marking `Completed` and releasing dependents.
    pub fn finalize_completion(
        &mut self,
        ticket: &CompletionGateTicket,
        hook_verdict: Result<(), String>,
    ) -> Result<Vec<String>, TaskGraphError> {
        let blocked = self.unsatisfied_dependencies(&ticket.task_id);
        let task = self
            .tasks
            .get_mut(&ticket.task_id)
            .ok_or_else(|| TaskGraphError::NotFound(ticket.task_id.clone()))?;

        if task.owner.as_deref() != Some(ticket.owner.as_str()) {
            return Err(TaskGraphError::OwnerMismatch {
                task: ticket.task_id.clone(),
                caller: ticket.owner.clone(),
                owner: task.owner.clone(),
            });
        }
        if task.status != TaskStatus::PendingCompletionGate {
            return Err(TaskGraphError::InvalidTransition {
                task: ticket.task_id.clone(),
                from: task.status,
                to: TaskStatus::Completed,
            });
        }
        if task.content_revision != ticket.content_revision {
            task.status = TaskStatus::InProgress;
            task.updated_at = Utc::now();
            return Err(TaskGraphError::StaleCompletionGate {
                task: ticket.task_id.clone(),
                submitted_rev: ticket.content_revision,
                current_rev: task.content_revision,
            });
        }
        if !blocked.is_empty() {
            task.status = TaskStatus::InProgress;
            task.updated_at = Utc::now();
            return Err(TaskGraphError::BlockedByDependencies {
                task: ticket.task_id.clone(),
                blocked_by: blocked,
            });
        }
        if let Err(reason) = hook_verdict {
            task.status = TaskStatus::InProgress;
            task.updated_at = Utc::now();
            return Err(TaskGraphError::RejectedByCompleteHook { reason });
        }

        task.status = TaskStatus::Completed;
        task.updated_at = Utc::now();
        #[allow(clippy::needless_collect)]
        let dependents: Vec<String> = task.blocks.iter().cloned().collect();
        let newly_unblocked = dependents
            .into_iter()
            .filter(|dep_id| {
                self.tasks
                    .get(dep_id)
                    .is_some_and(|t| t.status == TaskStatus::Pending)
                    && self.unsatisfied_dependencies(dep_id).is_empty()
            })
            .collect();
        Ok(newly_unblocked)
    }

    pub fn cancel_task(&mut self, task_id: &str) -> Result<(), TaskGraphError> {
        let task = self
            .tasks
            .get_mut(task_id)
            .ok_or_else(|| TaskGraphError::NotFound(task_id.to_string()))?;
        task.status = TaskStatus::Cancelled;
        task.owner = None;
        task.content_revision += 1;
        task.updated_at = Utc::now();
        Ok(())
    }

    #[must_use]
    pub fn get(&self, task_id: &str) -> Option<&SharedTask> {
        self.tasks.get(task_id)
    }

    #[must_use]
    pub fn list(&self) -> Vec<&SharedTask> {
        self.tasks.values().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_exclusive_claim_gate_reverification_and_cycle_prevention()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut graph = SharedTaskGraph::default();
        let t1 = graph.create_task("Build", "compile", vec![], Ok(()))?;
        let t2 = graph.create_task("Test", "run tests", vec![t1.id.clone()], Ok(()))?;
        let t3 = graph.create_task("Lint", "clippy", vec![], Ok(()))?;

        // Cycle rejected
        assert!(matches!(
            graph.add_dependency(&t1.id, &t2.id),
            Err(TaskGraphError::CycleDetected { .. })
        ));

        // Dependent t2 cannot be claimed before t1 completes
        assert!(matches!(
            graph.claim_task(&t2.id, "agent-b"),
            Err(TaskGraphError::BlockedByDependencies { .. })
        ));

        // Concurrent claim: first wins, second rejected
        assert!(graph.claim_task(&t1.id, "agent-a").is_ok());
        assert!(matches!(
            graph.claim_task(&t1.id, "agent-b"),
            Err(TaskGraphError::AlreadyClaimed { .. })
        ));

        // Submit t1 to gate, then add a new incomplete dependency during gate -> stale ticket rejected
        let ticket = graph.submit_for_completion(&t1.id, "agent-a")?;
        graph.add_dependency(&t1.id, &t3.id)?;
        assert!(matches!(
            graph.finalize_completion(&ticket, Ok(())),
            Err(TaskGraphError::StaleCompletionGate { .. })
        ));

        // Complete t3 first, then t1 -> t2 unlocks cleanly
        graph.claim_task(&t3.id, "agent-c")?;
        let t3_ticket = graph.submit_for_completion(&t3.id, "agent-c")?;
        assert!(graph.finalize_completion(&t3_ticket, Ok(()))?.is_empty());

        let ticket2 = graph.submit_for_completion(&t1.id, "agent-a")?;
        // Hook rejection keeps t1 InProgress and t2 blocked
        assert!(matches!(
            graph.finalize_completion(&ticket2, Err("tests failed".to_string())),
            Err(TaskGraphError::RejectedByCompleteHook { .. })
        ));
        assert!(matches!(
            graph.claim_task(&t2.id, "agent-b"),
            Err(TaskGraphError::BlockedByDependencies { .. })
        ));

        let ticket3 = graph.submit_for_completion(&t1.id, "agent-a")?;
        let unblocked = graph.finalize_completion(&ticket3, Ok(()))?;
        assert_eq!(unblocked, vec![t2.id.clone()]);
        assert!(graph.claim_task(&t2.id, "agent-b").is_ok());
        Ok(())
    }
}
