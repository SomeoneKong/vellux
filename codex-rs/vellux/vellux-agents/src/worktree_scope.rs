use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum WorktreeScopeError {
    #[error("nested main-session EnterWorktree is disabled; exit `{active}` first")]
    NestedWorktreeDisallowed { active: PathBuf },
    #[error("not currently inside an isolated worktree")]
    NotInWorktree,
    #[error("cannot exit worktree while {count} active writer(s) are still running")]
    ActiveWritersRemaining { count: usize },
}

/// Tracks the main session's single-level isolated worktree scope (`EnterWorktree` / `ExitWorktree`).
/// Enforces single-level nesting, marks memory extraction boundaries, and guards active writers.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct MainWorktreeScope {
    pub return_root: Option<PathBuf>,
    pub active_worktree: Option<PathBuf>,
    pub base_commit_oid: Option<String>,
    pub active_writers: BTreeSet<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeExitPlan {
    pub return_root: PathBuf,
    pub exited_worktree: PathBuf,
    pub base_commit_oid: String,
    pub return_root_exists: bool,
}

impl MainWorktreeScope {
    #[must_use]
    pub fn is_in_isolated_worktree(&self) -> bool {
        self.active_worktree.is_some()
    }

    pub fn enter(
        &mut self,
        current_root: &Path,
        new_worktree: PathBuf,
        base_commit_oid: impl Into<String>,
    ) -> Result<(), WorktreeScopeError> {
        if let Some(ref active) = self.active_worktree {
            return Err(WorktreeScopeError::NestedWorktreeDisallowed {
                active: active.clone(),
            });
        }
        self.return_root = Some(current_root.to_path_buf());
        self.active_worktree = Some(new_worktree);
        self.base_commit_oid = Some(base_commit_oid.into());
        self.active_writers.clear();
        Ok(())
    }

    pub fn register_writer(&mut self, writer_id: impl Into<String>) {
        self.active_writers.insert(writer_id.into());
    }

    pub fn unregister_writer(&mut self, writer_id: &str) {
        self.active_writers.remove(writer_id);
    }

    /// Validates that no writers remain active in the isolated worktree, then returns the exit plan.
    pub fn exit(&mut self) -> Result<WorktreeExitPlan, WorktreeScopeError> {
        if self.active_worktree.is_none() {
            return Err(WorktreeScopeError::NotInWorktree);
        }
        if !self.active_writers.is_empty() {
            return Err(WorktreeScopeError::ActiveWritersRemaining {
                count: self.active_writers.len(),
            });
        }
        let exited_worktree = self.active_worktree.take().unwrap_or_default();
        let return_root = self.return_root.take().unwrap_or_default();
        let base_commit_oid = self.base_commit_oid.take().unwrap_or_default();
        let return_root_exists = return_root.is_dir();
        Ok(WorktreeExitPlan {
            return_root,
            exited_worktree,
            base_commit_oid,
            return_root_exists,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_single_level_nesting_and_writer_convergence() {
        let mut scope = MainWorktreeScope::default();
        assert!(scope
            .enter(Path::new("D:/repo"), PathBuf::from("D:/wt-1"), "oid-1")
            .is_ok());
        assert!(matches!(
            scope.enter(Path::new("D:/wt-1"), PathBuf::from("D:/wt-2"), "oid-2"),
            Err(WorktreeScopeError::NestedWorktreeDisallowed { .. })
        ));

        scope.register_writer("shell-1");
        assert!(matches!(
            scope.exit(),
            Err(WorktreeScopeError::ActiveWritersRemaining { count: 1 })
        ));
        scope.unregister_writer("shell-1");
        let plan = scope.exit().expect("exit succeeds");
        assert_eq!(plan.return_root, PathBuf::from("D:/repo"));
        assert!(!scope.is_in_isolated_worktree());
    }
}
