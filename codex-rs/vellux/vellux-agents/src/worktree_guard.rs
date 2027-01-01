use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use vellux_core::InteractionMode;

/// Snapshot of a managed worktree inspected during Stage 2 of subagent finalization (O8).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct WorktreeInspection {
    pub agent_id: String,
    pub worktree_path: PathBuf,
    pub base_commit_oid: String,
    pub current_head_oid: String,
    pub has_uncommitted_changes: bool,
    pub has_untracked_files: bool,
    pub save_hold_wrote_to_disk: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorktreeOutcomeAction {
    /// Clean worktree with no new commits and no Save Hold writes -> safe to clean up.
    CleanWorktree,
    /// Parent lacks cleanup permission -> retain worktree and notify user.
    RetainBlockedByPermissions { reason: String },
    /// Detached HEAD has new commits -> create `vellux/agent-<short-id>` branch and retain.
    CreateBranchAndRetain {
        suggested_branch: String,
        head_oid: String,
    },
    /// Uncommitted edits, untracked files, or Stage 1 `.memory/` writes exist -> retain worktree.
    RetainWithDirtyArtifacts { reason: String },
}

/// Decides O8 worktree disposition AFTER Stage 1 Save Hold settlement has finished.
#[must_use]
pub fn decide_worktree_action(
    inspection: &WorktreeInspection,
    _parent_mode: InteractionMode,
    cleanup_permitted: bool,
) -> WorktreeOutcomeAction {
    if !cleanup_permitted {
        return WorktreeOutcomeAction::RetainBlockedByPermissions {
            reason: "Parent lacks cleanup permission; retained worktree for manual review"
                .to_string(),
        };
    }

    let has_new_commits = inspection.current_head_oid != inspection.base_commit_oid;
    if has_new_commits {
        let short_id: String = inspection
            .agent_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .take(8)
            .collect();
        let suffix = if short_id.is_empty() {
            "task".to_string()
        } else {
            short_id.to_ascii_lowercase()
        };
        return WorktreeOutcomeAction::CreateBranchAndRetain {
            suggested_branch: format!("vellux/agent-{suffix}"),
            head_oid: inspection.current_head_oid.clone(),
        };
    }

    if inspection.has_uncommitted_changes
        || inspection.has_untracked_files
        || inspection.save_hold_wrote_to_disk
    {
        return WorktreeOutcomeAction::RetainWithDirtyArtifacts {
            reason: "Worktree contains uncommitted changes, untracked files, or settled .memory/ writes".to_string(),
        };
    }

    WorktreeOutcomeAction::CleanWorktree
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_inspection() -> WorktreeInspection {
        WorktreeInspection {
            agent_id: "a1b2c3d4e5f6".to_string(),
            worktree_path: PathBuf::from("D:/wt/1"),
            base_commit_oid: "oid-base".to_string(),
            current_head_oid: "oid-base".to_string(),
            has_uncommitted_changes: false,
            has_untracked_files: false,
            save_hold_wrote_to_disk: false,
        }
    }

    #[test]
    fn detached_head_new_commit_creates_branch_even_when_worktree_is_clean() {
        let mut insp = base_inspection();
        insp.current_head_oid = "oid-new-commit".to_string();
        assert_eq!(
            decide_worktree_action(&insp, InteractionMode::Default, true),
            WorktreeOutcomeAction::CreateBranchAndRetain {
                suggested_branch: "vellux/agent-a1b2c3d4".to_string(),
                head_oid: "oid-new-commit".to_string(),
            }
        );
    }

    #[test]
    fn missing_cleanup_permission_blocks_deletion_and_save_hold_writes_retain_worktree() {
        let clean = base_inspection();
        assert!(matches!(
            decide_worktree_action(&clean, InteractionMode::Default, false),
            WorktreeOutcomeAction::RetainBlockedByPermissions { .. }
        ));

        let mut with_mem = base_inspection();
        with_mem.save_hold_wrote_to_disk = true;
        assert!(matches!(
            decide_worktree_action(&with_mem, InteractionMode::Default, true),
            WorktreeOutcomeAction::RetainWithDirtyArtifacts { .. }
        ));
    }
}
