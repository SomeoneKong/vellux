pub mod commit;
pub mod lock;
pub mod router;
pub mod save_hold;
pub mod scopes;
pub mod security;

pub use commit::CommitOutcome;
pub use commit::GitBasis;
pub use commit::MEMORY_INDEX_FILENAME;
pub use commit::MemoryCommitError;
pub use commit::MemoryCommitPipeline;
pub use commit::MemoryOp;
pub use commit::MemoryProposal;
pub use commit::PartialCommitSummary;
pub use commit::detect_git_basis;
pub use commit::list_memory_topics;
pub use commit::load_bounded_memory_index;
pub use commit::read_memory_topic;
pub use lock::OsFileLockGuard;
pub use router::MemoryOperation;
pub use router::MemoryRouteDecision;
pub use router::route_memory_operation;
pub use save_hold::SaveHoldEntry;
pub use save_hold::SaveHoldOutcome;
pub use save_hold::SaveHoldQueue;
pub use save_hold::SaveHoldRejectReason;
pub use scopes::AgentMemoryScope;
pub use scopes::resolve_agent_memory_dir;
pub use scopes::resolve_agent_memory_lock_path;
pub use security::MemorySecurityError;
pub use security::contains_suspected_secret;
pub use security::redact_secrets;
pub use security::validate_memory_target_path;
pub use vellux_core::MemoryMode;

use std::path::Path;
use std::path::PathBuf;

/// Resolves the canonical project root for `<project_root>/.memory/`.
/// Walks ancestor directories of `cwd` for a `.git` directory or worktree pointer file;
/// falls back to `cwd` outside Git repositories so all subdirectories of a repository
/// share a single `.memory/` store.
#[must_use]
pub fn resolve_project_memory_root(cwd: &Path) -> PathBuf {
    for ancestor in cwd.ancestors() {
        if ancestor.join(".git").exists() {
            return ancestor.to_path_buf();
        }
    }
    cwd.to_path_buf()
}

#[cfg(test)]
mod root_tests {
    use super::*;

    #[test]
    fn resolves_git_root_from_nested_subdir_and_falls_back_outside_git() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let repo = tmp.path().join("repo");
        let nested = repo.join("crates").join("sub");
        std::fs::create_dir_all(repo.join(".git")).expect("create .git");
        std::fs::create_dir_all(&nested).expect("create nested");
        assert_eq!(resolve_project_memory_root(&nested), repo);

        let non_git = tmp.path().join("plain").join("dir");
        std::fs::create_dir_all(&non_git).expect("create plain");
        assert_eq!(resolve_project_memory_root(&non_git), non_git);
    }
}
