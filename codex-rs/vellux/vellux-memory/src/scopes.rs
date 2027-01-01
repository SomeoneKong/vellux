use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use vellux_core::normalize_path_for_hash;
use vellux_core::sha256_hex;

/// Declared memory scope for custom `.claude/agents/*.md` roles (F2 / V5).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentMemoryScope {
    /// Stored under `<worktree_root>/.memory/agents/<name>/` (git-committable).
    Project,
    /// Stored under `~/.codex/vellux-runtime/<project-hash>/agent-memory-local/<name>/`.
    Local,
    /// Stored under `~/.codex/agent-memory/<name>/` with its own cross-worktree OS lock.
    User,
}

/// Resolves the storage directory for an explicitly declared agent memory scope.
#[must_use]
pub fn resolve_agent_memory_dir(
    scope: AgentMemoryScope,
    agent_name: &str,
    worktree_root: &Path,
    codex_home: &Path,
) -> PathBuf {
    let safe_name = sanitize_agent_name(agent_name);
    match scope {
        AgentMemoryScope::Project => worktree_root.join(".memory").join("agents").join(safe_name),
        AgentMemoryScope::Local => {
            let hash = project_hash(worktree_root);
            codex_home
                .join("vellux-runtime")
                .join(hash)
                .join("agent-memory-local")
                .join(safe_name)
        }
        AgentMemoryScope::User => codex_home.join("agent-memory").join(safe_name),
    }
}

/// Resolves the OS exclusive lock path covering the target scope.
/// Cross-worktree `AgentMemoryScope::User` uses its own per-agent lock file.
#[must_use]
pub fn resolve_agent_memory_lock_path(
    scope: AgentMemoryScope,
    agent_name: &str,
    worktree_root: &Path,
    codex_home: &Path,
) -> PathBuf {
    match scope {
        AgentMemoryScope::Project | AgentMemoryScope::Local => {
            let hash = project_hash(worktree_root);
            codex_home
                .join("vellux-runtime")
                .join(hash)
                .join("commit.lock")
        }
        AgentMemoryScope::User => resolve_agent_memory_dir(scope, agent_name, worktree_root, codex_home)
            .join(".commit.lock"),
    }
}

/// Enforces F2 trust boundary: a project-level role overriding a global role of the same name
/// cannot silently read the global role's `memory: user` history without explicit confirmation.
#[must_use]
pub fn can_access_user_agent_memory(
    repo_trusted: bool,
    is_project_override_of_global_role: bool,
    explicitly_confirmed: bool,
) -> bool {
    if !repo_trusted {
        return false;
    }
    if is_project_override_of_global_role && !explicitly_confirmed {
        return false;
    }
    true
}

fn project_hash(worktree_root: &Path) -> String {
    let norm = normalize_path_for_hash(worktree_root);
    sha256_hex(norm.as_bytes())[..16].to_string()
}

fn sanitize_agent_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_scope_shares_single_cross_worktree_lock_while_project_and_local_are_worktree_scoped() {
        let home = PathBuf::from("C:/Users/dev/.codex");
        let wt_a = PathBuf::from("D:/repo-a");
        let wt_b = PathBuf::from("D:/repo-b");

        let lock_user_a = resolve_agent_memory_lock_path(AgentMemoryScope::User, "Reviewer", &wt_a, &home);
        let lock_user_b = resolve_agent_memory_lock_path(AgentMemoryScope::User, "reviewer", &wt_b, &home);
        assert_eq!(lock_user_a, lock_user_b);

        let lock_proj_a = resolve_agent_memory_lock_path(AgentMemoryScope::Project, "reviewer", &wt_a, &home);
        let lock_proj_b = resolve_agent_memory_lock_path(AgentMemoryScope::Project, "reviewer", &wt_b, &home);
        assert_ne!(lock_proj_a, lock_proj_b);

        assert!(!can_access_user_agent_memory(true, true, false));
        assert!(can_access_user_agent_memory(true, true, true));
        assert!(!can_access_user_agent_memory(false, false, true));
    }
}
