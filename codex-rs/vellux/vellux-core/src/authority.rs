use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

use crate::provenance::ChannelBindingEpoch;
use crate::provenance::InputProvenance;
use crate::recovery::normalize_path_for_hash;
use crate::recovery::sha256_hex;

/// Repository trust state (O1).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RepoTrustState {
    #[default]
    Unset,
    Untrusted,
    Trusted,
}

impl RepoTrustState {
    /// In headless runs, `Unset` is conservatively treated as `Untrusted` (V4).
    #[must_use]
    pub fn is_effectively_trusted(self, headless: bool) -> bool {
        match self {
            Self::Trusted => true,
            Self::Untrusted => false,
            Self::Unset => !headless && false,
        }
    }
}

/// Interactive workflow mode governing side-effect boundaries (V8 / F7).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InteractionMode {
    #[default]
    Default,
    Plan,
    AcceptEdits,
}

/// Component category covered by per-component approval (O7a).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum ComponentKind {
    Hook,
    Plugin,
    McpServer,
    Channel,
}

/// Per-component approval record (O7a), separated from repository trust (O1).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ComponentApprovalRecord {
    pub kind: ComponentKind,
    pub component_id: String,
    /// Normalized declaration hash (Hooks/MCP/Channel) or content hash (Plugins).
    pub approved_hash: String,
    /// Project-local scripts directly referenced by an approved Hook (excluded from `AcceptEdits`).
    #[serde(default)]
    pub governed_script_paths: Vec<PathBuf>,
    pub approved: bool,
}

impl ComponentApprovalRecord {
    /// Returns `true` only if the component is approved AND its current hash matches.
    #[must_use]
    pub fn is_valid_for_hash(&self, current_hash: &str) -> bool {
        self.approved && self.approved_hash == current_hash
    }
}

/// Lifecycle state for a single side-effecting action (O7b).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ActionAuthState {
    Candidate,
    PendingAdjudication,
    Authorized,
    PreEffectReverify,
    Applied,
    Denied,
    Invalidated,
    Converging,
    OutcomeUncertain,
}

/// Maximum number of parameter rewrite re-adjudications allowed per action before fail-closed.
pub const MAX_ACTION_REWRITES: u8 = 1;

/// Action authorization & ownership record (D10).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ActionAuthorizationRecord {
    pub action_id: String,
    pub owner_task_id: String,
    pub provenance: InputProvenance,
    pub final_target: String,
    pub final_args_hash: String,
    pub approved_scope: String,
    pub binding_ref: Option<ChannelBindingEpoch>,
    pub state: ActionAuthState,
    pub rewrite_count: u8,
}

impl ActionAuthorizationRecord {
    /// Handles a Hook parameter rewrite. Invalidates prior approval and allows at most
    /// one re-adjudication (`MAX_ACTION_REWRITES`); a second rewrite terminates fail-closed.
    pub fn record_rewrite(&mut self, new_target: String, new_args_hash: String) -> bool {
        self.final_target = new_target;
        self.final_args_hash = new_args_hash;
        if self.rewrite_count >= MAX_ACTION_REWRITES {
            self.state = ActionAuthState::Denied;
            return false;
        }
        self.rewrite_count += 1;
        self.state = ActionAuthState::PendingAdjudication;
        true
    }

    /// Invalidates pre-effect actions or marks in-flight actions as converging when permissions tighten.
    pub fn tighten_for_plan_or_revocation(&mut self, in_flight: bool) {
        match self.state {
            ActionAuthState::Candidate
            | ActionAuthState::PendingAdjudication
            | ActionAuthState::Authorized
            | ActionAuthState::PreEffectReverify => {
                self.state = if in_flight {
                    ActionAuthState::Converging
                } else {
                    ActionAuthState::Invalidated
                };
            }
            ActionAuthState::Applied
            | ActionAuthState::Denied
            | ActionAuthState::Invalidated
            | ActionAuthState::Converging
            | ActionAuthState::OutcomeUncertain => {}
        }
    }
}

/// Unified session runtime authority snapshot (O10).
#[derive(Debug, Clone)]
pub struct SessionRuntimeAuthority {
    pub thread_id: String,
    pub session_epoch: u64,
    pub worktree_root: PathBuf,
    pub trust_state: RepoTrustState,
    pub headless: bool,
    pub mode: InteractionMode,
    pub component_approvals: BTreeMap<(ComponentKind, String), ComponentApprovalRecord>,
    pub active_provenance: InputProvenance,
}

impl SessionRuntimeAuthority {
    /// Stable hash of the normalized worktree root used to isolate runtime locks and local state.
    #[must_use]
    pub fn project_hash(&self) -> String {
        let normalized = normalize_path_for_hash(&self.worktree_root);
        let full = sha256_hex(normalized.as_bytes());
        full[..16].to_string()
    }

    /// Returns `~/.codex/vellux-runtime/<project-hash>/` for transient locks and state.
    #[must_use]
    pub fn runtime_dir(&self, codex_home: &Path) -> PathBuf {
        codex_home.join("vellux-runtime").join(self.project_hash())
    }

    /// Returns `<worktree_root>/.memory/` for project-shared Markdown memory.
    #[must_use]
    pub fn project_memory_dir(&self) -> PathBuf {
        self.worktree_root.join(".memory")
    }

    /// Returns `true` if repository-level `.memory/` and executable extensions are allowed.
    #[must_use]
    pub fn is_repo_trusted(&self) -> bool {
        self.trust_state.is_effectively_trusted(self.headless)
    }

    /// Collects all governed script paths referenced by currently approved Hooks.
    #[must_use]
    pub fn governed_hook_scripts(&self) -> Vec<PathBuf> {
        self.component_approvals
            .values()
            .filter(|rec| rec.kind == ComponentKind::Hook && rec.approved)
            .flat_map(|rec| rec.governed_script_paths.iter().cloned())
            .collect()
    }

    /// Returns `true` if `AcceptEdits` mode may auto-approve editing `target_path`.
    #[must_use]
    pub fn accept_edits_allows_path(&self, target_path: &Path) -> bool {
        if self.mode != InteractionMode::AcceptEdits {
            return false;
        }
        let scripts = self.governed_hook_scripts();
        !is_governed_file(target_path, &self.worktree_root, &scripts)
    }
}

/// Returns `true` when `target_path` is a persistent governance file (`.claude/**`, `.memory/**`,
/// `.codex/**`, hook config, or any project script referenced by an approved Hook) or outside
/// `worktree_root`, and therefore excluded from `AcceptEdits` auto-approval.
#[must_use]
pub fn is_governed_file(
    target_path: &Path,
    worktree_root: &Path,
    governed_scripts: &[PathBuf],
) -> bool {
    let norm_root = normalize_path_for_hash(worktree_root);
    let norm_target = normalize_path_for_hash(target_path);

    let Some(rel) = norm_target
        .strip_prefix(&norm_root)
        .and_then(|s| s.strip_prefix('/').or(if s.is_empty() { Some("") } else { None }))
    else {
        // Outside worktree root is never auto-approved.
        return true;
    };

    if rel == ".claude"
        || rel.starts_with(".claude/")
        || rel == ".memory"
        || rel.starts_with(".memory/")
        || rel == ".codex"
        || rel.starts_with(".codex/")
        || rel == ".git"
        || rel.starts_with(".git/")
        || rel == "hooks.json"
        || rel.ends_with("/hooks.json")
    {
        return true;
    }

    governed_scripts
        .iter()
        .any(|script| normalize_path_for_hash(script) == norm_target)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accept_edits_excludes_governance_files_and_hook_scripts() {
        let root = PathBuf::from("D:/repo");
        let hook_script = PathBuf::from("D:/repo/scripts/pre_check.sh");
        let scripts = vec![hook_script.clone()];

        assert!(!is_governed_file(
            Path::new("D:/repo/src/main.rs"),
            &root,
            &scripts
        ));
        assert!(is_governed_file(
            Path::new("D:/repo/.memory/MEMORY.md"),
            &root,
            &scripts
        ));
        assert!(is_governed_file(
            Path::new("D:/repo/.claude/settings.json"),
            &root,
            &scripts
        ));
        assert!(is_governed_file(&hook_script, &root, &scripts));
        assert!(is_governed_file(
            Path::new("D:/other/file.rs"),
            &root,
            &scripts
        ));
    }

    #[test]
    fn action_rewrite_cap_stops_ping_pong() {
        let mut record = ActionAuthorizationRecord {
            action_id: "a1".to_string(),
            owner_task_id: "t1".to_string(),
            provenance: InputProvenance::InteractiveUser,
            final_target: "src/a.rs".to_string(),
            final_args_hash: "h0".to_string(),
            approved_scope: "workspace".to_string(),
            binding_ref: None,
            state: ActionAuthState::Authorized,
            rewrite_count: 0,
        };
        assert!(record.record_rewrite("src/b.rs".to_string(), "h1".to_string()));
        assert_eq!(record.state, ActionAuthState::PendingAdjudication);
        assert!(!record.record_rewrite("src/c.rs".to_string(), "h2".to_string()));
        assert_eq!(record.state, ActionAuthState::Denied);
    }

    #[test]
    fn plan_tightening_invalidates_pending_and_converges_inflight() {
        let mut pending = ActionAuthorizationRecord {
            action_id: "a1".to_string(),
            owner_task_id: "t1".to_string(),
            provenance: InputProvenance::InteractiveUser,
            final_target: "src/a.rs".to_string(),
            final_args_hash: "h0".to_string(),
            approved_scope: "workspace".to_string(),
            binding_ref: None,
            state: ActionAuthState::Authorized,
            rewrite_count: 0,
        };
        pending.tighten_for_plan_or_revocation(false);
        assert_eq!(pending.state, ActionAuthState::Invalidated);

        let mut running = pending;
        running.state = ActionAuthState::PreEffectReverify;
        running.tighten_for_plan_or_revocation(true);
        assert_eq!(running.state, ActionAuthState::Converging);
    }
}
