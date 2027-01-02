use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use vellux_core::BranchScopedTombstone;
use vellux_core::CommitOpProgress;
use vellux_core::RecoveryError;
use vellux_core::RecoveryStore;
use vellux_core::RuntimeStateFile;
use vellux_core::atomic_write_bytes;
use vellux_core::normalize_path_for_hash;
use vellux_core::sha256_hex;

use crate::lock::OsFileLockGuard;
use crate::security::MemorySecurityError;
use crate::security::contains_suspected_secret;
use crate::security::validate_memory_target_path;

pub const MEMORY_INDEX_FILENAME: &str = "MEMORY.md";

#[derive(Debug, Error)]
pub enum MemoryCommitError {
    #[error(transparent)]
    Security(#[from] MemorySecurityError),
    #[error(transparent)]
    Recovery(#[from] RecoveryError),
    #[error("I/O error at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

/// Turn-end Git basis captured immediately when the originating turn finishes.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct GitBasis {
    pub worktree_root: PathBuf,
    pub git_branch: String,
    pub git_head_oid: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum MemoryOp {
    Upsert {
        topic_path: String,
        title: String,
        content: String,
    },
    Delete {
        topic_path: String,
    },
    Rename {
        old_path: String,
        new_path: String,
        title: String,
        content: String,
    },
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct MemoryProposal {
    pub proposal_id: String,
    pub producer: String,
    pub git_basis: GitBasis,
    pub base_index_hash: Option<String>,
    pub base_topic_hashes: BTreeMap<String, Option<String>>,
    pub ops: Vec<MemoryOp>,
    pub is_user_explicit: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct PartialCommitSummary {
    pub applied_topics: Vec<String>,
    pub failed_topics: Vec<(String, String)>,
    #[serde(default)]
    pub mutated_stages: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed { applied_topics: Vec<String> },
    PartialCommitted { summary: PartialCommitSummary, recovery_ref: String },
    Conflicted { reason: String },
}

/// Unified `.memory/` commit & crash reconciliation pipeline.
pub struct MemoryCommitPipeline {
    memory_dir: PathBuf,
    runtime_dir: PathBuf,
}

impl MemoryCommitPipeline {
    #[must_use]
    pub fn new(worktree_root: &Path, runtime_dir: PathBuf) -> Self {
        Self {
            memory_dir: worktree_root.join(".memory"),
            runtime_dir,
        }
    }

    fn lock_path(&self) -> PathBuf {
        self.runtime_dir.join("commit.lock")
    }

    fn state_path(&self) -> PathBuf {
        self.runtime_dir.join("state.json")
    }

    /// Commits a memory proposal under OS exclusive lock with Git-branch/HEAD & base-hash checks,
    /// directional ordering (upsert: topic->index; delete: index+tombstone->topic;
    /// rename: new_topic->index->old_topic), and partial-commit progress persistence.
    pub fn commit(
        &self,
        proposal: &MemoryProposal,
        current_git: &GitBasis,
        repo_trusted: bool,
    ) -> Result<CommitOutcome, MemoryCommitError> {
        if !repo_trusted {
            return Err(MemorySecurityError::RepositoryUntrusted.into());
        }

        // Pre-validate all target paths & secrets before acquiring lock
        for op in &proposal.ops {
            match op {
                MemoryOp::Upsert {
                    topic_path,
                    content,
                    ..
                } => {
                    validate_memory_target_path(&self.memory_dir, topic_path)?;
                    if contains_suspected_secret(content) {
                        return Err(MemorySecurityError::SecretDetected.into());
                    }
                }
                MemoryOp::Delete { topic_path } => {
                    validate_memory_target_path(&self.memory_dir, topic_path)?;
                }
                MemoryOp::Rename {
                    old_path,
                    new_path,
                    content,
                    ..
                } => {
                    validate_memory_target_path(&self.memory_dir, old_path)?;
                    validate_memory_target_path(&self.memory_dir, new_path)?;
                    if contains_suspected_secret(content) {
                        return Err(MemorySecurityError::SecretDetected.into());
                    }
                }
            }
        }

        let _lock = OsFileLockGuard::acquire(&self.lock_path()).map_err(|source| {
            MemoryCommitError::Io {
                path: self.lock_path(),
                source,
            }
        })?;

        // Verify Git basis hasn't switched branch/HEAD since capture
        if proposal.git_basis.git_branch != current_git.git_branch
            || proposal.git_basis.git_head_oid != current_git.git_head_oid
        {
            return Ok(CommitOutcome::Conflicted {
                reason: format!(
                    "git context changed (proposal: {}@{}, current: {}@{})",
                    proposal.git_basis.git_branch,
                    proposal.git_basis.git_head_oid,
                    current_git.git_branch,
                    current_git.git_head_oid
                ),
            });
        }

        // Verify base hashes inside the lock
        let current_index_hash = read_file_hash(&self.memory_dir.join(MEMORY_INDEX_FILENAME));
        if let Some(ref expected_idx) = proposal.base_index_hash
            && current_index_hash.as_deref() != Some(expected_idx.as_str())
        {
            return Ok(CommitOutcome::Conflicted {
                reason: "MEMORY.md index hash changed concurrently".to_string(),
            });
        }
        for (rel_path, expected_hash) in &proposal.base_topic_hashes {
            let full = self.memory_dir.join(rel_path);
            let actual = read_file_hash(&full);
            if &actual != expected_hash {
                return Ok(CommitOutcome::Conflicted {
                    reason: format!("topic `{rel_path}` changed concurrently"),
                });
            }
        }

        fs::create_dir_all(&self.memory_dir).map_err(|source| MemoryCommitError::Io {
            path: self.memory_dir.clone(),
            source,
        })?;

        let mut state: RuntimeStateFile = RecoveryStore::load_or_default(&self.state_path())?;
        let mut applied_topics = Vec::new();
        let mut failed_topics = Vec::new();
        let mut mutated_stages = Vec::new();

        for op in &proposal.ops {
            match self.apply_single_op(op, proposal, &mut state, &mut mutated_stages) {
                Ok(topic_label) => applied_topics.push(topic_label),
                Err(err) => {
                    let topic_label = match op {
                        MemoryOp::Upsert { topic_path, .. }
                        | MemoryOp::Delete { topic_path } => topic_path.clone(),
                        MemoryOp::Rename { new_path, .. } => new_path.clone(),
                    };
                    failed_topics.push((topic_label, err.to_string()));
                }
            }
        }

        if let Err(err) = RecoveryStore::save_atomic(&self.state_path(), &state) {
            if applied_topics.is_empty() && mutated_stages.is_empty() {
                return Err(err.into());
            }
            failed_topics.push(("runtime_state".to_string(), err.to_string()));
            return Ok(CommitOutcome::PartialCommitted {
                summary: PartialCommitSummary {
                    applied_topics,
                    failed_topics,
                    mutated_stages,
                },
                recovery_ref: proposal.proposal_id.clone(),
            });
        }

        if failed_topics.is_empty() {
            Ok(CommitOutcome::Committed { applied_topics })
        } else {
            Ok(CommitOutcome::PartialCommitted {
                summary: PartialCommitSummary {
                    applied_topics,
                    failed_topics,
                    mutated_stages,
                },
                recovery_ref: proposal.proposal_id.clone(),
            })
        }
    }

    fn apply_single_op(
        &self,
        op: &MemoryOp,
        proposal: &MemoryProposal,
        state: &mut RuntimeStateFile,
        mutated_stages: &mut Vec<String>,
    ) -> Result<String, MemoryCommitError> {
        match op {
            MemoryOp::Upsert {
                topic_path,
                content,
                ..
            } => {
                // Upsert: topic first, then index; clear any matching branch tombstone on explicit re-save
                let target = validate_memory_target_path(&self.memory_dir, topic_path)?;
                atomic_write_text(&target, content)?;
                mutated_stages.push(format!("topic:{topic_path}"));
                if proposal.is_user_explicit {
                    state.tombstones.retain(|t| {
                        !(t.topic_path == *topic_path
                            && t.git_branch == proposal.git_basis.git_branch)
                    });
                }
                self.rebuild_index_locked(state, &proposal.git_basis.git_branch)?;
                mutated_stages.push(format!("index:{topic_path}"));
                Ok(topic_path.clone())
            }
            MemoryOp::Delete { topic_path } => {
                // Delete: record branch-scoped tombstone & remove from index FIRST, then delete topic
                let target = validate_memory_target_path(&self.memory_dir, topic_path)?;
                let deleted_hash = read_file_hash(&target).unwrap_or_default();
                state.tombstones.push(BranchScopedTombstone {
                    topic_path: topic_path.clone(),
                    deleted_content_hash: deleted_hash,
                    git_branch: proposal.git_basis.git_branch.clone(),
                    deleted_at: Utc::now(),
                });
                if let Err(err) = RecoveryStore::save_atomic(&self.state_path(), state) {
                    state.tombstones.pop();
                    return Err(err.into());
                }
                mutated_stages.push(format!("tombstone:{topic_path}"));
                self.rebuild_index_locked(state, &proposal.git_basis.git_branch)?;
                mutated_stages.push(format!("index:{topic_path}"));
                if target.exists() {
                    fs::remove_file(&target).map_err(|source| MemoryCommitError::Io {
                        path: target,
                        source,
                    })?;
                    mutated_stages.push(format!("deleted:{topic_path}"));
                }
                Ok(topic_path.clone())
            }
            MemoryOp::Rename {
                old_path,
                new_path,
                content,
                ..
            } => {
                // Rename: record progress -> write new topic -> update index -> delete old topic
                let old_full = validate_memory_target_path(&self.memory_dir, old_path)?;
                let new_full = validate_memory_target_path(&self.memory_dir, new_path)?;
                let old_hash = read_file_hash(&old_full);
                let new_hash = sha256_hex(content.as_bytes());

                let progress = CommitOpProgress {
                    proposal_id: proposal.proposal_id.clone(),
                    op_kind: "rename".to_string(),
                    git_branch: proposal.git_basis.git_branch.clone(),
                    worktree_root: Some(proposal.git_basis.worktree_root.clone()),
                    old_path: Some(old_path.clone()),
                    new_path: Some(new_path.clone()),
                    expected_old_hash: old_hash,
                    expected_new_hash: Some(new_hash),
                    index_updated: false,
                    completed: false,
                };
                state.active_commit_progress.push(progress);
                RecoveryStore::save_atomic(&self.state_path(), state)?;

                atomic_write_text(&new_full, content)?;
                mutated_stages.push(format!("topic:{new_path}"));
                if let Some(last) = state.active_commit_progress.last_mut() {
                    last.index_updated = true;
                }
                RecoveryStore::save_atomic(&self.state_path(), state)?;
                self.rebuild_index_locked(state, &proposal.git_basis.git_branch)?;
                mutated_stages.push(format!("index:{new_path}"));

                if old_full.exists() {
                    fs::remove_file(&old_full).map_err(|source| MemoryCommitError::Io {
                        path: old_full,
                        source,
                    })?;
                    mutated_stages.push(format!("deleted:{old_path}"));
                }
                if let Some(last) = state.active_commit_progress.last_mut() {
                    last.completed = true;
                }
                state.active_commit_progress.retain(|p| !p.completed);
                Ok(new_path.clone())
            }
        }
    }

    /// Reconciles `.memory/MEMORY.md` after a crash or branch switch:
    /// 1. Finishes any interrupted rename whose index already switched (without re-indexing old file;
    ///    reports conflict instead of deleting if the user modified the old file).
    /// 2. Rebuilds `MEMORY.md` from actual `.memory/*.md` topics while respecting ONLY tombstones
    ///    whose `(topic_path, deleted_content_hash, git_branch)` matches the current branch & file.
    pub fn reconcile(
        &self,
        current_git_branch: &str,
        repo_trusted: bool,
    ) -> Result<Vec<String>, MemoryCommitError> {
        if !repo_trusted {
            return Err(MemorySecurityError::RepositoryUntrusted.into());
        }
        if !self.memory_dir.exists() {
            return Ok(Vec::new());
        }
        let _lock = OsFileLockGuard::acquire(&self.lock_path()).map_err(|source| {
            MemoryCommitError::Io {
                path: self.lock_path(),
                source,
            }
        })?;
        let mut state: RuntimeStateFile = RecoveryStore::load_or_default(&self.state_path())?;
        let mut conflicts = Vec::new();

        // Step 1: resolve interrupted renames only when worktree, branch, and target file all match
        let self_norm_wt =
            normalize_path_for_hash(self.memory_dir.parent().unwrap_or(&self.memory_dir));
        let mut remaining_progress = Vec::new();
        for mut prog in std::mem::take(&mut state.active_commit_progress) {
            if prog.op_kind == "rename"
                && prog.index_updated
                && !prog.completed
                && let Some(ref old_rel) = prog.old_path
            {
                let wt_matches = prog
                    .worktree_root
                    .as_ref()
                    .is_some_and(|p| normalize_path_for_hash(p) == self_norm_wt);
                if !wt_matches || prog.git_branch != current_git_branch {
                    // Belongs to another worktree or branch; preserve progress untouched.
                    remaining_progress.push(prog);
                    continue;
                }
                let new_matches = prog.new_path.as_ref().is_some_and(|new_rel| {
                    let new_full = self.memory_dir.join(new_rel);
                    new_full.exists() && read_file_hash(&new_full) == prog.expected_new_hash
                });
                let old_full = self.memory_dir.join(old_rel);
                if old_full.exists() {
                    let actual_hash = read_file_hash(&old_full);
                    if new_matches && actual_hash == prog.expected_old_hash {
                        fs::remove_file(&old_full).map_err(|source| MemoryCommitError::Io {
                            path: old_full,
                            source,
                        })?;
                        prog.completed = true;
                    } else {
                        conflicts.push(format!(
                            "Interrupted rename for `{old_rel}` could not verify unchanged old/new targets; kept files for manual resolution"
                        ));
                        remaining_progress.push(prog);
                    }
                } else if new_matches {
                    prog.completed = true;
                } else {
                    conflicts.push(format!(
                        "Interrupted rename for `{old_rel}` has missing or modified target; kept conflict record"
                    ));
                    remaining_progress.push(prog);
                }
            } else if !prog.completed {
                remaining_progress.push(prog);
            }
        }
        state.active_commit_progress = remaining_progress;

        self.rebuild_index_locked(&state, current_git_branch)?;
        RecoveryStore::save_atomic(&self.state_path(), &state)?;
        Ok(conflicts)
    }

    fn rebuild_index_locked(
        &self,
        state: &RuntimeStateFile,
        current_git_branch: &str,
    ) -> Result<(), MemoryCommitError> {
        let mut entries = Vec::new();
        if self.memory_dir.exists() {
            let rd = fs::read_dir(&self.memory_dir).map_err(|source| MemoryCommitError::Io {
                path: self.memory_dir.clone(),
                source,
            })?;
            for entry in rd.flatten() {
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if name.starts_with('.') || name == MEMORY_INDEX_FILENAME || !name.ends_with(".md")
                {
                    continue;
                }
                let file_hash = read_file_hash(&path);
                let self_norm_wt =
                    normalize_path_for_hash(self.memory_dir.parent().unwrap_or(&self.memory_dir));
                // Suppress ONLY when worktree, branch, unchanged old content, AND expected new target ALL match.
                // A conflict-retained or user-modified old topic must remain visible in MEMORY.md.
                let suppressed_by_rename = state.active_commit_progress.iter().any(|p| {
                    let wt_matches = p
                        .worktree_root
                        .as_ref()
                        .is_some_and(|wt| normalize_path_for_hash(wt) == self_norm_wt);
                    let new_matches = p.new_path.as_ref().is_some_and(|new_rel| {
                        let new_full = self.memory_dir.join(new_rel);
                        new_full.exists() && read_file_hash(&new_full) == p.expected_new_hash
                    });
                    p.op_kind == "rename"
                        && p.index_updated
                        && !p.completed
                        && wt_matches
                        && p.git_branch == current_git_branch
                        && p.old_path.as_deref() == Some(name)
                        && file_hash == p.expected_old_hash
                        && new_matches
                });
                if suppressed_by_rename {
                    continue;
                }
                // Skip only if a tombstone matches BOTH current branch AND exact deleted content hash
                let file_hash_str = file_hash.unwrap_or_default();
                let tombstoned = state.tombstones.iter().any(|t| {
                    t.topic_path == name
                        && t.git_branch == current_git_branch
                        && t.deleted_content_hash == file_hash_str
                });
                if tombstoned {
                    continue;
                }
                entries.push(name.to_string());
            }
        }
        entries.sort();

        let mut index_body = String::from("# Project Memory Index\n\n");
        for name in entries {
            index_body.push_str(&format!("- [{name}]({name})\n"));
        }
        atomic_write_text(&self.memory_dir.join(MEMORY_INDEX_FILENAME), &index_body)
    }
}

fn read_file_hash(path: &Path) -> Option<String> {
    fs::read(path).ok().map(|bytes| sha256_hex(&bytes))
}

fn atomic_write_text(path: &Path, content: &str) -> Result<(), MemoryCommitError> {
    atomic_write_bytes(path, content.as_bytes()).map_err(|source| MemoryCommitError::Io {
        path: path.to_path_buf(),
        source,
    })
}

/// Detects the current Git branch and HEAD OID for `worktree_root` directly from `.git/HEAD`,
/// falling back cleanly for non-git workspaces.
#[must_use]
pub fn detect_git_basis(worktree_root: &Path) -> GitBasis {
    let mut git_branch = "local".to_string();
    let mut git_head_oid = "untracked".to_string();

    let dot_git = worktree_root.join(".git");
    let git_dir = if dot_git.is_dir() {
        Some(dot_git)
    } else if dot_git.is_file() {
        fs::read_to_string(&dot_git).ok().and_then(|s| {
            s.trim().strip_prefix("gitdir:").map(|rest| {
                let p = PathBuf::from(rest.trim());
                if p.is_absolute() {
                    p
                } else {
                    worktree_root.join(p)
                }
            })
        })
    } else {
        None
    };

    if let Some(gdir) = git_dir
        && let Ok(head_raw) = fs::read_to_string(gdir.join("HEAD"))
    {
        let head = head_raw.trim();
        if let Some(ref_path) = head.strip_prefix("ref:") {
            let ref_name = ref_path.trim();
            git_branch = ref_name
                .strip_prefix("refs/heads/")
                .unwrap_or(ref_name)
                .to_string();
            if let Ok(oid) = fs::read_to_string(gdir.join(ref_name)) {
                git_head_oid = oid.trim().to_string();
            }
        } else if !head.is_empty() {
            git_branch = "HEAD".to_string();
            git_head_oid = head.to_string();
        }
    }

    GitBasis {
        worktree_root: worktree_root.to_path_buf(),
        git_branch,
        git_head_oid,
    }
}

/// Reads `<worktree_root>/.memory/MEMORY.md` bounded by `max_lines` and `max_bytes`.
#[must_use]
pub fn load_bounded_memory_index(
    worktree_root: &Path,
    max_lines: usize,
    max_bytes: usize,
) -> Option<String> {
    let index_path = worktree_root.join(".memory").join(MEMORY_INDEX_FILENAME);
    let raw = fs::read_to_string(index_path).ok()?;
    if raw.trim().is_empty() {
        return None;
    }
    let mut out = String::new();
    let mut truncated = false;
    for (lines, line) in raw.lines().enumerate() {
        if lines >= max_lines || out.len().saturating_add(line.len() + 1) > max_bytes {
            truncated = true;
            break;
        }
        out.push_str(line);
        out.push('\n');
    }
    if truncated {
        out.push_str("... (truncated; use MemoryList / MemoryRead to inspect topics)\n");
    }
    Some(out)
}

/// Lists all Markdown topic files under `<worktree_root>/.memory/` (excluding `MEMORY.md` and dotfiles).
#[must_use]
pub fn list_memory_topics(worktree_root: &Path) -> Vec<String> {
    let memory_dir = worktree_root.join(".memory");
    let Ok(entries) = fs::read_dir(&memory_dir) else {
        return Vec::new();
    };
    let mut topics = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') || name == MEMORY_INDEX_FILENAME || !name.ends_with(".md") {
            continue;
        }
        topics.push(name.to_string());
    }
    topics.sort();
    topics
}

/// Reads a single validated topic file under `<worktree_root>/.memory/`.
pub fn read_memory_topic(
    worktree_root: &Path,
    topic_path: &str,
) -> Result<String, MemoryCommitError> {
    let memory_dir = worktree_root.join(".memory");
    let target = validate_memory_target_path(&memory_dir, topic_path)?;
    fs::read_to_string(&target).map_err(|source| MemoryCommitError::Io {
        path: target,
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(root: &Path, branch: &str, head: &str) -> GitBasis {
        GitBasis {
            worktree_root: root.to_path_buf(),
            git_branch: branch.to_string(),
            git_head_oid: head.to_string(),
        }
    }

    #[test]
    fn branch_scoped_tombstone_does_not_hide_same_topic_on_other_branch()
    -> Result<(), Box<dyn std::error::Error>> {
        let wt = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let pipeline = MemoryCommitPipeline::new(wt.path(), rt.path().to_path_buf());

        // Branch A creates and deletes `design.md`
        let basis_a = git(wt.path(), "branch-a", "oid-1");
        let add_prop = MemoryProposal {
            proposal_id: "p1".to_string(),
            producer: "user".to_string(),
            git_basis: basis_a.clone(),
            base_index_hash: None,
            base_topic_hashes: BTreeMap::new(),
            ops: vec![MemoryOp::Upsert {
                topic_path: "design.md".to_string(),
                title: "Design".to_string(),
                content: "Branch A version".to_string(),
            }],
            is_user_explicit: true,
        };
        assert!(matches!(
            pipeline.commit(&add_prop, &basis_a, true)?,
            CommitOutcome::Committed { .. }
        ));

        let del_prop = MemoryProposal {
            proposal_id: "p2".to_string(),
            producer: "user".to_string(),
            git_basis: basis_a.clone(),
            base_index_hash: None,
            base_topic_hashes: BTreeMap::new(),
            ops: vec![MemoryOp::Delete {
                topic_path: "design.md".to_string(),
            }],
            is_user_explicit: true,
        };
        assert!(matches!(
            pipeline.commit(&del_prop, &basis_a, true)?,
            CommitOutcome::Committed { .. }
        ));
        assert!(!wt.path().join(".memory/design.md").exists());

        // Simulate switching to Branch B where git restores Branch B's `design.md`
        fs::write(wt.path().join(".memory/design.md"), "Branch B version")?;
        let conflicts = pipeline.reconcile("branch-b", true)?;
        assert!(conflicts.is_empty());
        let idx = fs::read_to_string(wt.path().join(".memory/MEMORY.md"))?;
        assert!(idx.contains("design.md"));
        Ok(())
    }

    #[test]
    fn interrupted_rename_reconciles_without_reindexing_old_file()
    -> Result<(), Box<dyn std::error::Error>> {
        let wt = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let mem = wt.path().join(".memory");
        fs::create_dir_all(&mem)?;
        fs::write(mem.join("old.md"), "original")?;
        fs::write(mem.join("new.md"), "renamed")?;

        let mut state = RuntimeStateFile::default();
        state.active_commit_progress.push(CommitOpProgress {
            proposal_id: "ren-1".to_string(),
            op_kind: "rename".to_string(),
            git_branch: "main".to_string(),
            worktree_root: Some(wt.path().to_path_buf()),
            old_path: Some("old.md".to_string()),
            new_path: Some("new.md".to_string()),
            expected_old_hash: Some(sha256_hex(b"original")),
            expected_new_hash: Some(sha256_hex(b"renamed")),
            index_updated: true,
            completed: false,
        });
        RecoveryStore::save_atomic(&rt.path().join("state.json"), &state)?;

        let pipeline = MemoryCommitPipeline::new(wt.path(), rt.path().to_path_buf());
        let conflicts = pipeline.reconcile("main", true)?;
        assert!(conflicts.is_empty());
        assert!(!mem.join("old.md").exists());
        assert!(mem.join("new.md").exists());
        let idx = fs::read_to_string(mem.join("MEMORY.md"))?;
        assert!(idx.contains("new.md"));
        assert!(!idx.contains("old.md"));
        Ok(())
    }

    #[test]
    fn interrupted_rename_from_branch_a_does_not_delete_same_file_on_branch_b()
    -> Result<(), Box<dyn std::error::Error>> {
        let wt = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let mem = wt.path().join(".memory");
        fs::create_dir_all(&mem)?;
        fs::write(mem.join("old.md"), "original")?;

        let mut state = RuntimeStateFile::default();
        state.active_commit_progress.push(CommitOpProgress {
            proposal_id: "ren-branch-a".to_string(),
            op_kind: "rename".to_string(),
            git_branch: "branch-a".to_string(),
            worktree_root: Some(wt.path().to_path_buf()),
            old_path: Some("old.md".to_string()),
            new_path: Some("new.md".to_string()),
            expected_old_hash: Some(sha256_hex(b"original")),
            expected_new_hash: Some(sha256_hex(b"renamed")),
            index_updated: true,
            completed: false,
        });
        RecoveryStore::save_atomic(&rt.path().join("state.json"), &state)?;

        let pipeline = MemoryCommitPipeline::new(wt.path(), rt.path().to_path_buf());
        let conflicts = pipeline.reconcile("branch-b", true)?;
        assert!(conflicts.is_empty());
        assert!(mem.join("old.md").exists());
        let idx = fs::read_to_string(mem.join("MEMORY.md"))?;
        assert!(idx.contains("old.md"));
        Ok(())
    }

    #[test]
    fn partial_commit_with_zero_disk_mutation_leaves_mutated_stages_empty()
    -> Result<(), Box<dyn std::error::Error>> {
        let wt = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let mem = wt.path().join(".memory");
        fs::create_dir_all(&mem)?;
        // Regular file blocks creating a child directory `a.md/b.md` before any disk mutation.
        fs::write(mem.join("a.md"), "regular file")?;

        let pipeline = MemoryCommitPipeline::new(wt.path(), rt.path().to_path_buf());
        let basis = GitBasis {
            worktree_root: wt.path().to_path_buf(),
            git_branch: "main".to_string(),
            git_head_oid: "0000000".to_string(),
        };
        let proposal = MemoryProposal {
            proposal_id: "p-conflict".to_string(),
            producer: "tool".to_string(),
            git_basis: basis.clone(),
            base_index_hash: None,
            base_topic_hashes: BTreeMap::new(),
            ops: vec![MemoryOp::Upsert {
                topic_path: "a.md/b.md".to_string(),
                title: "Blocked".to_string(),
                content: "cannot write".to_string(),
            }],
            is_user_explicit: true,
        };
        let outcome = pipeline.commit(&proposal, &basis, true)?;
        match outcome {
            CommitOutcome::PartialCommitted { summary, .. } => {
                assert!(summary.applied_topics.is_empty());
                assert!(summary.mutated_stages.is_empty());
                assert_eq!(summary.failed_topics.len(), 1);
            }
            other => panic!("expected PartialCommitted with zero mutations, got {other:?}"),
        }
        Ok(())
    }

    #[test]
    fn rename_conflict_keeps_modified_old_topic_visible_in_index()
    -> Result<(), Box<dyn std::error::Error>> {
        let wt = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let mem = wt.path().join(".memory");
        fs::create_dir_all(&mem)?;
        fs::write(mem.join("old.md"), "user edited old content")?;
        fs::write(mem.join("new.md"), "renamed")?;

        let mut state = RuntimeStateFile::default();
        state.active_commit_progress.push(CommitOpProgress {
            proposal_id: "ren-conflict".to_string(),
            op_kind: "rename".to_string(),
            git_branch: "main".to_string(),
            worktree_root: Some(wt.path().to_path_buf()),
            old_path: Some("old.md".to_string()),
            new_path: Some("new.md".to_string()),
            expected_old_hash: Some(sha256_hex(b"original")),
            expected_new_hash: Some(sha256_hex(b"renamed")),
            index_updated: true,
            completed: false,
        });
        RecoveryStore::save_atomic(&rt.path().join("state.json"), &state)?;

        let pipeline = MemoryCommitPipeline::new(wt.path(), rt.path().to_path_buf());
        let conflicts = pipeline.reconcile("main", true)?;
        assert_eq!(conflicts.len(), 1);
        assert!(mem.join("old.md").exists());
        let idx = fs::read_to_string(mem.join("MEMORY.md"))?;
        assert!(idx.contains("old.md"));
        assert!(idx.contains("new.md"));
        Ok(())
    }
}
