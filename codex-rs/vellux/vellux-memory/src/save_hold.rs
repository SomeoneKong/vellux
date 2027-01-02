use std::path::Path;

use serde::Deserialize;
use serde::Serialize;

use crate::commit::CommitOutcome;
use crate::commit::MemoryProposal;
use crate::commit::PartialCommitSummary;

pub const DEFAULT_SAVE_HOLD_CAPACITY: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaveHoldRejectReason {
    QueueFull { capacity: usize },
    MixedCodeAndMemoryPatch,
    ShellWriteForbidden,
}

/// Terminal or in-progress state of one held subagent memory proposal (O3).
/// Explicitly supports `PartialCommitted` from O2 so sequential finalization (O4 -> O8)
/// never stalls or discards already-written artifacts.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SaveHoldOutcome {
    Captured,
    Reviewing,
    Committed {
        applied_topics: Vec<String>,
    },
    PartialCommitted {
        summary: PartialCommitSummary,
        recovery_ref: String,
    },
    Rejected {
        reason: String,
    },
    Conflicted {
        reason: String,
    },
    ReviewFailed {
        reason: String,
    },
    Discarded,
}

impl SaveHoldOutcome {
    #[must_use]
    pub fn is_terminal(&self) -> bool {
        !matches!(self, Self::Captured | Self::Reviewing)
    }

    #[must_use]
    pub fn wrote_to_disk(&self) -> bool {
        matches!(self, Self::Committed { .. } | Self::PartialCommitted { .. })
    }
}

#[derive(Debug, Clone)]
pub struct SaveHoldEntry {
    pub entry_id: String,
    pub proposal: MemoryProposal,
    pub outcome: SaveHoldOutcome,
}

/// Bounded in-memory staging queue for ordinary subagent `.memory/` writes (O3).
#[derive(Debug, Clone)]
pub struct SaveHoldQueue {
    capacity: usize,
    entries: Vec<SaveHoldEntry>,
}

impl Default for SaveHoldQueue {
    fn default() -> Self {
        Self::new(DEFAULT_SAVE_HOLD_CAPACITY)
    }
}

impl SaveHoldQueue {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Vec::new(),
        }
    }

    /// Classifies a multi-file patch target list: rejects any patch mixing `.memory/` with code files.
    pub fn validate_patch_targets(
        worktree_root: &Path,
        targets: &[&Path],
        is_shell_write: bool,
    ) -> Result<bool, SaveHoldRejectReason> {
        let mut touches_memory = false;
        let mut touches_non_memory = false;
        let mem_root = worktree_root.join(".memory");

        for target in targets {
            if target.starts_with(&mem_root) {
                touches_memory = true;
            } else {
                touches_non_memory = true;
            }
        }

        if touches_memory && is_shell_write {
            return Err(SaveHoldRejectReason::ShellWriteForbidden);
        }
        if touches_memory && touches_non_memory {
            return Err(SaveHoldRejectReason::MixedCodeAndMemoryPatch);
        }
        Ok(touches_memory)
    }

    pub fn stage(
        &mut self,
        entry_id: impl Into<String>,
        proposal: MemoryProposal,
    ) -> Result<(), SaveHoldRejectReason> {
        if self.entries.len() >= self.capacity {
            return Err(SaveHoldRejectReason::QueueFull {
                capacity: self.capacity,
            });
        }
        self.entries.push(SaveHoldEntry {
            entry_id: entry_id.into(),
            proposal,
            outcome: SaveHoldOutcome::Captured,
        });
        Ok(())
    }

    /// Maps an O2 `CommitOutcome` directly onto the matching O3 terminal outcome.
    pub fn apply_commit_outcome(&mut self, entry_id: &str, outcome: CommitOutcome) -> bool {
        let Some(entry) = self.entries.iter_mut().find(|e| e.entry_id == entry_id) else {
            return false;
        };
        entry.outcome = match outcome {
            CommitOutcome::Committed { applied_topics } => {
                SaveHoldOutcome::Committed { applied_topics }
            }
            CommitOutcome::PartialCommitted {
                summary,
                recovery_ref,
            } => SaveHoldOutcome::PartialCommitted {
                summary,
                recovery_ref,
            },
            CommitOutcome::Conflicted { reason } => SaveHoldOutcome::Conflicted { reason },
        };
        true
    }

    /// Cancels unstarted proposals to `Discarded`, while preserving any proposal that already
    /// wrote to disk (`Committed` or `PartialCommitted`).
    pub fn discard_unwritten(&mut self) {
        for entry in &mut self.entries {
            if !entry.outcome.wrote_to_disk() && !entry.outcome.is_terminal() {
                entry.outcome = SaveHoldOutcome::Discarded;
            }
        }
    }

    #[must_use]
    pub fn all_settled(&self) -> bool {
        self.entries.iter().all(|e| e.outcome.is_terminal())
    }

    #[must_use]
    pub fn any_wrote_to_disk(&self) -> bool {
        self.entries.iter().any(|e| e.outcome.wrote_to_disk())
    }

    #[must_use]
    pub fn entries(&self) -> &[SaveHoldEntry] {
        &self.entries
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use super::*;
    use crate::commit::GitBasis;

    fn sample_proposal() -> MemoryProposal {
        MemoryProposal {
            proposal_id: "p1".to_string(),
            producer: "subagent".to_string(),
            git_basis: GitBasis {
                worktree_root: PathBuf::from("D:/repo"),
                git_branch: "main".to_string(),
                git_head_oid: "abc".to_string(),
            },
            base_index_hash: None,
            base_topic_hashes: BTreeMap::new(),
            ops: Vec::new(),
            is_user_explicit: false,
        }
    }

    #[test]
    fn rejects_mixed_patch_and_shell_writes_and_preserves_partial_commit_on_cancel() {
        let root = Path::new("D:/repo");
        assert_eq!(
            SaveHoldQueue::validate_patch_targets(
                root,
                &[Path::new("D:/repo/src/a.rs"), Path::new("D:/repo/.memory/a.md")],
                false
            ),
            Err(SaveHoldRejectReason::MixedCodeAndMemoryPatch)
        );
        assert_eq!(
            SaveHoldQueue::validate_patch_targets(
                root,
                &[Path::new("D:/repo/.memory/a.md")],
                true
            ),
            Err(SaveHoldRejectReason::ShellWriteForbidden)
        );

        let mut queue = SaveHoldQueue::new(1);
        assert!(queue.stage("e1", sample_proposal()).is_ok());
        assert_eq!(
            queue.stage("e2", sample_proposal()),
            Err(SaveHoldRejectReason::QueueFull { capacity: 1 })
        );

        assert!(queue.apply_commit_outcome(
            "e1",
            CommitOutcome::PartialCommitted {
                summary: PartialCommitSummary {
                    applied_topics: vec!["a.md".to_string()],
                    failed_topics: vec![("b.md".to_string(), "disk full".to_string())],
                    mutated_stages: vec!["topic:a.md".to_string()],
                },
                recovery_ref: "p1".to_string(),
            }
        ));
        // Cancelling later must NEVER turn PartialCommitted into Discarded
        queue.discard_unwritten();
        assert!(queue.all_settled());
        assert!(queue.any_wrote_to_disk());
        assert!(matches!(
            queue.entries()[0].outcome,
            SaveHoldOutcome::PartialCommitted { .. }
        ));
    }
}
