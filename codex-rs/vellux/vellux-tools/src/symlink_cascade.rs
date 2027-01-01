use std::collections::BTreeSet;
use std::path::PathBuf;

/// One write operation inside a coordinated multi-file transaction or dependent batch (F5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchWriteItem {
    pub op_id: String,
    pub transaction_id: String,
    pub target_path: PathBuf,
    pub depends_on: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchWriteOutcome {
    Committed { op_id: String },
    SymlinkRejected { op_id: String, reason: String },
    CascadeAborted { op_id: String, caused_by: String },
    OutcomeUncertain { op_id: String, detail: String },
}

/// Tracks symlink-rejection cascade aborts strictly scoped to the same multi-file transaction
/// or dependent unstarted writes (F5). Unrelated transactions or already-started read-only calls
/// are unaffected.
#[derive(Debug, Default)]
pub struct SymlinkCascadeGuard {
    poisoned_transactions: BTreeSet<String>,
    poisoned_ops: BTreeSet<String>,
    cause_by_tx: std::collections::BTreeMap<String, String>,
}

impl SymlinkCascadeGuard {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_symlink_rejection(&mut self, item: &BatchWriteItem) {
        self.poisoned_transactions
            .insert(item.transaction_id.clone());
        self.poisoned_ops.insert(item.op_id.clone());
        self.cause_by_tx
            .entry(item.transaction_id.clone())
            .or_insert_with(|| item.op_id.clone());
    }

    /// Returns `Some(CascadeAborted)` if this unstarted write belongs to a poisoned transaction
    /// or depends on a rejected write op.
    #[must_use]
    pub fn check_before_start(&self, item: &BatchWriteItem) -> Option<BatchWriteOutcome> {
        if self.poisoned_transactions.contains(&item.transaction_id) {
            let caused_by = self
                .cause_by_tx
                .get(&item.transaction_id)
                .cloned()
                .unwrap_or_default();
            return Some(BatchWriteOutcome::CascadeAborted {
                op_id: item.op_id.clone(),
                caused_by,
            });
        }
        if let Some(ref dep) = item.depends_on
            && self.poisoned_ops.contains(dep)
        {
            return Some(BatchWriteOutcome::CascadeAborted {
                op_id: item.op_id.clone(),
                caused_by: dep.clone(),
            });
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cascades_only_within_same_transaction_or_explicit_dependency() {
        let mut guard = SymlinkCascadeGuard::new();
        let w1 = BatchWriteItem {
            op_id: "w1".to_string(),
            transaction_id: "tx-1".to_string(),
            target_path: PathBuf::from("a.rs"),
            depends_on: None,
        };
        let w2 = BatchWriteItem {
            op_id: "w2".to_string(),
            transaction_id: "tx-1".to_string(),
            target_path: PathBuf::from("b.rs"),
            depends_on: None,
        };
        let unrelated = BatchWriteItem {
            op_id: "w3".to_string(),
            transaction_id: "tx-2".to_string(),
            target_path: PathBuf::from("c.rs"),
            depends_on: None,
        };

        guard.record_symlink_rejection(&w1);
        assert!(matches!(
            guard.check_before_start(&w2),
            Some(BatchWriteOutcome::CascadeAborted { .. })
        ));
        assert!(guard.check_before_start(&unrelated).is_none());
    }
}
