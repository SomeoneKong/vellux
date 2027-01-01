use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::PathBuf;

/// Tail-appended instruction / rule delta preserving KV Cache prefix immutability (V3 / O6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleDelta {
    Injected {
        path: PathBuf,
        content: String,
        content_hash: String,
    },
    Replaced {
        path: PathBuf,
        new_content: String,
        new_hash: String,
    },
    Invalidated {
        path: PathBuf,
    },
}

/// Tracks historical committed injections separately from the currently active context window (O6).
#[derive(Debug, Default, Clone)]
pub struct WindowVisibilityTracker {
    /// Every path ever committed to the immutable session prefix history.
    committed_history: BTreeMap<PathBuf, String>,
    /// Subset currently visible inside the active model context window.
    active_window: BTreeMap<PathBuf, String>,
}

impl WindowVisibilityTracker {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Computes minimal tail deltas for the latest effective set of matched rules
    /// (`path -> (content, content_hash)`).
    pub fn plan_tail_deltas(
        &mut self,
        current_effective: &BTreeMap<PathBuf, (String, String)>,
    ) -> Vec<RuleDelta> {
        let mut deltas = Vec::new();

        // 1. Detect removals (in active_window, no longer in current_effective)
        let active_keys: BTreeSet<PathBuf> = self.active_window.keys().cloned().collect();
        for old_path in active_keys {
            if !current_effective.contains_key(&old_path) {
                self.active_window.remove(&old_path);
                deltas.push(RuleDelta::Invalidated { path: old_path });
            }
        }

        // 2. Detect new injections, replacements, or post-Compact re-injections
        for (path, (content, hash)) in current_effective {
            match self.active_window.get(path) {
                Some(active_hash) if active_hash == hash => {
                    // Already visible with identical content -> no delta.
                }
                Some(_) => {
                    self.active_window.insert(path.clone(), hash.clone());
                    self.committed_history.insert(path.clone(), hash.clone());
                    deltas.push(RuleDelta::Replaced {
                        path: path.clone(),
                        new_content: content.clone(),
                        new_hash: hash.clone(),
                    });
                }
                None => {
                    self.active_window.insert(path.clone(), hash.clone());
                    self.committed_history.insert(path.clone(), hash.clone());
                    deltas.push(RuleDelta::Injected {
                        path: path.clone(),
                        content: content.clone(),
                        content_hash: hash.clone(),
                    });
                }
            }
        }

        deltas
    }

    /// Synchronizes a single incrementally discovered rule or subdirectory `CLAUDE.md` without
    /// invalidating unrelated active entries.
    pub fn sync_rule(
        &mut self,
        path: &std::path::Path,
        content_hash: &str,
        content: &str,
    ) -> Option<RuleDelta> {
        let key = path.to_path_buf();
        match self.active_window.get(&key) {
            Some(existing) if existing == content_hash => None,
            Some(_) => {
                self.active_window
                    .insert(key.clone(), content_hash.to_string());
                self.committed_history
                    .insert(key.clone(), content_hash.to_string());
                Some(RuleDelta::Replaced {
                    path: key,
                    new_content: content.to_string(),
                    new_hash: content_hash.to_string(),
                })
            }
            None => {
                self.active_window
                    .insert(key.clone(), content_hash.to_string());
                self.committed_history
                    .insert(key.clone(), content_hash.to_string());
                Some(RuleDelta::Injected {
                    path: key,
                    content: content.to_string(),
                    content_hash: content_hash.to_string(),
                })
            }
        }
    }

    /// Marks paths evicted by Compact so the next touch can cleanly re-inject latest content.
    pub fn mark_evicted_by_compact(&mut self, evicted_paths: &[PathBuf]) {
        for path in evicted_paths {
            self.active_window.remove(path);
        }
    }

    /// Marks all currently active window items evicted after a full compaction or explicit window switch.
    pub fn mark_all_evicted_on_compact(&mut self) {
        self.active_window.clear();
    }

    #[must_use]
    pub fn active_window_count(&self) -> usize {
        self.active_window.len()
    }

    #[must_use]
    pub fn committed_history_count(&self) -> usize {
        self.committed_history.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supports_a_to_b_to_a_replacement_deletion_and_post_compact_reinjection() {
        let mut tracker = WindowVisibilityTracker::new();
        let p = PathBuf::from(".claude/rules/rust.md");

        let mut cur = BTreeMap::new();
        cur.insert(p.clone(), ("v1".to_string(), "h1".to_string()));
        let d1 = tracker.plan_tail_deltas(&cur);
        assert_eq!(d1.len(), 1);
        assert!(matches!(d1[0], RuleDelta::Injected { .. }));

        // No change -> empty delta
        assert!(tracker.plan_tail_deltas(&cur).is_empty());

        // Content changes A -> B -> A
        cur.insert(p.clone(), ("v2".to_string(), "h2".to_string()));
        let d2 = tracker.plan_tail_deltas(&cur);
        assert!(matches!(d2.as_slice(), [RuleDelta::Replaced { .. }]));

        cur.insert(p.clone(), ("v1".to_string(), "h1".to_string()));
        let d3 = tracker.plan_tail_deltas(&cur);
        assert!(matches!(d3.as_slice(), [RuleDelta::Replaced { .. }]));

        // Compact evicts p; next touch re-injects
        tracker.mark_evicted_by_compact(std::slice::from_ref(&p));
        let d4 = tracker.plan_tail_deltas(&cur);
        assert!(matches!(d4.as_slice(), [RuleDelta::Injected { .. }]));

        // File deleted -> Invalidated
        cur.clear();
        let d5 = tracker.plan_tail_deltas(&cur);
        assert!(matches!(d5.as_slice(), [RuleDelta::Invalidated { .. }]));
    }
}
