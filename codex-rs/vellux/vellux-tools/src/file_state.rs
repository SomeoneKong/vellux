use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::time::SystemTime;

use serde::Deserialize;
use serde::Serialize;
use vellux_core::normalize_path_for_hash;
use vellux_core::sha256_hex;

/// Session-scoped record of a file previously read by the model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileReadRecord {
    pub worktree_root: PathBuf,
    pub canonical_path: PathBuf,
    pub content_hash: String,
    pub modified_time: Option<SystemTime>,
    pub read_ranges: Vec<(usize, usize)>,
    pub partial_view: bool,
    pub last_read_turn: u64,
    /// `false` after `microcompact`, full Compact, or explicit window switch until re-read.
    pub visible_in_window: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StalenessCheck {
    Fresh,
    Unread,
    ModifiedSinceRead {
        recorded_hash: String,
        current_hash: String,
    },
    DeletedSinceRead,
}

/// Tracks read state across a session to detect external modifications before `Edit`/`Write`
/// and safely elide unchanged repeat reads ONLY when still visible in the active context window.
#[derive(Debug, Default, Clone)]
pub struct FileReadTracker {
    records: BTreeMap<String, FileReadRecord>,
}

impl FileReadTracker {
    pub fn record_read(
        &mut self,
        worktree_root: &Path,
        canonical_path: &Path,
        full_file_bytes: &[u8],
        range: (usize, usize),
        partial_view: bool,
        turn_index: u64,
    ) {
        let key = normalize_path_for_hash(canonical_path);
        let content_hash = sha256_hex(full_file_bytes);
        let modified_time = fs::metadata(canonical_path).and_then(|m| m.modified()).ok();

        if let Some(existing) = self.records.get_mut(&key)
            && existing.content_hash == content_hash
        {
            if !existing.read_ranges.contains(&range) {
                existing.read_ranges.push(range);
            }
            existing.partial_view &= partial_view;
            existing.last_read_turn = turn_index;
            existing.visible_in_window = true;
            existing.modified_time = modified_time;
            return;
        }

        self.records.insert(
            key,
            FileReadRecord {
                worktree_root: worktree_root.to_path_buf(),
                canonical_path: canonical_path.to_path_buf(),
                content_hash,
                modified_time,
                read_ranges: vec![range],
                partial_view,
                last_read_turn: turn_index,
                visible_in_window: true,
            },
        );
    }

    /// Returns `true` ONLY when the file on disk is unchanged AND the requested range is still
    /// visible inside the current model context window.
    #[must_use]
    pub fn is_unchanged_and_visible(
        &self,
        canonical_path: &Path,
        current_bytes: &[u8],
        requested_range: (usize, usize),
    ) -> bool {
        let key = normalize_path_for_hash(canonical_path);
        let Some(rec) = self.records.get(&key) else {
            return false;
        };
        if !rec.visible_in_window {
            return false;
        }
        if rec.content_hash != sha256_hex(current_bytes) {
            return false;
        }
        !rec.partial_view
            || rec
                .read_ranges
                .iter()
                .any(|(s, e)| *s <= requested_range.0 && *e >= requested_range.1)
    }

    /// Verifies that a file was read and has not been externally modified since last read.
    #[must_use]
    pub fn check_freshness(&self, canonical_path: &Path) -> StalenessCheck {
        let key = normalize_path_for_hash(canonical_path);
        let Some(rec) = self.records.get(&key) else {
            return StalenessCheck::Unread;
        };
        let Ok(bytes) = fs::read(canonical_path) else {
            return StalenessCheck::DeletedSinceRead;
        };
        let current_hash = sha256_hex(&bytes);
        if current_hash == rec.content_hash {
            StalenessCheck::Fresh
        } else {
            StalenessCheck::ModifiedSinceRead {
                recorded_hash: rec.content_hash.clone(),
                current_hash,
            }
        }
    }

    /// Marks all read records no longer visible in the active window (on Compact / window switch).
    pub fn mark_all_window_evicted(&mut self) {
        for rec in self.records.values_mut() {
            rec.visible_in_window = false;
        }
    }

    pub fn update_after_own_write(&mut self, worktree_root: &Path, canonical_path: &Path, new_bytes: &[u8], turn_index: u64) {
        self.record_read(
            worktree_root,
            canonical_path,
            new_bytes,
            (1, usize::MAX),
            false,
            turn_index,
        );
    }
}

/// One attributed file checkpoint segment for tracked edits (`Edit` / `Write` / `ApplyPatch`).
/// Consecutive edits in the same turn coalesce ONLY when `prev.after_hash == next.before_hash`;
/// any intervening external modification (`A -> B` tracked, `B -> C` external, `C -> D` tracked)
/// creates a discontinuous segment flagged `has_intervening_external_edit` so `/rewind` never
/// silently overwrites `C`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct FileCheckpointSegment {
    pub turn_id: String,
    pub actor_id: String,
    pub worktree_root: PathBuf,
    pub file_path: PathBuf,
    pub before_exists: bool,
    pub before_bytes: Option<Vec<u8>>,
    pub before_hash: Option<String>,
    pub after_exists: bool,
    pub after_hash: Option<String>,
    pub has_intervening_external_edit: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RewindPreviewStatus {
    SafeToRestore,
    ConflictCurrentModified {
        expected_after_hash: Option<String>,
        actual_hash: Option<String>,
    },
    ConflictInterveningExternalEdit,
    RequiresMemoryPipeline,
    RequiresGovernanceReapproval,
}

#[derive(Debug, Default, Clone)]
pub struct FileCheckpointLog {
    segments: Vec<FileCheckpointSegment>,
}

impl FileCheckpointLog {
    /// Records a tracked file edit with continuity verification against prior segments in the same turn.
    #[allow(clippy::too_many_arguments)]
    pub fn record_tracked_edit(
        &mut self,
        turn_id: impl Into<String>,
        actor_id: impl Into<String>,
        worktree_root: PathBuf,
        file_path: PathBuf,
        before_bytes: Option<Vec<u8>>,
        after_bytes: Option<&[u8]>,
    ) {
        let turn_id = turn_id.into();
        let actor_id = actor_id.into();
        let norm_file = normalize_path_for_hash(&file_path);
        let norm_wt = normalize_path_for_hash(&worktree_root);
        let before_hash = before_bytes.as_deref().map(sha256_hex);
        let after_hash = after_bytes.map(sha256_hex);

        if let Some(last) = self.segments.iter_mut().rev().find(|seg| {
            seg.turn_id == turn_id
                && normalize_path_for_hash(&seg.file_path) == norm_file
                && normalize_path_for_hash(&seg.worktree_root) == norm_wt
        }) {
            if last.after_hash == before_hash && last.actor_id == actor_id && !last.has_intervening_external_edit {
                // Continuous edit chain by same actor -> safe to coalesce A -> B -> D into A -> D
                last.after_exists = after_bytes.is_some();
                last.after_hash = after_hash;
                return;
            }
            // Discontinuity detected (e.g. A -> B tracked, B -> C external, C -> D tracked)
            self.segments.push(FileCheckpointSegment {
                turn_id,
                actor_id,
                worktree_root,
                file_path,
                before_exists: before_bytes.is_some(),
                before_bytes,
                before_hash,
                after_exists: after_bytes.is_some(),
                after_hash,
                has_intervening_external_edit: true,
            });
            return;
        }

        self.segments.push(FileCheckpointSegment {
            turn_id,
            actor_id,
            worktree_root,
            file_path,
            before_exists: before_bytes.is_some(),
            before_bytes,
            before_hash,
            after_exists: after_bytes.is_some(),
            after_hash,
            has_intervening_external_edit: false,
        });
    }

    #[must_use]
    pub fn segments_for_turn(&self, turn_id: &str) -> Vec<&FileCheckpointSegment> {
        self.segments
            .iter()
            .filter(|s| s.turn_id == turn_id)
            .collect()
    }

    /// Evaluates whether restoring `segment` is safe given current disk content, `.memory/` routing,
    /// and governance status.
    #[must_use]
    pub fn preview_restore(
        segment: &FileCheckpointSegment,
        is_memory_file: bool,
        is_governed: bool,
    ) -> RewindPreviewStatus {
        if is_memory_file {
            return RewindPreviewStatus::RequiresMemoryPipeline;
        }
        if is_governed {
            return RewindPreviewStatus::RequiresGovernanceReapproval;
        }
        if segment.has_intervening_external_edit {
            return RewindPreviewStatus::ConflictInterveningExternalEdit;
        }
        let actual_hash = fs::read(&segment.file_path).ok().map(|b| sha256_hex(&b));
        if actual_hash != segment.after_hash {
            return RewindPreviewStatus::ConflictCurrentModified {
                expected_after_hash: segment.after_hash.clone(),
                actual_hash,
            };
        }
        RewindPreviewStatus::SafeToRestore
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_a_to_b_to_c_to_d_intervening_external_edit_during_same_turn()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("app.rs");
        let mut log = FileCheckpointLog::default();

        // Tracked edit 1: A -> B
        log.record_tracked_edit(
            "t1",
            "root",
            dir.path().to_path_buf(),
            file.clone(),
            Some(b"A".to_vec()),
            Some(b"B"),
        );
        // External edit B -> C happens outside tracked tool, then Tracked edit 2: C -> D
        fs::write(&file, b"D")?;
        log.record_tracked_edit(
            "t1",
            "root",
            dir.path().to_path_buf(),
            file,
            Some(b"C".to_vec()),
            Some(b"D"),
        );

        let segs = log.segments_for_turn("t1");
        assert_eq!(segs.len(), 2);
        assert!(segs[1].has_intervening_external_edit);
        assert_eq!(
            FileCheckpointLog::preview_restore(segs[1], false, false),
            RewindPreviewStatus::ConflictInterveningExternalEdit
        );
        Ok(())
    }

    #[test]
    fn repeat_read_elision_invalidates_after_window_compaction()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("lib.rs");
        fs::write(&file, b"fn main() {}")?;
        let mut tracker = FileReadTracker::default();
        tracker.record_read(dir.path(), &file, b"fn main() {}", (1, 1), false, 1);

        assert!(tracker.is_unchanged_and_visible(&file, b"fn main() {}", (1, 1)));
        tracker.mark_all_window_evicted();
        assert!(!tracker.is_unchanged_and_visible(&file, b"fn main() {}", (1, 1)));
        assert_eq!(tracker.check_freshness(&file), StalenessCheck::Fresh);
        Ok(())
    }
}
