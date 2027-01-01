use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use vellux_core::atomic_write_bytes;
use vellux_core::is_governed_file;

use crate::file_state::FileCheckpointLog;
use crate::file_state::FileReadTracker;
use crate::file_state::StalenessCheck;
use crate::read::ensure_within_sandbox;

#[derive(Debug, Error)]
pub enum FileEditError {
    #[error("file `{0}` must be read before editing")]
    UnreadFile(PathBuf),
    #[error("file `{0}` was modified externally since last read; re-read before editing")]
    StaleFile(PathBuf),
    #[error("`old_string` was not found in `{0}`")]
    TargetNotFound(PathBuf),
    #[error("`old_string` matched {count} locations in `{path}`; provide more context or set replace_all=true")]
    NonUniqueMatch { path: PathBuf, count: usize },
    #[error("path `{0}` is a governed file requiring explicit user approval")]
    GovernedFileRequiresApproval(PathBuf),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct EditResult {
    pub path: PathBuf,
    pub replacements: usize,
    pub bytes_written: usize,
}

/// Structured `Edit` tool (`old_string` -> `new_string`, `replace_all`) enforcing sandbox root,
/// read-freshness check, governed-file check under `AcceptEdits`, atomic write, and checkpointing.
#[allow(clippy::too_many_arguments)]
pub fn edit_file_structured(
    sandbox_root: &Path,
    target: &Path,
    old_string: &str,
    new_string: &str,
    replace_all: bool,
    auto_accept_edits: bool,
    approved_hook_scripts: &[PathBuf],
    turn_id: &str,
    actor_id: &str,
    turn_index: u64,
    read_tracker: &mut FileReadTracker,
    checkpoints: &mut FileCheckpointLog,
) -> Result<EditResult, FileEditError> {
    let resolved = ensure_within_sandbox(sandbox_root, target)?;
    if auto_accept_edits && is_governed_file(&resolved, sandbox_root, approved_hook_scripts) {
        return Err(FileEditError::GovernedFileRequiresApproval(resolved));
    }

    match read_tracker.check_freshness(&resolved) {
        StalenessCheck::Fresh => {}
        StalenessCheck::Unread => return Err(FileEditError::UnreadFile(resolved)),
        StalenessCheck::ModifiedSinceRead { .. } | StalenessCheck::DeletedSinceRead => {
            return Err(FileEditError::StaleFile(resolved));
        }
    }

    let original_bytes = fs::read(&resolved)?;
    let original_text = String::from_utf8(original_bytes.clone()).map_err(|err| {
        io::Error::new(io::ErrorKind::InvalidData, format!("non-UTF-8 file: {err}"))
    })?;

    let match_count = original_text.matches(old_string).count();
    if match_count == 0 {
        return Err(FileEditError::TargetNotFound(resolved));
    }
    if match_count > 1 && !replace_all {
        return Err(FileEditError::NonUniqueMatch {
            path: resolved,
            count: match_count,
        });
    }

    let updated_text = if replace_all {
        original_text.replace(old_string, new_string)
    } else {
        original_text.replacen(old_string, new_string, 1)
    };
    let updated_bytes = updated_text.as_bytes();
    atomic_write_bytes(&resolved, updated_bytes)?;

    read_tracker.update_after_own_write(sandbox_root, &resolved, updated_bytes, turn_index);
    checkpoints.record_tracked_edit(
        turn_id,
        actor_id,
        sandbox_root.to_path_buf(),
        resolved.clone(),
        Some(original_bytes),
        Some(updated_bytes),
    );

    Ok(EditResult {
        path: resolved,
        replacements: if replace_all { match_count } else { 1 },
        bytes_written: updated_bytes.len(),
    })
}

/// Structured `Write` tool creating or overwriting a file with freshness check on existing files,
/// governed-file guard, atomic replacement, and checkpoint recording.
#[allow(clippy::too_many_arguments)]
pub fn write_file_structured(
    sandbox_root: &Path,
    target: &Path,
    content: &str,
    auto_accept_edits: bool,
    approved_hook_scripts: &[PathBuf],
    turn_id: &str,
    actor_id: &str,
    turn_index: u64,
    read_tracker: &mut FileReadTracker,
    checkpoints: &mut FileCheckpointLog,
) -> Result<EditResult, FileEditError> {
    let parent = target.parent().unwrap_or(sandbox_root);
    let canon_parent = ensure_within_sandbox(sandbox_root, parent)?;
    let file_name = target.file_name().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "target path has no file name")
    })?;
    let resolved = canon_parent.join(file_name);

    if auto_accept_edits && is_governed_file(&resolved, sandbox_root, approved_hook_scripts) {
        return Err(FileEditError::GovernedFileRequiresApproval(resolved));
    }

    let before_bytes = if resolved.exists() {
        let canon_existing = ensure_within_sandbox(sandbox_root, &resolved)?;
        match read_tracker.check_freshness(&canon_existing) {
            StalenessCheck::Fresh => Some(fs::read(&canon_existing)?),
            StalenessCheck::Unread => return Err(FileEditError::UnreadFile(canon_existing)),
            StalenessCheck::ModifiedSinceRead { .. } | StalenessCheck::DeletedSinceRead => {
                return Err(FileEditError::StaleFile(canon_existing));
            }
        }
    } else {
        None
    };

    let bytes = content.as_bytes();
    atomic_write_bytes(&resolved, bytes)?;
    let canon_after = dunce::canonicalize(&resolved).unwrap_or(resolved);
    read_tracker.update_after_own_write(sandbox_root, &canon_after, bytes, turn_index);
    checkpoints.record_tracked_edit(
        turn_id,
        actor_id,
        sandbox_root.to_path_buf(),
        canon_after.clone(),
        before_bytes,
        Some(bytes),
    );

    Ok(EditResult {
        path: canon_after,
        replacements: 1,
        bytes_written: bytes.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edit_blocks_unread_stale_and_non_unique_then_records_checkpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let file = root.path().join("code.rs");
        fs::write(&file, "let x = 1;\nlet y = 1;\n")?;

        let mut tracker = FileReadTracker::default();
        let mut checkpoints = FileCheckpointLog::default();

        // Unread rejected
        assert!(matches!(
            edit_file_structured(
                root.path(),
                &file,
                "let x = 1;",
                "let x = 2;",
                false,
                true,
                &[],
                "t1",
                "root",
                1,
                &mut tracker,
                &mut checkpoints,
            ),
            Err(FileEditError::UnreadFile(_))
        ));

        // Read then non-unique rejected
        let bytes = fs::read(&file)?;
        tracker.record_read(root.path(), &file, &bytes, (1, 2), false, 1);
        assert!(matches!(
            edit_file_structured(
                root.path(),
                &file,
                "1",
                "2",
                false,
                true,
                &[],
                "t1",
                "root",
                1,
                &mut tracker,
                &mut checkpoints,
            ),
            Err(FileEditError::NonUniqueMatch { count: 2, .. })
        ));

        // Unique edit succeeds and updates checkpoint
        let res = edit_file_structured(
            root.path(),
            &file,
            "let x = 1;",
            "let x = 2;",
            false,
            true,
            &[],
            "t1",
            "root",
            1,
            &mut tracker,
            &mut checkpoints,
        )?;
        assert_eq!(res.replacements, 1);
        assert_eq!(checkpoints.segments_for_turn("t1").len(), 1);

        // External edit makes next edit fail as StaleFile
        fs::write(&file, "external edit")?;
        assert!(matches!(
            edit_file_structured(
                root.path(),
                &file,
                "external",
                "mine",
                false,
                true,
                &[],
                "t1",
                "root",
                1,
                &mut tracker,
                &mut checkpoints,
            ),
            Err(FileEditError::StaleFile(_))
        ));
        Ok(())
    }
}
