use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use chrono::DateTime;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::Digest;
use sha2::Sha256;
use tempfile::Builder as TempFileBuilder;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RecoveryError {
    #[error("I/O error while accessing recovery store at {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to serialize or deserialize recovery state at {path}: {source}")]
    Json {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
}

/// Computes lowercase hex SHA-256 digest.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn canonicalize_existing_prefix(path: &Path) -> PathBuf {
    if let Ok(resolved) = dunce::canonicalize(path) {
        return resolved;
    }
    let mut suffix = Vec::new();
    let mut cur = path;
    while let Some(parent) = cur.parent() {
        let Some(name) = cur.file_name() else {
            break;
        };
        suffix.push(name.to_os_string());
        if let Ok(resolved_parent) = dunce::canonicalize(parent) {
            let mut out = resolved_parent;
            for part in suffix.into_iter().rev() {
                out.push(part);
            }
            return out;
        }
        cur = parent;
    }
    path.to_path_buf()
}

/// Normalizes a filesystem path into a canonical forward-slash string for stable cross-platform hashing.
#[must_use]
pub fn normalize_path_for_hash(path: &Path) -> String {
    let resolved = canonicalize_existing_prefix(path);
    let raw = resolved.to_string_lossy().replace('\\', "/");
    let trimmed = raw.trim_end_matches('/');
    #[cfg(windows)]
    {
        trimmed.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        trimmed.to_string()
    }
}

/// Branch-scoped tombstone preventing accidental cross-branch deletion or hiding of `.memory/` topics.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct BranchScopedTombstone {
    pub topic_path: String,
    pub deleted_content_hash: String,
    pub git_branch: String,
    pub deleted_at: DateTime<Utc>,
}

/// Multi-topic / rename in-flight commit progress persisted in D4 `state.json` (D11).
/// Branch and worktree scope prevent cross-branch recovery from deleting valid files.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct CommitOpProgress {
    pub proposal_id: String,
    pub op_kind: String,
    #[serde(default)]
    pub git_branch: String,
    #[serde(default)]
    pub worktree_root: Option<PathBuf>,
    pub old_path: Option<String>,
    pub new_path: Option<String>,
    pub expected_old_hash: Option<String>,
    pub expected_new_hash: Option<String>,
    pub index_updated: bool,
    pub completed: bool,
}

/// Derives a deterministic notification delivery ID for one execution attempt and event sequence.
#[must_use]
pub fn derive_delivery_id(
    parent_thread_id: &str,
    agent_id: &str,
    execution_attempt_id: &str,
    event_seq: u64,
) -> String {
    let raw = format!("{parent_thread_id}\0{agent_id}\0{execution_attempt_id}\0{event_seq}");
    format!("dlv-{}", &sha256_hex(raw.as_bytes())[..24])
}

/// Pending offline background/subagent notification delivery record (D11).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct PendingDeliveryRecord {
    pub delivery_id: String,
    pub agent_id: String,
    #[serde(default)]
    pub execution_attempt_id: String,
    #[serde(default)]
    pub event_seq: u64,
    pub parent_thread_id: String,
    pub summary: String,
    pub artifacts_note: Option<String>,
    pub confirmed_in_parent_history: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeOwnershipState {
    Managed,
    OutcomeInspecting,
    Cleaned,
    CleanupFailed,
    RetainedWithArtifacts,
}

/// Managed worktree ownership record for crash-safe artifact retention and cleanup retry (O8 / D11).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct WorktreeOwnershipRecord {
    pub agent_id: String,
    pub worktree_path: PathBuf,
    pub base_commit_oid: String,
    pub retained_branch: Option<String>,
    pub retained_head_oid: Option<String>,
    pub state: WorktreeOwnershipState,
    pub note: Option<String>,
}

/// Persisted runtime state file under `~/.codex/vellux-runtime/<project-hash>/state.json`.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeStateFile {
    pub sessions_since_consolidation: usize,
    pub last_consolidation_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub tombstones: Vec<BranchScopedTombstone>,
    #[serde(default)]
    pub active_commit_progress: Vec<CommitOpProgress>,
    #[serde(default)]
    pub pending_deliveries: Vec<PendingDeliveryRecord>,
    #[serde(default)]
    pub worktrees: BTreeMap<String, WorktreeOwnershipRecord>,
}

/// Per-asset migration status (O9).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AssetMigrationState {
    Pending,
    Previewed,
    Applied,
    DisabledPendingReview,
    Skipped,
    Conflict,
    Failed,
}

/// Per-asset record inside a migration batch tracking hashes and required restrictions (O9).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct MigrationAssetRecord {
    pub asset_id: String,
    pub asset_kind: String,
    pub source_hash: String,
    pub preview_target_hash: Option<String>,
    pub applied_hash: Option<String>,
    #[serde(default)]
    pub required_restrictions: Vec<String>,
    pub state: AssetMigrationState,
    pub reason: Option<String>,
}

/// Persisted migration batch under `~/.codex/migrations/batches/<id>.json` (O9 / D11).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct MigrationBatchRecord {
    pub batch_id: String,
    pub created_at: DateTime<Utc>,
    pub assets: BTreeMap<String, MigrationAssetRecord>,
}

/// Atomically writes `bytes` to `path` using a same-directory `.tmp` file + `sync_all()` +
/// OS atomic replace (`NamedTempFile::persist`, never deleting the existing target beforehand).
pub fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let mut tmp = TempFileBuilder::new()
        .prefix(".vellux-")
        .suffix(".tmp")
        .tempfile_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|err| err.error)?;
    Ok(())
}

/// Atomic JSON persistence helper for D11 recovery records.
pub struct RecoveryStore;

impl RecoveryStore {
    pub fn load_or_default<T>(path: &Path) -> Result<T, RecoveryError>
    where
        T: DeserializeOwned + Default,
    {
        if !path.exists() {
            return Ok(T::default());
        }
        let raw = fs::read_to_string(path).map_err(|source| RecoveryError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        if raw.trim().is_empty() {
            return Ok(T::default());
        }
        serde_json::from_str(&raw).map_err(|source| RecoveryError::Json {
            path: path.to_path_buf(),
            source,
        })
    }

    pub fn save_atomic<T>(path: &Path, value: &T) -> Result<(), RecoveryError>
    where
        T: Serialize,
    {
        let encoded = serde_json::to_vec_pretty(value).map_err(|source| RecoveryError::Json {
            path: path.to_path_buf(),
            source,
        })?;
        atomic_write_bytes(path, &encoded).map_err(|source| RecoveryError::Io {
            path: path.to_path_buf(),
            source,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_store_round_trips_runtime_state() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("state.json");

        let mut state = RuntimeStateFile {
            sessions_since_consolidation: 3,
            ..Default::default()
        };
        state.tombstones.push(BranchScopedTombstone {
            topic_path: "arch.md".to_string(),
            deleted_content_hash: sha256_hex(b"old"),
            git_branch: "main".to_string(),
            deleted_at: Utc::now(),
        });

        RecoveryStore::save_atomic(&path, &state)?;
        let loaded: RuntimeStateFile = RecoveryStore::load_or_default(&path)?;
        assert_eq!(loaded, state);
        Ok(())
    }

    #[test]
    fn normalize_path_for_hash_canonicalizes_existing_parent_for_missing_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let root_norm = normalize_path_for_hash(dir.path());
        let missing_child = dir.path().join("nested").join("design.md");
        let child_norm = normalize_path_for_hash(&missing_child);
        assert_eq!(child_norm, format!("{root_norm}/nested/design.md"));
        Ok(())
    }
}
