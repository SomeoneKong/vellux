use std::fs;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::sync::LazyLock;

use regex::Regex;
use thiserror::Error;
use vellux_core::normalize_path_for_hash;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MemorySecurityError {
    #[error("repository is not trusted; automatic `.memory/` access is blocked")]
    RepositoryUntrusted,
    #[error("invalid memory file path `{0}`: must be a relative `.md` file without traversal")]
    InvalidRelativeMarkdownPath(String),
    #[error("symlink or junction detected in memory path `{0}`")]
    SymlinkRejected(PathBuf),
    #[error("target path `{0}` escapes allowed memory root")]
    EscapesMemoryRoot(PathBuf),
    #[error("suspected credential or secret detected in memory content")]
    SecretDetected,
}

static SECRET_PATTERNS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
    let raw = [
        r"(?i)\bsk-[a-zA-Z0-9_-]{20,}\b",
        r"(?i)\bgh[pousr]_[a-zA-Z0-9]{20,}\b",
        r"(?i)\bAKIA[0-9A-Z]{16}\b",
        r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
        r"(?i)\b(api[_-]?key|access[_-]?token|secret[_-]?key)\s*[:=]\s*['\x22]?[A-Za-z0-9_\-\.]{16,}",
    ];
    raw.iter().filter_map(|p| Regex::new(p).ok()).collect()
});

#[must_use]
pub fn contains_suspected_secret(text: &str) -> bool {
    SECRET_PATTERNS.iter().any(|re| re.is_match(text))
}

#[must_use]
pub fn redact_secrets(text: &str) -> String {
    let mut out = text.to_string();
    for re in SECRET_PATTERNS.iter() {
        out = re.replace_all(&out, "[REDACTED_SECRET]").into_owned();
    }
    out
}

/// Validates that `relative_topic` is a clean relative `.md` path under `memory_root`,
/// with no `..` traversal and no symlink/junction segments anywhere along the path.
pub fn validate_memory_target_path(
    memory_root: &Path,
    relative_topic: &str,
) -> Result<PathBuf, MemorySecurityError> {
    let rel = Path::new(relative_topic);
    if rel.is_absolute() || relative_topic.trim().is_empty() {
        return Err(MemorySecurityError::InvalidRelativeMarkdownPath(
            relative_topic.to_string(),
        ));
    }
    for comp in rel.components() {
        match comp {
            Component::Normal(_) => {}
            _ => {
                return Err(MemorySecurityError::InvalidRelativeMarkdownPath(
                    relative_topic.to_string(),
                ));
            }
        }
    }
    if rel.extension().and_then(|e| e.to_str()) != Some("md") {
        return Err(MemorySecurityError::InvalidRelativeMarkdownPath(
            relative_topic.to_string(),
        ));
    }

    // Check memory_root itself if it already exists
    if memory_root.exists()
        && fs::symlink_metadata(memory_root)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false)
    {
        return Err(MemorySecurityError::SymlinkRejected(
            memory_root.to_path_buf(),
        ));
    }

    // Check every existing path prefix for symlink/junction
    let mut cursor = memory_root.to_path_buf();
    for comp in rel.components() {
        cursor.push(comp);
        if cursor.exists()
            && fs::symlink_metadata(&cursor)
                .map(|m| m.file_type().is_symlink())
                .unwrap_or(false)
        {
            return Err(MemorySecurityError::SymlinkRejected(cursor));
        }
    }

    let norm_root = normalize_path_for_hash(memory_root);
    let norm_target = normalize_path_for_hash(&cursor);
    if !norm_target
        .strip_prefix(&norm_root)
        .is_some_and(|rest| rest.starts_with('/'))
    {
        return Err(MemorySecurityError::EscapesMemoryRoot(cursor));
    }

    Ok(cursor)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_clean_markdown_paths_and_blocks_traversal_and_secrets() {
        let root = PathBuf::from("D:/repo/.memory");
        assert!(validate_memory_target_path(&root, "arch.md").is_ok());
        assert!(validate_memory_target_path(&root, "agents/reviewer/notes.md").is_ok());
        assert!(validate_memory_target_path(&root, "../evil.md").is_err());
        assert!(validate_memory_target_path(&root, "script.sh").is_err());

        assert!(contains_suspected_secret("token: sk-abcdefghijklmnopqrstuvwx"));
        assert!(contains_suspected_secret("-----BEGIN RSA PRIVATE KEY-----"));
        assert!(!contains_suspected_secret("Architecture uses OS flock locks."));
        assert_eq!(
            redact_secrets("key=sk-abcdefghijklmnopqrstuvwx"),
            "key=[REDACTED_SECRET]"
        );
    }
}
