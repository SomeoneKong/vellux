use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::time::SystemTime;

use globset::Glob;
use ignore::WalkBuilder;
use serde::Deserialize;
use serde::Serialize;

use crate::read::ensure_within_sandbox;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct GlobResult {
    pub matches: Vec<PathBuf>,
    pub total_matched: usize,
    pub truncated: bool,
}

/// Structured `.gitignore`-aware `Glob` tool scoped within `sandbox_root`, sorted by mtime
/// descending (newest modified first) with total-match count and truncation indicator.
pub fn glob_files(
    sandbox_root: &Path,
    search_dir: &Path,
    pattern: &str,
    max_results: usize,
) -> io::Result<GlobResult> {
    let resolved_dir = ensure_within_sandbox(sandbox_root, search_dir)?;
    let matcher = Glob::new(pattern)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?
        .compile_matcher();

    let mut found: Vec<(SystemTime, PathBuf)> = Vec::new();

    for entry in WalkBuilder::new(&resolved_dir)
        .follow_links(false)
        .build()
        .flatten()
    {
        if !entry.file_type().is_some_and(|ft| ft.is_file()) {
            continue;
        }
        let path = entry.path();
        let Ok(rel) = path.strip_prefix(&resolved_dir) else {
            continue;
        };
        let rel_norm = rel.to_string_lossy().replace('\\', "/");
        if matcher.is_match(&rel_norm) {
            let mtime = entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .unwrap_or(SystemTime::UNIX_EPOCH);
            found.push((mtime, path.to_path_buf()));
        }
    }

    // Sort newest mtime first, tie-break deterministically by path
    found.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let total_matched = found.len();
    let truncated = max_results > 0 && total_matched > max_results;
    let matches = if truncated {
        found.into_iter().take(max_results).map(|(_, p)| p).collect()
    } else {
        found.into_iter().map(|(_, p)| p).collect()
    };

    Ok(GlobResult {
        matches,
        total_matched,
        truncated,
    })
}
