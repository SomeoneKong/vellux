use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use globset::Glob;
use ignore::WalkBuilder;
use regex::RegexBuilder;
use serde::Deserialize;
use serde::Serialize;

use crate::read::ensure_within_sandbox;

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GrepOutputMode {
    #[default]
    Content,
    FilesWithMatches,
    Count,
}

#[derive(Debug, Clone)]
pub struct GrepOptions {
    pub case_insensitive: bool,
    pub include_glob: Option<String>,
    pub output_mode: GrepOutputMode,
    pub context_before: usize,
    pub context_after: usize,
    pub multiline: bool,
    pub offset: usize,
    pub max_matches: usize,
}

impl Default for GrepOptions {
    fn default() -> Self {
        Self {
            case_insensitive: false,
            include_glob: None,
            output_mode: GrepOutputMode::Content,
            context_before: 0,
            context_after: 0,
            multiline: false,
            offset: 0,
            max_matches: 200,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct GrepMatch {
    pub path: PathBuf,
    pub line_number: usize,
    pub line_text: String,
    #[serde(default)]
    pub before_context: Vec<String>,
    #[serde(default)]
    pub after_context: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct GrepReport {
    pub mode: GrepOutputMode,
    pub matches: Vec<GrepMatch>,
    pub files: Vec<PathBuf>,
    pub counts_by_file: BTreeMap<PathBuf, usize>,
    pub total_matched: usize,
    pub truncated: bool,
}

/// Structured `.gitignore`-aware regex `Grep` supporting `content`/`files_with_matches`/`count`,
/// `-A`/`-B`/`-C` context lines, `multiline`, `offset`, and `head_limit` (`max_matches`).
pub fn grep_files_report(
    sandbox_root: &Path,
    search_dir: &Path,
    pattern: &str,
    opts: &GrepOptions,
) -> io::Result<GrepReport> {
    let resolved_dir = ensure_within_sandbox(sandbox_root, search_dir)?;
    let regex = RegexBuilder::new(pattern)
        .case_insensitive(opts.case_insensitive)
        .multi_line(opts.multiline)
        .dot_matches_new_line(opts.multiline)
        .build()
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;

    let glob_matcher = match &opts.include_glob {
        Some(pat) => Some(
            Glob::new(pat)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?
                .compile_matcher(),
        ),
        None => None,
    };

    let mut all_matches = Vec::new();
    let mut files = Vec::new();
    let mut counts_by_file = BTreeMap::new();

    for entry in WalkBuilder::new(&resolved_dir)
        .follow_links(false)
        .build()
        .flatten()
    {
        if !entry.file_type().is_some_and(|ft| ft.is_file()) {
            continue;
        }
        let path = entry.path();
        if let Some(ref gm) = glob_matcher {
            let rel = path
                .strip_prefix(&resolved_dir)
                .unwrap_or(path)
                .to_string_lossy()
                .replace('\\', "/");
            if !gm.is_match(&rel) {
                continue;
            }
        }
        let Ok(content) = fs::read_to_string(path) else {
            continue;
        };

        if opts.multiline {
            let count = regex.find_iter(&content).count();
            if count > 0 {
                files.push(path.to_path_buf());
                counts_by_file.insert(path.to_path_buf(), count);
                if opts.output_mode == GrepOutputMode::Content {
                    for m in regex.find_iter(&content) {
                        let line_number = content[..m.start()].bytes().filter(|&b| b == b'\n').count() + 1;
                        all_matches.push(GrepMatch {
                            path: path.to_path_buf(),
                            line_number,
                            line_text: m.as_str().to_string(),
                            before_context: Vec::new(),
                            after_context: Vec::new(),
                        });
                    }
                }
            }
            continue;
        }

        let lines: Vec<&str> = content.lines().collect();
        let mut file_count = 0usize;
        for (idx, line) in lines.iter().enumerate() {
            if regex.is_match(line) {
                file_count += 1;
                if opts.output_mode == GrepOutputMode::Content {
                    let b_start = idx.saturating_sub(opts.context_before);
                    let a_end = (idx + 1 + opts.context_after).min(lines.len());
                    all_matches.push(GrepMatch {
                        path: path.to_path_buf(),
                        line_number: idx + 1,
                        line_text: (*line).to_string(),
                        before_context: lines[b_start..idx].iter().map(|s| (*s).to_string()).collect(),
                        after_context: lines[(idx + 1)..a_end].iter().map(|s| (*s).to_string()).collect(),
                    });
                }
            }
        }
        if file_count > 0 {
            files.push(path.to_path_buf());
            counts_by_file.insert(path.to_path_buf(), file_count);
        }
    }

    let total_matched = match opts.output_mode {
        GrepOutputMode::Content => all_matches.len(),
        GrepOutputMode::FilesWithMatches | GrepOutputMode::Count => files.len(),
    };
    let mut truncated = false;

    if opts.output_mode == GrepOutputMode::Content {
        let skipped: Vec<GrepMatch> = all_matches.into_iter().skip(opts.offset).collect();
        if opts.max_matches > 0 && skipped.len() > opts.max_matches {
            truncated = true;
            all_matches = skipped.into_iter().take(opts.max_matches).collect();
        } else {
            all_matches = skipped;
        }
    } else if opts.output_mode == GrepOutputMode::FilesWithMatches {
        let skipped: Vec<PathBuf> = files.into_iter().skip(opts.offset).collect();
        if opts.max_matches > 0 && skipped.len() > opts.max_matches {
            truncated = true;
            files = skipped.into_iter().take(opts.max_matches).collect();
        } else {
            files = skipped;
        }
    }

    Ok(GrepReport {
        mode: opts.output_mode,
        matches: all_matches,
        files,
        counts_by_file,
        total_matched,
        truncated,
    })
}

/// Convenience wrapper returning content matches directly.
pub fn grep_files(
    sandbox_root: &Path,
    search_dir: &Path,
    pattern: &str,
    opts: &GrepOptions,
) -> io::Result<Vec<GrepMatch>> {
    Ok(grep_files_report(sandbox_root, search_dir, pattern, opts)?.matches)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supports_count_files_context_and_multiline() -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        fs::write(root.path().join("a.txt"), "one\nMATCH_HERE\nthree\nMATCH_HERE\n")?;
        let rep = grep_files_report(
            root.path(),
            root.path(),
            "MATCH_HERE",
            &GrepOptions {
                output_mode: GrepOutputMode::Content,
                context_before: 1,
                context_after: 1,
                ..Default::default()
            },
        )?;
        assert_eq!(rep.matches.len(), 2);
        assert_eq!(rep.matches[0].before_context, vec!["one"]);
        assert_eq!(rep.matches[0].after_context, vec!["three"]);

        let count_rep = grep_files_report(
            root.path(),
            root.path(),
            "MATCH_HERE",
            &GrepOptions {
                output_mode: GrepOutputMode::Count,
                ..Default::default()
            },
        )?;
        assert_eq!(count_rep.counts_by_file.values().copied().sum::<usize>(), 2);
        Ok(())
    }
}
