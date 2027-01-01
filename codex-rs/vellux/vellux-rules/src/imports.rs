use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use vellux_core::InstructionFilesMode;
use vellux_core::MemoryMode;
use vellux_core::normalize_path_for_hash;

pub const MAX_AT_IMPORT_HOPS: usize = 5;

#[derive(Debug, Clone)]
pub struct ImportOptions {
    pub worktree_root: PathBuf,
    pub mode: InstructionFilesMode,
    pub memory_mode: MemoryMode,
    pub repo_trusted: bool,
    /// Out-of-root imports are forbidden for lazy subdirectory rules and require explicit approval.
    pub allow_out_of_root: bool,
    pub max_total_bytes: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportExpansionResult {
    pub expanded_text: String,
    pub imported_paths: Vec<PathBuf>,
    pub warnings: Vec<String>,
}

/// Expands `@path` directives while skipping fenced code blocks, inline code, and HTML comments,
/// enforcing a 5-hop depth cap, canonical cycle detection, mode exclusion, and `.memory/` trust gates.
#[must_use]
pub fn expand_at_path_imports(
    content: &str,
    base_dir: &Path,
    opts: &ImportOptions,
) -> ImportExpansionResult {
    let mut visited = HashSet::new();
    let mut imported_paths = Vec::new();
    let mut warnings = Vec::new();
    let mut total_bytes = content.len();

    let expanded = expand_recursive(
        content,
        base_dir,
        opts,
        0,
        &mut visited,
        &mut imported_paths,
        &mut warnings,
        &mut total_bytes,
    );

    ImportExpansionResult {
        expanded_text: expanded,
        imported_paths,
        warnings,
    }
}

#[allow(clippy::too_many_arguments)]
fn expand_recursive(
    content: &str,
    base_dir: &Path,
    opts: &ImportOptions,
    depth: usize,
    visited: &mut HashSet<String>,
    imported_paths: &mut Vec<PathBuf>,
    warnings: &mut Vec<String>,
    total_bytes: &mut usize,
) -> String {
    let refs = extract_at_references(content);
    if refs.is_empty() {
        return content.to_string();
    }

    let mut out = String::from(content);
    let norm_root = normalize_path_for_hash(&opts.worktree_root);

    for raw_ref in refs {
        if depth >= MAX_AT_IMPORT_HOPS {
            warnings.push(format!(
                "Skipped `@{raw_ref}`: exceeded maximum {MAX_AT_IMPORT_HOPS}-hop import depth."
            ));
            continue;
        }

        let candidate = base_dir.join(&raw_ref);
        let Ok(canonical) = dunce::canonicalize(&candidate) else {
            warnings.push(format!("Skipped `@{raw_ref}`: file not found."));
            continue;
        };
        let norm_target = normalize_path_for_hash(&canonical);

        // Enforce worktree boundary unless explicitly approved
        let inside_root = norm_target == norm_root
            || norm_target
                .strip_prefix(&norm_root)
                .is_some_and(|rest| rest.starts_with('/'));
        if !inside_root && !opts.allow_out_of_root {
            warnings.push(format!(
                "Blocked `@{raw_ref}`: target escapes worktree root."
            ));
            continue;
        }

        // Enforce memory_mode and untrusted `.memory/` gate on every hop
        let is_project_memory = norm_target
            .strip_prefix(&norm_root)
            .is_some_and(|rest| rest == "/.memory" || rest.starts_with("/.memory/"));
        if is_project_memory {
            if opts.memory_mode == MemoryMode::CodexNative {
                warnings.push(format!(
                    "Blocked `@{raw_ref}`: `.memory/` auto-import is disabled under memory_mode = codex_native."
                ));
                continue;
            }
            if !opts.repo_trusted {
                warnings.push(format!(
                    "Blocked `@{raw_ref}`: `.memory/` cannot be imported in an untrusted repository."
                ));
                continue;
            }
        }

        // Enforce mode exclusions on every hop (ManagedOnly blocks all project/user instruction files)
        let file_name = canonical
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        let is_agents_file = file_name.eq_ignore_ascii_case("AGENTS.md")
            || file_name.eq_ignore_ascii_case("AGENTS.override.md");
        let is_project_claude_instruction = file_name.eq_ignore_ascii_case("CLAUDE.md")
            || file_name.eq_ignore_ascii_case("CLAUDE.local.md")
            || norm_target
                .strip_prefix(&norm_root)
                .is_some_and(|rest| rest.starts_with("/.claude/rules/"));
        if opts.mode == InstructionFilesMode::ManagedOnly
            && (is_agents_file || is_project_claude_instruction || inside_root)
        {
            warnings.push(format!(
                "Blocked `@{raw_ref}`: project/user files cannot be imported under managed-only mode."
            ));
            continue;
        }
        if opts.mode == InstructionFilesMode::ClaudeMd && is_agents_file {
            warnings.push(format!(
                "Blocked `@{raw_ref}`: `AGENTS.md` is excluded under mode {:?}.",
                opts.mode
            ));
            continue;
        }

        if !visited.insert(norm_target) {
            warnings.push(format!("Skipped `@{raw_ref}`: import cycle detected."));
            continue;
        }

        let Ok(file_text) = fs::read_to_string(&canonical) else {
            warnings.push(format!("Skipped `@{raw_ref}`: failed to read UTF-8 text."));
            continue;
        };

        let import_cost = file_text.len().saturating_add(2);
        if opts.max_total_bytes > 0 && total_bytes.saturating_add(import_cost) > opts.max_total_bytes {
            warnings.push(format!(
                "Skipped `@{raw_ref}`: instruction budget ({} bytes) exceeded.",
                opts.max_total_bytes
            ));
            continue;
        }
        *total_bytes += import_cost;
        imported_paths.push(canonical.clone());

        let child_dir = canonical.parent().unwrap_or(base_dir);
        let nested = expand_recursive(
            &file_text,
            child_dir,
            opts,
            depth + 1,
            visited,
            imported_paths,
            warnings,
            total_bytes,
        );
        out.push_str("\n\n");
        out.push_str(&nested);
    }

    out
}

/// Extracts `@path` references while ignoring fenced code blocks, inline code spans, and HTML comments.
fn extract_at_references(content: &str) -> Vec<String> {
    let mut results = Vec::new();
    let mut in_fence = false;
    let mut fence_char = '`';
    let mut in_html_comment = false;

    for line in content.lines() {
        let trimmed = line.trim_start();
        if !in_html_comment && (trimmed.starts_with("```") || trimmed.starts_with("~~~")) {
            let ch = trimmed.chars().next().unwrap_or('`');
            if !in_fence {
                in_fence = true;
                fence_char = ch;
                continue;
            } else if ch == fence_char {
                in_fence = false;
                continue;
            }
        }
        if in_fence {
            continue;
        }

        let bytes = line.as_bytes();
        let mut i = 0;
        let mut in_inline_code = false;
        while i < bytes.len() {
            if !in_inline_code && !in_html_comment && bytes[i..].starts_with(b"<!--") {
                in_html_comment = true;
                i += 4;
                continue;
            }
            if in_html_comment {
                if bytes[i..].starts_with(b"-->") {
                    in_html_comment = false;
                    i += 3;
                } else {
                    i += line[i..].chars().next().map_or(1, char::len_utf8);
                }
                continue;
            }
            if bytes[i] == b'`' {
                in_inline_code = !in_inline_code;
                i += 1;
                continue;
            }
            if !in_inline_code && bytes[i] == b'@' {
                let prev_ok = i == 0 || bytes[i - 1].is_ascii_whitespace() || bytes[i - 1] == b'(';
                if prev_ok {
                    let start = i + 1;
                    let mut end = start;
                    while end < bytes.len() {
                        let ch = line[end..].chars().next().unwrap_or(' ');
                        if ch.is_whitespace() || matches!(ch, ')' | ',' | ';' | '"' | '\'') {
                            break;
                        }
                        end += ch.len_utf8();
                    }
                    if end > start {
                        let candidate = &line[start..end];
                        // Ignore email addresses and decorators without path/extension markers
                        if candidate.contains('/') || candidate.contains('.') {
                            results.push(candidate.to_string());
                        }
                    }
                    i = end;
                    continue;
                }
            }
            i += line[i..].chars().next().map_or(1, char::len_utf8);
        }
    }

    results
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_code_blocks_inline_code_and_html_comments_and_blocks_cycles()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        fs::write(dir.path().join("a.md"), "From A\n@b.md")?;
        fs::write(dir.path().join("b.md"), "From B\n@a.md")?;
        fs::create_dir_all(dir.path().join(".memory"))?;
        fs::write(dir.path().join(".memory/secret.md"), "TOP_SECRET_PAYLOAD")?;

        let root_doc = "\
```
@a.md
```
Inline `@b.md` and <!-- @b.md -->
Real import: @a.md
Untrusted mem: @.memory/secret.md
";
        let opts = ImportOptions {
            worktree_root: dir.path().to_path_buf(),
            mode: InstructionFilesMode::ClaudeMdOrAgentsMd,
            memory_mode: MemoryMode::CcProject,
            repo_trusted: false,
            allow_out_of_root: false,
            max_total_bytes: 32_768,
        };
        let res = expand_at_path_imports(root_doc, dir.path(), &opts);
        assert!(res.expanded_text.contains("From A"));
        assert!(res.expanded_text.contains("From B"));
        assert!(!res.expanded_text.contains("TOP_SECRET_PAYLOAD"));
        assert!(res.warnings.iter().any(|w| w.contains("cycle")));
        assert!(res.warnings.iter().any(|w| w.contains("untrusted")));

        // ManagedOnly blocks importing project CLAUDE.md, and CodexNative blocks @.memory/
        fs::write(dir.path().join("CLAUDE.md"), "PROJECT_CLAUDE_BODY")?;
        let managed_opts = ImportOptions {
            worktree_root: dir.path().to_path_buf(),
            mode: InstructionFilesMode::ManagedOnly,
            memory_mode: MemoryMode::CcProject,
            repo_trusted: true,
            allow_out_of_root: false,
            max_total_bytes: 32_768,
        };
        let managed_res = expand_at_path_imports("See @CLAUDE.md", dir.path(), &managed_opts);
        assert!(!managed_res.expanded_text.contains("PROJECT_CLAUDE_BODY"));

        let native_mem_opts = ImportOptions {
            worktree_root: dir.path().to_path_buf(),
            mode: InstructionFilesMode::ClaudeMdOrAgentsMd,
            memory_mode: MemoryMode::CodexNative,
            repo_trusted: true,
            allow_out_of_root: false,
            max_total_bytes: 32_768,
        };
        let native_mem_res =
            expand_at_path_imports("See @.memory/secret.md", dir.path(), &native_mem_opts);
        assert!(!native_mem_res.expanded_text.contains("TOP_SECRET_PAYLOAD"));
        Ok(())
    }

    #[test]
    fn handles_multibyte_utf8_chinese_text_and_comments_without_panicking() {
        let content = "# 本项目说明\n<!-- 中文注释 @ignored.md -->\n请参考 @docs/指南.md 以及 `中文`。\n";
        let refs = extract_at_references(content);
        assert_eq!(refs, vec!["docs/指南.md".to_string()]);
    }
}
