use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use globset::Glob;
use globset::GlobSet;
use globset::GlobSetBuilder;
use vellux_core::InstructionFilesMode;
use vellux_core::MemoryMode;
use vellux_core::normalize_path_for_hash;
use vellux_core::sha256_hex;

use crate::conditional::ConditionalRuleEngine;
use crate::imports::ImportOptions;
use crate::imports::expand_at_path_imports;
use crate::modes::InstructionDocument;
use crate::modes::InstructionSourceKind;
use crate::modes::ResolvedInstructions;
use crate::modes::resolve_four_modes;
use crate::window::RuleDelta;
use crate::window::WindowVisibilityTracker;

#[derive(Debug, Clone)]
pub struct DiscoveryOptions {
    pub worktree_root: PathBuf,
    pub cwd: PathBuf,
    pub codex_home: PathBuf,
    pub mode: InstructionFilesMode,
    pub memory_mode: MemoryMode,
    pub repo_trusted: bool,
    pub project_max_bytes: usize,
    pub claude_md_excludes: Vec<String>,
}

/// Discovers global and project ancestor Claude instructions (`.claude/CLAUDE.md`, `CLAUDE.md`,
/// `CLAUDE.local.md`, unconditional `.claude/rules/*.md`), merges with upstream `AGENTS.md` docs
/// under the four-mode matrix, and expands `@path` imports safely.
#[must_use]
pub fn discover_and_resolve_instructions(
    opts: &DiscoveryOptions,
    upstream_docs: Vec<InstructionDocument>,
) -> ResolvedInstructions {
    let excludes = compile_excludes(&opts.claude_md_excludes);
    let mut docs = upstream_docs;
    let mut warnings = Vec::new();

    // 1. Global Claude instructions under ~/.codex/{CLAUDE.md, rules/*.md}
    if opts.mode != InstructionFilesMode::ManagedOnly {
        let global_claude = opts.codex_home.join("CLAUDE.md");
        if let Some(doc) = read_doc_if_allowed(
            &global_claude,
            &opts.codex_home,
            InstructionSourceKind::GlobalClaude,
            false,
            false,
            &excludes,
        ) {
            docs.push(doc);
        }
        load_rules_dir_into(
            &opts.codex_home.join("rules"),
            InstructionSourceKind::GlobalClaude,
            &mut docs,
            &mut warnings,
        );
    }

    // 2. Project ancestor chain from worktree_root down to cwd (only when trusted, not ManagedOnly,
    // and project_doc_max_bytes > 0).
    if opts.repo_trusted && opts.mode != InstructionFilesMode::ManagedOnly && opts.project_max_bytes > 0 {
        let ancestor_dirs = collect_ancestor_chain(&opts.worktree_root, &opts.cwd);
        for dir in ancestor_dirs {
            for rel in ["CLAUDE.md", ".claude/CLAUDE.md", "CLAUDE.local.md"] {
                let candidate = dir.join(rel);
                let is_override = rel == "CLAUDE.local.md";
                if let Some(doc) = read_doc_if_allowed(
                    &candidate,
                    &opts.worktree_root,
                    InstructionSourceKind::ProjectClaude,
                    is_override,
                    false,
                    &excludes,
                ) {
                    docs.push(doc);
                }
            }
            load_rules_dir_into(
                &dir.join(".claude").join("rules"),
                InstructionSourceKind::ProjectClaude,
                &mut docs,
                &mut warnings,
            );
        }
    }

    let mut resolved = resolve_four_modes(opts.mode, docs, opts.project_max_bytes);
    resolved.warnings.extend(warnings);

    // 3. Expand `@path` imports on every surviving document while enforcing a shared
    // project-instruction byte budget across all expanded project documents.
    let mut remaining_project_bytes = opts.project_max_bytes;
    let mut expanded_docs = Vec::with_capacity(resolved.documents.len());
    for mut doc in resolved.documents {
        let is_project = matches!(
            doc.source,
            InstructionSourceKind::ProjectClaude | InstructionSourceKind::ProjectAgents
        );
        let max_total_bytes = if is_project {
            if remaining_project_bytes == 0 {
                resolved.warnings.push(format!(
                    "Skipped project instruction `{}` because project_doc_max_bytes ({}) was exhausted.",
                    doc.canonical_path.display(),
                    opts.project_max_bytes
                ));
                continue;
            }
            remaining_project_bytes
        } else if opts.project_max_bytes > 0 {
            opts.project_max_bytes
        } else {
            65_536
        };
        let import_opts = ImportOptions {
            worktree_root: opts.worktree_root.clone(),
            mode: opts.mode,
            memory_mode: opts.memory_mode,
            repo_trusted: opts.repo_trusted,
            allow_out_of_root: false,
            max_total_bytes,
        };
        let base_dir = doc
            .canonical_path
            .parent()
            .unwrap_or(&opts.worktree_root);
        let expanded = expand_at_path_imports(&doc.content, base_dir, &import_opts);
        resolved.warnings.extend(expanded.warnings);
        if is_project {
            if expanded.expanded_text.len() > remaining_project_bytes {
                if doc.content.len() <= remaining_project_bytes {
                    resolved.warnings.push(format!(
                        "Kept unexpanded project instruction `{}` because expanded imports would exceed project_doc_max_bytes ({}).",
                        doc.canonical_path.display(),
                        opts.project_max_bytes
                    ));
                    remaining_project_bytes -= doc.content.len();
                    expanded_docs.push(doc);
                } else {
                    resolved.warnings.push(format!(
                        "Skipped expanded project instruction `{}` because project_doc_max_bytes ({}) would be exceeded.",
                        doc.canonical_path.display(),
                        opts.project_max_bytes
                    ));
                }
                continue;
            }
            remaining_project_bytes -= expanded.expanded_text.len();
        }
        doc.content = expanded.expanded_text;
        expanded_docs.push(doc);
    }
    resolved.documents = expanded_docs;

    resolved
}

/// Lazily loads deep subdirectory `CLAUDE.md` / `.claude/CLAUDE.md` files when tools touch
/// files below the startup `cwd`, respecting `claudeMdExcludes` and O6 window visibility.
#[derive(Debug, Clone)]
pub struct SubdirClaudeLoader {
    worktree_root: PathBuf,
    startup_dirs: HashSet<String>,
    excludes: GlobSet,
    mode: InstructionFilesMode,
    memory_mode: MemoryMode,
    repo_trusted: bool,
}

impl SubdirClaudeLoader {
    #[must_use]
    pub fn new(opts: &DiscoveryOptions) -> Self {
        let startup_dirs = collect_ancestor_chain(&opts.worktree_root, &opts.cwd)
            .into_iter()
            .map(|p| normalize_path_for_hash(&p))
            .collect();
        Self {
            worktree_root: opts.worktree_root.clone(),
            startup_dirs,
            excludes: compile_excludes(&opts.claude_md_excludes),
            mode: opts.mode,
            memory_mode: opts.memory_mode,
            repo_trusted: opts.repo_trusted,
        }
    }

    /// Inspects intermediate subdirectories between `worktree_root` and `touched_path` and emits
    /// O6 `RuleDelta`s for any newly reached or disk-modified subdirectory `CLAUDE.md` files.
    pub fn on_path_touched(
        &self,
        touched_path: &Path,
        tracker: &mut WindowVisibilityTracker,
    ) -> Vec<RuleDelta> {
        if !self.repo_trusted || self.mode == InstructionFilesMode::ManagedOnly {
            return Vec::new();
        }
        let target_dir = if touched_path.is_dir() {
            touched_path
        } else {
            touched_path.parent().unwrap_or(touched_path)
        };
        let norm_root = normalize_path_for_hash(&self.worktree_root);
        let norm_target = normalize_path_for_hash(target_dir);
        if norm_target != norm_root
            && !norm_target
                .strip_prefix(&norm_root)
                .is_some_and(|rest| rest.starts_with('/'))
        {
            return Vec::new();
        }

        let import_opts = ImportOptions {
            worktree_root: self.worktree_root.clone(),
            mode: self.mode,
            memory_mode: self.memory_mode,
            repo_trusted: self.repo_trusted,
            allow_out_of_root: false,
            max_total_bytes: 65_536,
        };

        let mut deltas = Vec::new();
        for dir in collect_ancestor_chain(&self.worktree_root, target_dir) {
            if self.startup_dirs.contains(&normalize_path_for_hash(&dir)) {
                continue;
            }
            for rel in ["CLAUDE.md", ".claude/CLAUDE.md"] {
                let candidate = dir.join(rel);
                if let Some(doc) = read_doc_if_allowed(
                    &candidate,
                    &self.worktree_root,
                    InstructionSourceKind::ProjectClaude,
                    false,
                    false,
                    &self.excludes,
                ) {
                    let expanded = expand_at_path_imports(&doc.content, &dir, &import_opts);
                    let hash = sha256_hex(expanded.expanded_text.as_bytes());
                    if let Some(delta) =
                        tracker.sync_rule(&doc.canonical_path, &hash, &expanded.expanded_text)
                    {
                        deltas.push(delta);
                    }
                }
            }
        }
        deltas
    }
}

fn compile_excludes(patterns: &[String]) -> GlobSet {
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        if let Ok(glob) = Glob::new(pat) {
            builder.add(glob);
        }
    }
    builder.build().unwrap_or_else(|_| GlobSet::empty())
}

fn collect_ancestor_chain(root: &Path, target: &Path) -> Vec<PathBuf> {
    let norm_root = normalize_path_for_hash(root);
    let mut dirs = Vec::new();
    let mut cur = target.to_path_buf();
    loop {
        let norm_cur = normalize_path_for_hash(&cur);
        dirs.push(cur.clone());
        if norm_cur == norm_root {
            break;
        }
        let Some(parent) = cur.parent() else {
            break;
        };
        if !norm_cur.starts_with(&norm_root) {
            return vec![target.to_path_buf()];
        }
        cur = parent.to_path_buf();
    }
    dirs.reverse();
    dirs
}

fn read_doc_if_allowed(
    path: &Path,
    base_root: &Path,
    source: InstructionSourceKind,
    is_override: bool,
    is_conditional: bool,
    excludes: &GlobSet,
) -> Option<InstructionDocument> {
    if !path.is_file() {
        return None;
    }
    let rel = path
        .strip_prefix(base_root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/");
    if excludes.is_match(&rel) {
        return None;
    }
    let content = fs::read_to_string(path).ok()?;
    if content.trim().is_empty() {
        return None;
    }
    let canonical_path = dunce::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    Some(InstructionDocument {
        source,
        canonical_path,
        content,
        is_override,
        is_conditional,
    })
}

fn load_rules_dir_into(
    rules_dir: &Path,
    source: InstructionSourceKind,
    docs: &mut Vec<InstructionDocument>,
    warnings: &mut Vec<String>,
) {
    match ConditionalRuleEngine::load_directory(rules_dir) {
        Ok(engine) => {
            for rule in engine.all_rules() {
                if rule.body.trim().is_empty() {
                    continue;
                }
                if !rule.is_conditional() {
                    docs.push(InstructionDocument {
                        source,
                        canonical_path: rule.path.clone(),
                        content: rule.body.clone(),
                        is_override: false,
                        is_conditional: false,
                    });
                }
            }
        }
        Err(err) => warnings.push(format!("Failed to load rules from {}: {err}", rules_dir.display())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lazy_loads_subdir_claude_md_respecting_excludes_and_compaction()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let home = tempfile::tempdir()?;
        fs::create_dir_all(root.path().join("backend/src"))?;
        fs::create_dir_all(root.path().join("ignored/src"))?;
        fs::write(root.path().join("CLAUDE.md"), "ROOT_GUIDE")?;
        fs::write(root.path().join("backend/CLAUDE.md"), "BACKEND_GUIDE")?;
        fs::write(root.path().join("ignored/CLAUDE.md"), "IGNORED_GUIDE")?;

        let opts = DiscoveryOptions {
            worktree_root: root.path().to_path_buf(),
            cwd: root.path().to_path_buf(),
            codex_home: home.path().to_path_buf(),
            mode: InstructionFilesMode::ClaudeMdOrAgentsMd,
            memory_mode: MemoryMode::CcProject,
            repo_trusted: true,
            project_max_bytes: 65_536,
            claude_md_excludes: vec!["ignored/**".to_string()],
        };

        let resolved = discover_and_resolve_instructions(&opts, Vec::new());
        assert!(resolved.combined_text().contains("ROOT_GUIDE"));
        assert!(!resolved.combined_text().contains("BACKEND_GUIDE"));

        let loader = SubdirClaudeLoader::new(&opts);
        let mut tracker = WindowVisibilityTracker::default();

        // Touch backend/src/main.rs -> lazily loads backend/CLAUDE.md once
        let d1 = loader.on_path_touched(&root.path().join("backend/src/main.rs"), &mut tracker);
        assert_eq!(d1.len(), 1);
        assert!(loader
            .on_path_touched(&root.path().join("backend/src/lib.rs"), &mut tracker)
            .is_empty());

        // Touch ignored/src/app.rs -> excluded by claudeMdExcludes
        assert!(loader
            .on_path_touched(&root.path().join("ignored/src/app.rs"), &mut tracker)
            .is_empty());

        // After compact eviction, touching backend again re-injects latest disk body
        tracker.mark_all_evicted_on_compact();
        let d2 = loader.on_path_touched(&root.path().join("backend/src/main.rs"), &mut tracker);
        assert_eq!(d2.len(), 1);
        Ok(())
    }
}
