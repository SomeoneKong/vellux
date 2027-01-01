use std::collections::HashSet;
use std::path::PathBuf;

use vellux_core::InstructionFilesMode;
use vellux_core::normalize_path_for_hash;
use vellux_core::sha256_hex;

/// All six instruction tiers governed by the four-mode matrix (F1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum InstructionSourceKind {
    Managed,
    GlobalClaude,
    GlobalAgents,
    Thread,
    ProjectClaude,
    ProjectAgents,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstructionDocument {
    pub source: InstructionSourceKind,
    pub canonical_path: PathBuf,
    pub content: String,
    pub is_override: bool,
    /// `true` when loaded from `.claude/rules/*.md` with a `paths:` frontmatter guard.
    /// Conditional-only rules never suppress fallback to `AGENTS(.override).md`.
    pub is_conditional: bool,
}

impl InstructionDocument {
    #[must_use]
    pub fn content_hash(&self) -> String {
        sha256_hex(self.content.as_bytes())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedInstructions {
    pub documents: Vec<InstructionDocument>,
    pub warnings: Vec<String>,
}

impl ResolvedInstructions {
    #[must_use]
    pub fn combined_text(&self) -> String {
        self.documents
            .iter()
            .map(|d| d.content.as_str())
            .collect::<Vec<_>>()
            .join("\n\n---\n\n")
    }
}

/// Resolves all six instruction tiers under `mode` with canonical-path + content deduplication
/// and `AGENTS.override.md` precedence.
#[must_use]
pub fn resolve_four_modes(
    mode: InstructionFilesMode,
    mut docs: Vec<InstructionDocument>,
    project_max_bytes: usize,
) -> ResolvedInstructions {
    let has_unconditional_global_claude = docs
        .iter()
        .any(|d| d.source == InstructionSourceKind::GlobalClaude && !d.is_conditional);
    let has_unconditional_project_claude = docs
        .iter()
        .any(|d| d.source == InstructionSourceKind::ProjectClaude && !d.is_conditional);

    // Filter by mode
    docs.retain(|doc| match mode {
        InstructionFilesMode::ManagedOnly => doc.source == InstructionSourceKind::Managed,
        InstructionFilesMode::ClaudeMd => !matches!(
            doc.source,
            InstructionSourceKind::GlobalAgents | InstructionSourceKind::ProjectAgents
        ),
        InstructionFilesMode::AgentsMd => matches!(
            doc.source,
            InstructionSourceKind::Managed
                | InstructionSourceKind::GlobalAgents
                | InstructionSourceKind::ProjectAgents
        ),
        InstructionFilesMode::ClaudeMdAndAgentsMd => true,
        InstructionFilesMode::ClaudeMdOrAgentsMd => match doc.source {
            InstructionSourceKind::GlobalAgents => !has_unconditional_global_claude,
            InstructionSourceKind::ProjectAgents => !has_unconditional_project_claude,
            _ => true,
        },
    });

    // Order by source tier; within same tier put `override` first so override wins deduplication.
    docs.sort_by(|a, b| a.source.cmp(&b.source).then(b.is_override.cmp(&a.is_override)));

    let mut seen_paths = HashSet::new();
    let mut seen_hashes = HashSet::new();
    let mut selected = Vec::new();
    let mut warnings = Vec::new();
    let mut project_bytes = 0usize;

    for doc in docs {
        let norm_path = normalize_path_for_hash(&doc.canonical_path);
        let hash = doc.content_hash();
        if !seen_paths.insert(norm_path) || !seen_hashes.insert(hash) {
            continue;
        }
        let is_project = matches!(
            doc.source,
            InstructionSourceKind::ProjectClaude | InstructionSourceKind::ProjectAgents
        );
        if is_project {
            if project_max_bytes == 0 {
                continue;
            }
            if project_bytes.saturating_add(doc.content.len()) > project_max_bytes {
                warnings.push(format!(
                    "Skipped project instruction `{}` because project_doc_max_bytes ({project_max_bytes}) would be exceeded.",
                    doc.canonical_path.display()
                ));
                continue;
            }
            project_bytes += doc.content.len();
        }
        selected.push(doc);
    }

    ResolvedInstructions {
        documents: selected,
        warnings,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(
        source: InstructionSourceKind,
        path: &str,
        content: &str,
        is_override: bool,
        is_conditional: bool,
    ) -> InstructionDocument {
        InstructionDocument {
            source,
            canonical_path: PathBuf::from(path),
            content: content.to_string(),
            is_override,
            is_conditional,
        }
    }

    #[test]
    fn conditional_only_claude_rules_do_not_suppress_agents_md_fallback() {
        let docs = vec![
            doc(
                InstructionSourceKind::ProjectClaude,
                "/repo/.claude/rules/rust.md",
                "rust rule",
                false,
                true,
            ),
            doc(
                InstructionSourceKind::ProjectAgents,
                "/repo/AGENTS.md",
                "agents guide",
                false,
                false,
            ),
        ];
        let resolved = resolve_four_modes(InstructionFilesMode::ClaudeMdOrAgentsMd, docs, 32_768);
        assert_eq!(resolved.documents.len(), 2);
    }

    #[test]
    fn unconditional_claude_md_suppresses_agents_md_in_or_mode_but_not_and_mode() {
        let docs = vec![
            doc(
                InstructionSourceKind::ProjectClaude,
                "/repo/CLAUDE.md",
                "claude guide",
                false,
                false,
            ),
            doc(
                InstructionSourceKind::ProjectAgents,
                "/repo/AGENTS.md",
                "agents guide",
                false,
                false,
            ),
        ];
        let or_res =
            resolve_four_modes(InstructionFilesMode::ClaudeMdOrAgentsMd, docs.clone(), 32_768);
        assert_eq!(or_res.documents.len(), 1);
        assert_eq!(
            or_res.documents[0].source,
            InstructionSourceKind::ProjectClaude
        );

        let and_res = resolve_four_modes(InstructionFilesMode::ClaudeMdAndAgentsMd, docs, 32_768);
        assert_eq!(and_res.documents.len(), 2);
    }

    #[test]
    fn managed_only_blocks_all_non_managed_sources() {
        let docs = vec![
            doc(
                InstructionSourceKind::Managed,
                "/etc/codex/managed.md",
                "org policy",
                false,
                false,
            ),
            doc(
                InstructionSourceKind::GlobalClaude,
                "/home/u/.codex/CLAUDE.md",
                "global",
                false,
                false,
            ),
            doc(
                InstructionSourceKind::Thread,
                "/thread",
                "thread",
                false,
                false,
            ),
            doc(
                InstructionSourceKind::ProjectClaude,
                "/repo/CLAUDE.md",
                "project",
                false,
                false,
            ),
        ];
        let resolved = resolve_four_modes(InstructionFilesMode::ManagedOnly, docs, 32_768);
        assert_eq!(resolved.documents.len(), 1);
        assert_eq!(resolved.documents[0].source, InstructionSourceKind::Managed);
    }
}
