use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use vellux_core::InstructionFilesMode;

#[derive(Debug, Error)]
pub enum SkillRuntimeError {
    #[error("I/O error reading skill `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid skill frontmatter in `{path}`: {source}")]
    Frontmatter {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("skill `{0}` cannot be loaded in managed-only mode or untrusted repository")]
    BlockedByTrustOrMode(String),
    #[error("skill `{0}` disables model invocation")]
    ModelInvocationDisabled(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkillContextMode {
    Inline,
    Fork,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
struct SkillFrontmatter {
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    argument_hint: Option<String>,
    #[serde(default)]
    allowed_tools: Vec<String>,
    #[serde(default)]
    disallowed_tools: Vec<String>,
    #[serde(default)]
    disable_model_invocation: bool,
    #[serde(default = "default_true")]
    user_invocable: bool,
    #[serde(default)]
    context: Option<String>,
    #[serde(default)]
    protective_hooks: Vec<String>,
}

const fn default_true() -> bool {
    true
}

/// Parsed Skill or `.claude/commands/*.md` definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillDefinition {
    pub name: String,
    pub source_path: PathBuf,
    pub skill_dir: PathBuf,
    pub is_project_scoped: bool,
    pub description: Option<String>,
    pub argument_hint: Option<String>,
    pub allowed_tools: Vec<String>,
    pub disallowed_tools: Vec<String>,
    pub disable_model_invocation: bool,
    pub user_invocable: bool,
    pub context_mode: SkillContextMode,
    pub protective_hooks: Vec<String>,
    pub body_template: String,
}

/// One inline `!command` extracted AFTER argument substitution, ready for `PreSkillShellCommand`
/// and explicit approval gating.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct InlineShellDirective {
    pub raw_placeholder: String,
    pub expanded_command: String,
    pub requires_explicit_approval: bool,
}

/// Expanded Skill invocation with scoped temporary permissions and protective Hook binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandedSkillInvocation {
    pub skill_name: String,
    pub context_mode: SkillContextMode,
    pub expanded_prompt: String,
    pub inline_commands: Vec<InlineShellDirective>,
    pub execution_scope: SkillExecutionScope,
}

/// Binds temporary Skill permissions and protective lifecycle Hooks to the active invocation
/// (including `context: fork` descendants). Any protective Hook load failure or runtime drop
/// immediately revokes temporary pre-authorization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillExecutionScope {
    pub skill_name: String,
    pub allowed_tools_intersection: Vec<String>,
    pub disallowed_tools: Vec<String>,
    pub required_protective_hooks: BTreeSet<String>,
    pub preauthorization_active: bool,
    pub active: bool,
}

impl SkillExecutionScope {
    /// Intersects Skill `allowed-tools` with parent/org allowed tools (never escalates parent permissions).
    #[must_use]
    pub fn establish(
        def: &SkillDefinition,
        parent_allowed_tools: &[String],
        loaded_protective_hooks: &BTreeSet<String>,
    ) -> Self {
        let required: BTreeSet<String> = def.protective_hooks.iter().cloned().collect();
        let all_protective_loaded = required.iter().all(|h| loaded_protective_hooks.contains(h));

        let intersection = if !all_protective_loaded {
            Vec::new()
        } else if parent_allowed_tools.is_empty() {
            def.allowed_tools.clone()
        } else if def.allowed_tools.is_empty() {
            parent_allowed_tools.to_vec()
        } else {
            def.allowed_tools
                .iter()
                .filter(|t| {
                    parent_allowed_tools
                        .iter()
                        .any(|p| p.eq_ignore_ascii_case(t))
                })
                .cloned()
                .collect()
        };

        Self {
            skill_name: def.name.clone(),
            allowed_tools_intersection: intersection,
            disallowed_tools: def.disallowed_tools.clone(),
            required_protective_hooks: required,
            preauthorization_active: all_protective_loaded,
            active: true,
        }
    }

    /// Revokes temporary pre-authorization immediately if any protective Hook fails or drops mid-run.
    pub fn on_protective_hook_lost(&mut self, hook_name: &str) {
        if self.required_protective_hooks.contains(hook_name) {
            self.preauthorization_active = false;
            self.allowed_tools_intersection.clear();
        }
    }

    /// Closes the Skill scope on return/cancel so detached tasks cannot retain temporary pre-authorization.
    pub fn close(&mut self) {
        self.active = false;
        self.preauthorization_active = false;
        self.allowed_tools_intersection.clear();
    }

    #[must_use]
    pub fn is_tool_permitted(&self, tool_name: &str) -> bool {
        if !self.active {
            return false;
        }
        if self
            .disallowed_tools
            .iter()
            .any(|t| t.eq_ignore_ascii_case(tool_name))
        {
            return false;
        }
        if !self.allowed_tools_intersection.is_empty() {
            return self
                .allowed_tools_intersection
                .iter()
                .any(|t| t.eq_ignore_ascii_case(tool_name));
        }
        self.preauthorization_active
    }
}

pub fn load_skill_file(
    path: &Path,
    is_project_scoped: bool,
) -> Result<SkillDefinition, SkillRuntimeError> {
    let raw = fs::read_to_string(path).map_err(|source| SkillRuntimeError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let (fm_text, body) = split_frontmatter(&raw);
    let fm: SkillFrontmatter = if let Some(yaml) = fm_text {
        serde_yaml::from_str(yaml).map_err(|source| SkillRuntimeError::Frontmatter {
            path: path.to_path_buf(),
            source,
        })?
    } else {
        SkillFrontmatter::default()
    };

    let name = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("unnamed")
        .to_string();
    let skill_dir = path.parent().unwrap_or_else(|| Path::new(".")).to_path_buf();
    let context_mode = if fm
        .context
        .as_deref()
        .is_some_and(|c| c.eq_ignore_ascii_case("fork"))
    {
        SkillContextMode::Fork
    } else {
        SkillContextMode::Inline
    };

    Ok(SkillDefinition {
        name,
        source_path: path.to_path_buf(),
        skill_dir,
        is_project_scoped,
        description: fm.description,
        argument_hint: fm.argument_hint,
        allowed_tools: fm.allowed_tools,
        disallowed_tools: fm.disallowed_tools,
        disable_model_invocation: fm.disable_model_invocation,
        user_invocable: fm.user_invocable,
        context_mode,
        protective_hooks: fm.protective_hooks,
        body_template: body.to_string(),
    })
}

/// Expands a Skill or custom command with `$ARGUMENTS`, `$ARGUMENTS[n]`, `$0`/`$1`,
/// `${CLAUDE_SKILL_DIR}`, unused-args append, and post-substitution `!` inline shell extraction.
#[allow(clippy::too_many_arguments)]
pub fn expand_skill_invocation(
    def: &SkillDefinition,
    raw_arguments: &str,
    invoked_by_model: bool,
    mode: InstructionFilesMode,
    repo_trusted: bool,
    parent_allowed_tools: &[String],
    loaded_protective_hooks: &BTreeSet<String>,
) -> Result<ExpandedSkillInvocation, SkillRuntimeError> {
    if def.is_project_scoped && (mode == InstructionFilesMode::ManagedOnly || !repo_trusted) {
        return Err(SkillRuntimeError::BlockedByTrustOrMode(def.name.clone()));
    }
    if invoked_by_model && def.disable_model_invocation {
        return Err(SkillRuntimeError::ModelInvocationDisabled(def.name.clone()));
    }

    let positional: Vec<&str> = raw_arguments.split_whitespace().collect();
    let mut text = def.body_template.clone();
    let mut referenced_args = false;

    if text.contains("$ARGUMENTS") {
        referenced_args = true;
    }
    for (idx, arg) in positional.iter().enumerate() {
        let indexed_long = format!("$ARGUMENTS[{idx}]");
        if text.contains(&indexed_long) {
            text = text.replace(&indexed_long, arg);
            referenced_args = true;
        }
        let indexed_short = format!("${idx}");
        if text.contains(&indexed_short) {
            text = text.replace(&indexed_short, arg);
            referenced_args = true;
        }
    }
    text = text.replace("$ARGUMENTS", raw_arguments);
    text = text.replace(
        "${CLAUDE_SKILL_DIR}",
        &def.skill_dir.to_string_lossy().replace('\\', "/"),
    );

    if !referenced_args && !raw_arguments.trim().is_empty() {
        text.push_str("\n\nARGUMENTS: ");
        text.push_str(raw_arguments.trim());
    }

    // Extract `!` inline shell directives AFTER argument substitution so approval sees final command
    let inline_commands = extract_inline_shell_directives(&text, repo_trusted);
    let execution_scope =
        SkillExecutionScope::establish(def, parent_allowed_tools, loaded_protective_hooks);

    Ok(ExpandedSkillInvocation {
        skill_name: def.name.clone(),
        context_mode: def.context_mode,
        expanded_prompt: text,
        inline_commands,
        execution_scope,
    })
}

fn extract_inline_shell_directives(text: &str, repo_trusted: bool) -> Vec<InlineShellDirective> {
    let mut directives = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i + 1 < bytes.len() {
        if bytes[i] == b'!'
            && bytes[i + 1] == b'`'
            && let Some(end_rel) = text[i + 2..].find('`')
        {
            let cmd = text[i + 2..i + 2 + end_rel].trim().to_string();
            let raw = text[i..=i + 2 + end_rel].to_string();
            if !cmd.is_empty() {
                directives.push(InlineShellDirective {
                    raw_placeholder: raw,
                    expanded_command: cmd,
                    requires_explicit_approval: !repo_trusted || true,
                });
            }
            i = i + 2 + end_rel + 1;
            continue;
        }
        i += 1;
    }
    directives
}

fn split_frontmatter(raw: &str) -> (Option<&str>, &str) {
    let trimmed = raw.strip_prefix('\u{feff}').unwrap_or(raw);
    let Some(rest) = trimmed
        .strip_prefix("---\r\n")
        .or_else(|| trimmed.strip_prefix("---\n"))
    else {
        return (None, raw);
    };
    for delim in ["\r\n---\r\n", "\n---\n", "\r\n---", "\n---"] {
        if let Some(pos) = rest.find(delim) {
            return (Some(&rest[..pos]), &rest[pos + delim.len()..]);
        }
    }
    (None, raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skill_expands_args_extracts_final_inline_shell_and_revokes_on_hook_loss()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let skill_path = dir.path().join("deploy.md");
        fs::write(
            &skill_path,
            "---\ncontext: fork\nallowed-tools:\n  - Read\n  - Bash\nprotective-hooks:\n  - guard-prod\n---\nDeploy $0 from ${CLAUDE_SKILL_DIR}: !`git status $0`\n",
        )?;

        let def = load_skill_file(&skill_path, true)?;
        let mut hooks = BTreeSet::new();
        hooks.insert("guard-prod".to_string());

        let mut inv = expand_skill_invocation(
            &def,
            "staging",
            false,
            InstructionFilesMode::ClaudeMdOrAgentsMd,
            true,
            &["Read".to_string()],
            &hooks,
        )?;
        assert_eq!(inv.context_mode, SkillContextMode::Fork);
        assert_eq!(inv.inline_commands.len(), 1);
        assert_eq!(inv.inline_commands[0].expanded_command, "git status staging");
        // Intersection with parent ("Read") prevents escalating to "Bash"
        assert!(inv.execution_scope.is_tool_permitted("Read"));
        assert!(!inv.execution_scope.is_tool_permitted("Bash"));

        // Dropping protective hook mid-run immediately revokes preauthorization
        inv.execution_scope.on_protective_hook_lost("guard-prod");
        assert!(!inv.execution_scope.is_tool_permitted("Read"));

        // Untrusted project blocks project-scoped skill
        assert!(matches!(
            expand_skill_invocation(
                &def,
                "staging",
                false,
                InstructionFilesMode::ClaudeMdOrAgentsMd,
                false,
                &[],
                &hooks,
            ),
            Err(SkillRuntimeError::BlockedByTrustOrMode(_))
        ));
        Ok(())
    }
}
