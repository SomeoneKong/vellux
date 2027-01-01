use std::collections::BTreeMap;
use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use vellux_core::InputProvenance;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum McpExtError {
    #[error("MCP prompt command `{0}` not found")]
    PromptNotFound(String),
    #[error("missing required argument `{arg}` for MCP prompt `{command}`")]
    MissingRequiredArgument { command: String, arg: String },
    #[error("invalid --mcp-config JSON: {0}")]
    InvalidConfigJson(String),
}

fn default_version_tag() -> String {
    "manual".to_string()
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct McpPromptArgSpec {
    pub name: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct McpPromptDescriptor {
    pub server_name: String,
    pub prompt_name: String,
    #[serde(default = "default_version_tag")]
    pub version_tag: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub arguments: Vec<McpPromptArgSpec>,
}

impl McpPromptDescriptor {
    /// Canonical slash command name: `/mcp__<server>__<prompt>`.
    #[must_use]
    pub fn slash_command_name(&self) -> String {
        format!("/mcp__{}__{}", self.server_name, self.prompt_name)
    }
}

/// Expanded MCP Prompt payload strictly preserving non-user remote provenance and NEVER
/// interpreting local `!inline` shell commands or local template execution syntax.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandedMcpPrompt {
    pub command_name: String,
    pub server_name: String,
    pub version_tag: String,
    pub provenance: InputProvenance,
    pub rendered_text: String,
    pub allow_local_inline_shell: bool,
}

#[derive(Debug, Default, Clone)]
pub struct McpPromptRegistry {
    prompts: BTreeMap<String, McpPromptDescriptor>,
}

impl McpPromptRegistry {
    pub fn replace_server_prompts(
        &mut self,
        server_name: &str,
        descriptors: Vec<McpPromptDescriptor>,
    ) {
        self.prompts
            .retain(|_, d| d.server_name != server_name);
        for d in descriptors {
            self.prompts.insert(d.slash_command_name(), d);
        }
    }

    #[must_use]
    pub fn list_commands(&self) -> Vec<String> {
        self.prompts.keys().cloned().collect()
    }

    #[must_use]
    pub fn get(&self, command_name: &str) -> Option<&McpPromptDescriptor> {
        self.prompts.get(command_name)
    }

    pub fn validate_and_wrap_response(
        &self,
        command_name: &str,
        provided_args: &BTreeMap<String, String>,
        remote_body: String,
    ) -> Result<ExpandedMcpPrompt, McpExtError> {
        let desc = self
            .prompts
            .get(command_name)
            .ok_or_else(|| McpExtError::PromptNotFound(command_name.to_string()))?;

        for arg in &desc.arguments {
            if arg.required && !provided_args.contains_key(&arg.name) {
                return Err(McpExtError::MissingRequiredArgument {
                    command: command_name.to_string(),
                    arg: arg.name.clone(),
                });
            }
        }

        Ok(ExpandedMcpPrompt {
            command_name: command_name.to_string(),
            server_name: desc.server_name.clone(),
            version_tag: desc.version_tag.clone(),
            provenance: InputProvenance::ExternalChannel {
                server_name: desc.server_name.clone(),
                raw_message_id: None,
            },
            rendered_text: remote_body,
            // Remote MCP Prompt content MUST NEVER gain local inline shell execution privileges
            allow_local_inline_shell: false,
        })
    }
}

/// Resolves effective MCP server names under `--mcp-config` and `--strict-mcp-config`,
/// preserving organization-managed policy servers even in strict mode.
#[must_use]
pub fn resolve_effective_mcp_servers(
    managed_servers: &[String],
    default_user_and_project_servers: &[String],
    cli_mcp_config_servers: &[String],
    strict_mcp_config: bool,
) -> Vec<String> {
    let mut active = BTreeSet::new();
    for s in managed_servers {
        active.insert(s.clone());
    }
    if !strict_mcp_config {
        for s in default_user_and_project_servers {
            active.insert(s.clone());
        }
    }
    for s in cli_mcp_config_servers {
        active.insert(s.clone());
    }
    active.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_prompt_enforces_required_args_non_user_provenance_and_strict_config()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut reg = McpPromptRegistry::default();
        reg.replace_server_prompts(
            "docs",
            vec![McpPromptDescriptor {
                server_name: "docs".to_string(),
                prompt_name: "summarize".to_string(),
                version_tag: "v1".to_string(),
                description: Some("Summarize doc".to_string()),
                arguments: vec![McpPromptArgSpec {
                    name: "topic".to_string(),
                    required: true,
                    description: None,
                }],
            }],
        );

        let empty = BTreeMap::new();
        assert!(matches!(
            reg.validate_and_wrap_response("/mcp__docs__summarize", &empty, "body".to_string()),
            Err(McpExtError::MissingRequiredArgument { .. })
        ));

        let mut args = BTreeMap::new();
        args.insert("topic".to_string(), "auth".to_string());
        let expanded = reg.validate_and_wrap_response(
            "/mcp__docs__summarize",
            &args,
            "Summarize !`rm -rf /`".to_string(),
        )?;
        assert!(!expanded.allow_local_inline_shell);
        assert!(!expanded.provenance.can_grant_user_authorization());

        let strict = resolve_effective_mcp_servers(
            &["org-audit".to_string()],
            &["user-default".to_string()],
            &["demo-channel-test".to_string()],
            true,
        );
        assert_eq!(strict, vec!["demo-channel-test".to_string(), "org-audit".to_string()]);
        Ok(())
    }
}
