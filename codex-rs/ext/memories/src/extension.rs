// Modified by Vellux (https://github.com/SomeoneKong/vellux)
use std::sync::Arc;

use codex_core::config::Config;
use codex_core::context::ContextualUserFragment;
use codex_core::context::MemoryContextFragment;
use codex_extension_api::ConfigContributor;
use codex_extension_api::ContentItemKind;
use codex_extension_api::ContextContributor;
use codex_extension_api::ExtensionData;
use codex_extension_api::ExtensionFuture;
use codex_extension_api::ExtensionRegistryBuilder;
use codex_extension_api::PromptFragment;
use codex_extension_api::ThreadLifecycleContributor;
use codex_extension_api::ThreadStartInput;
use codex_extension_api::ToolContributor;
use codex_extension_api::ToolExecutor;
use codex_features::Feature;
use codex_otel::MetricsClient;
use codex_protocol::MemoryVersion;
use codex_utils_absolute_path::AbsolutePathBuf;

use crate::local::LocalMemoriesBackend;
use crate::prompts::build_memory_tool_developer_instructions;
use crate::tools;

/// Contributes Codex memory read-path prompt context and memory read tools.
#[derive(Clone, Default)]
pub(crate) struct MemoriesExtension {
    metrics_client: Option<MetricsClient>,
}

impl MemoriesExtension {
    fn new(metrics_client: Option<MetricsClient>) -> Self {
        Self { metrics_client }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MemoriesExtensionConfig {
    pub(crate) enabled: bool,
    pub(crate) project_memory_enabled: bool,
    pub(crate) project_cwd: AbsolutePathBuf,
    pub(crate) max_index_lines: usize,
    pub(crate) max_index_bytes: usize,
    pub(crate) dedicated_tools: bool,
    pub(crate) codex_home: AbsolutePathBuf,
    pub(crate) version: MemoryVersion,
}

impl MemoriesExtensionConfig {
    fn from_config(config: &Config) -> Self {
        let project_memory_enabled = config.vellux.uses_project_memory();
        Self {
            enabled: !project_memory_enabled
                && config.features.enabled(Feature::MemoryTool)
                && config.memories.use_memories,
            project_memory_enabled,
            project_cwd: config.cwd.clone(),
            max_index_lines: config.vellux.memory.max_index_lines,
            max_index_bytes: config.vellux.memory.max_index_bytes,
            dedicated_tools: config.memories.dedicated_tools,
            codex_home: config.codex_home.clone(),
            version: config.memories.version,
        }
    }
}

impl ContextContributor for MemoriesExtension {
    fn contribute_thread_context<'a>(
        &'a self,
        _session_store: &'a ExtensionData,
        thread_store: &'a ExtensionData,
        _step_store: &'a ExtensionData,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<PromptFragment>> + Send + 'a>> {
        Box::pin(async move {
            let Some(config) = thread_store.get::<MemoriesExtensionConfig>() else {
                return Vec::new();
            };
            if config.project_memory_enabled {
                let mut text = String::from(
                    "## Project Memory (`.memory/`)\n\
Project-local `.memory/` mode is active (`memory_mode = \"cc_project\"`). Topic files in `<project_root>/.memory/` persist across sessions and can be committed to git, with `MEMORY.md` serving as the bounded index.\n\
Tools: `MemoryList`, `MemoryRead`, `MemoryWrite`, and `MemoryDelete`.\n\
\n\
### Topic Types\n\
- `user`: user role, expertise, preferences, and working style.\n\
- `feedback`: user corrections and confirmed approaches (including rationale and when they apply).\n\
- `project`: ongoing project decisions, constraints, deadlines, and non-obvious context not visible in code or git history.\n\
- `reference`: pointers to external systems, dashboards, issue trackers, or environments.\n\
\n\
### Characteristics\n\
- Memory is a point-in-time snapshot of cross-session knowledge; active-session task progress lives in `TaskCreate`/`TaskUpdate`, and `MemoryWrite` applies secret redaction.\n\
- `MEMORY.md` is truncated to the configured line/byte budget, while full notes live in per-topic Markdown files.\n",
                );
                let project_root =
                    vellux_memory::resolve_project_memory_root(config.project_cwd.as_path());
                if let Some(index) = vellux_memory::load_bounded_memory_index(
                    project_root.as_path(),
                    config.max_index_lines,
                    config.max_index_bytes,
                ) {
                    text.push_str("\n<project-memory-index>\n");
                    text.push_str(&index);
                    text.push_str("</project-memory-index>\n");
                }
                return vec![PromptFragment::developer_policy(
                    text,
                    ContentItemKind(MemoryContextFragment::READ_INSTRUCTIONS_KIND.to_string()),
                )];
            }
            if !config.enabled {
                return Vec::new();
            }

            let Some(instructions) =
                build_memory_tool_developer_instructions(&config.codex_home, config.version).await
            else {
                return Vec::new();
            };
            let instructions = match config.version {
                MemoryVersion::V1 => vec![instructions],
                MemoryVersion::V2 => {
                    // Keep the complete summary while respecting each fragment's byte cap.
                    let mut remaining = instructions.as_str();
                    let mut fragments = Vec::new();
                    while !remaining.is_empty() {
                        let end = remaining.floor_char_boundary(remaining.len().min(8_900));
                        fragments.push(
                            MemoryContextFragment::ReadInstructions(remaining[..end].to_string())
                                .render()
                                .into_text()
                                .unwrap_or_default(),
                        );
                        remaining = &remaining[end..];
                    }
                    fragments
                }
            };
            instructions
                .into_iter()
                .map(|instructions| {
                    PromptFragment::developer_policy(
                        instructions,
                        ContentItemKind(MemoryContextFragment::READ_INSTRUCTIONS_KIND.to_string()),
                    )
                })
                .collect()
        })
    }
}

impl ThreadLifecycleContributor<Config> for MemoriesExtension {
    fn on_thread_start<'a>(
        &'a self,
        input: ThreadStartInput<'a, Config>,
    ) -> ExtensionFuture<'a, ()> {
        Box::pin(async move {
            input
                .thread_store
                .insert(MemoriesExtensionConfig::from_config(input.config));
        })
    }
}

impl ConfigContributor<Config> for MemoriesExtension {
    fn on_config_changed(
        &self,
        _session_store: &ExtensionData,
        thread_store: &ExtensionData,
        _previous_config: &Config,
        new_config: &Config,
    ) {
        let mut config = MemoriesExtensionConfig::from_config(new_config);
        if let Some(previous) = thread_store.get::<MemoriesExtensionConfig>() {
            // The initial summary and retrieval tools must use the same namespace.
            config.version = previous.version;
        }
        thread_store.insert(config);
    }
}

impl ToolContributor for MemoriesExtension {
    fn tools(
        &self,
        _session_store: &ExtensionData,
        thread_store: &ExtensionData,
    ) -> Vec<Arc<dyn ToolExecutor>> {
        let Some(config) = thread_store.get::<MemoriesExtensionConfig>() else {
            return Vec::new();
        };
        if !config.enabled || !config.dedicated_tools {
            return Vec::new();
        }

        tools::memory_tools(
            LocalMemoriesBackend::from_memory_root(
                config
                    .codex_home
                    .join(config.version.directory_name())
                    .to_path_buf(),
            ),
            self.metrics_client.clone(),
        )
    }
}

/// Installs the memories extension contributors into the extension registry.
pub fn install(
    registry: &mut ExtensionRegistryBuilder<Config>,
    metrics_client: Option<MetricsClient>,
) {
    let extension = Arc::new(MemoriesExtension::new(metrics_client));
    registry.thread_lifecycle_contributor(extension.clone());
    registry.config_contributor(extension.clone());
    registry.prompt_contributor(extension.clone());
    registry.tool_contributor(extension);
}
