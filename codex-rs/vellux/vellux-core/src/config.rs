use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

const fn default_true() -> bool {
    true
}

const fn default_max_index_lines() -> usize {
    200
}

const fn default_max_index_bytes() -> usize {
    25_600
}

const fn default_prefetch_timeout_ms() -> u64 {
    3_000
}

const fn default_max_prefetch_topics() -> usize {
    5
}

const fn default_max_prefetch_topic_bytes() -> usize {
    4_096
}

const fn default_max_session_memory_bytes() -> usize {
    61_440
}

const fn default_consolidation_min_hours() -> u64 {
    24
}

const fn default_consolidation_min_sessions() -> usize {
    5
}

/// Top-level `[vellux]` configuration mounted inside `~/.codex/config.toml`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct VelluxConfig {
    /// Global switch for `[vellux]` runtime extensions (disables CC harness, local peer
    /// messaging, headless controls, extra MCP overrides, and config-level upstream version
    /// override). Provider-level network options (`enable_request_compression`, ETag caching),
    /// `VELLUX_CLIENT_VERSION`, CLI arg preprocessing, and disabled self-update operate independently.
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Master switch for the Claude Code-compatible harness layer (aligned with Claude Code
    /// `v2.1.353`). Setting `false` disables all CC harness subsystems (workspace tools,
    /// automation/worktree tools, `.memory/`, CC task graph, CC subagent protocol, CC rules,
    /// Vellux hooks, workflows, and MCP channel tools) while keeping local cross-session peer
    /// messaging (`[vellux.channels].peer_inbox_scope`) and gateway/network enhancements active.
    #[serde(default = "default_true")]
    pub cc_harness: bool,

    /// Enables CC-style workspace and context tools (`Read`, `Edit`, `Write`, `Grep`, `Glob`,
    /// `WebFetch`, `SkillRun`, `RewindPreview`, `RewindApply`, `ContextStatus`,
    /// `ReadPersistedOutput`) and automatic large tool-output disk spilling.
    #[serde(default = "default_true")]
    pub workspace_tools: bool,

    /// Enables background automation and worktree tools (`Monitor`, `TaskOutput`, `TaskStop`,
    /// `CronCreate`, `CronList`, `CronDelete`, `EnterWorktree`, `ExitWorktree`).
    #[serde(default = "default_true")]
    pub automation_tools: bool,

    /// Enables Vellux lifecycle hook dispatch (`hooks.json` and `.claude/settings.json`).
    #[serde(default = "default_true")]
    pub hooks: bool,

    /// Memory subsystem mode: local git-committable `.memory/` vs upstream `~/.codex/memories/`.
    #[serde(default)]
    pub memory_mode: MemoryMode,

    /// Subagent orchestration mode: CC-style interaction & notification protocol vs upstream default.
    #[serde(default)]
    pub agents_mode: AgentsMode,

    /// Task tracking mode: CC shared dependency task graph vs upstream single-turn `update_plan`.
    #[serde(default)]
    pub tasks_mode: TasksMode,

    /// Unified instruction discovery mode across global, thread, and repository sources.
    #[serde(default)]
    pub instruction_files: InstructionFilesMode,

    /// Enables the Vellux multi-stage `Workflow` orchestration tool.
    #[serde(default = "default_true")]
    pub enable_code_mode: bool,

    /// Reserved configuration field for future local-model provider integration (not yet wired
    /// in v1.0.0; upstream local OSS model providers remain controlled by Codex native config).
    #[serde(default = "default_true")]
    pub enable_local_models: bool,

    /// Optional process-wide override for the Codex-compatible client version reported to upstream
    /// OpenAI and OpenAI-compatible gateways (`/v1/models?client_version=...`, `User-Agent`).
    /// Defaults to the built-in Codex baseline version (`vellux_core::CODEX_COMPAT_VERSION`).
    #[serde(default)]
    pub upstream_client_version: Option<String>,

    /// Suppresses upstream rate-limit and spend-limit warning notices and model-switch nudges in
    /// the TUI (useful when routing through custom OpenAI-compatible gateways). Defaults to `false`.
    #[serde(default)]
    pub suppress_usage_limit_warnings: bool,

    /// Real-time channel and queue wakeup settings.
    #[serde(default)]
    pub channels: VelluxChannelsConfig,

    /// Project `.memory/` limits and consolidation thresholds.
    #[serde(default)]
    pub memory: VelluxMemoryConfig,

    /// Headless (`vellux -p`) budget, fallback model, and tool filter settings.
    #[serde(default)]
    pub headless: VelluxHeadlessConfig,

    /// MCP extensions (`--mcp-config`, `--strict-mcp-config`) settings.
    #[serde(default)]
    pub mcp: VelluxMcpConfig,
}

impl Default for VelluxConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            cc_harness: true,
            workspace_tools: true,
            automation_tools: true,
            hooks: true,
            memory_mode: MemoryMode::default(),
            agents_mode: AgentsMode::default(),
            tasks_mode: TasksMode::default(),
            instruction_files: InstructionFilesMode::default(),
            enable_code_mode: true,
            enable_local_models: true,
            upstream_client_version: None,
            suppress_usage_limit_warnings: false,
            channels: VelluxChannelsConfig::default(),
            memory: VelluxMemoryConfig::default(),
            headless: VelluxHeadlessConfig::default(),
            mcp: VelluxMcpConfig::default(),
        }
    }
}

impl VelluxConfig {
    /// Returns `true` when the Claude Code-compatible harness layer is enabled.
    #[must_use]
    pub fn uses_cc_harness(&self) -> bool {
        self.enabled && self.cc_harness
    }

    /// Returns `true` when project-local `.memory/` mode is actively governing memory operations.
    #[must_use]
    pub fn uses_project_memory(&self) -> bool {
        self.uses_cc_harness() && self.memory_mode == MemoryMode::CcProject
    }

    /// Returns `true` when CC-style parent/subagent interaction and notification protocol is active.
    #[must_use]
    pub fn uses_cc_agent_protocol(&self) -> bool {
        self.uses_cc_harness() && self.agents_mode == AgentsMode::CcProtocol
    }

    /// Returns `true` when the shared dependency task graph (`TaskCreate`/`TaskList`) is active
    /// instead of upstream single-turn `update_plan`.
    #[must_use]
    pub fn uses_cc_task_graph(&self) -> bool {
        self.uses_cc_harness() && self.tasks_mode == TasksMode::CcTaskGraph
    }

    /// Returns `true` when CC workspace/context tools and large-output spilling are active.
    #[must_use]
    pub fn uses_workspace_tools(&self) -> bool {
        self.uses_cc_harness() && self.workspace_tools
    }

    /// Returns `true` when background automation and worktree tools are active.
    #[must_use]
    pub fn uses_automation_tools(&self) -> bool {
        self.uses_cc_harness() && self.automation_tools
    }

    /// Returns `true` when Vellux lifecycle hook dispatch is active.
    #[must_use]
    pub fn uses_hooks(&self) -> bool {
        self.uses_cc_harness() && self.hooks
    }

    /// Returns `true` when the Vellux `Workflow` tool is active.
    #[must_use]
    pub fn uses_workflows(&self) -> bool {
        self.uses_cc_harness() && self.enable_code_mode
    }

    /// Returns `true` when Vellux multi-source instruction discovery (`CLAUDE.md` / `.claude/rules/`)
    /// should run instead of pure upstream `AGENTS.md` loading.
    #[must_use]
    pub fn uses_cc_instructions(&self) -> bool {
        self.uses_cc_harness() && self.instruction_files != InstructionFilesMode::AgentsMd
    }

    /// Returns `true` when MCP channel notifications, `ChannelBridge`, and `McpPrompt` are active.
    #[must_use]
    pub fn uses_mcp_channels(&self) -> bool {
        self.uses_cc_harness() && self.channels.enable_mcp_channels
    }

    /// Returns `true` when the local cross-session UDS inbox and peer discovery are active.
    /// Controlled independently of `cc_harness`.
    #[must_use]
    pub fn uses_peer_inbox(&self) -> bool {
        self.enabled && self.channels.peer_inbox_scope != PeerInboxScope::Off
    }

    /// Returns `true` when upstream rate-limit / spend-limit TUI notices should be suppressed.
    /// Controlled independently of `cc_harness`.
    #[must_use]
    pub fn suppresses_usage_limit_warnings(&self) -> bool {
        self.enabled && self.suppress_usage_limit_warnings
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MemoryMode {
    /// Project-local `<project_root>/.memory/` Markdown memory (git-committable).
    #[default]
    CcProject,
    /// Upstream global `~/.codex/memories/` pipeline.
    CodexNative,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentsMode {
    /// Upstream `agent-roles` with CC-style parent/subagent interaction and `<task-notification>` protocol.
    #[default]
    CcProtocol,
    /// Upstream native multi-agent behavior.
    CodexNative,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TasksMode {
    /// Shared cross-turn dependency task graph (`TaskCreate`/`TaskUpdate`/`TaskList`/`TaskGet`).
    #[default]
    CcTaskGraph,
    /// Upstream single-turn `update_plan` progress list.
    CodexPlan,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum InstructionFilesMode {
    /// Prefer Claude instructions when unconditional ones exist; otherwise fall back to AGENTS.md.
    #[default]
    ClaudeMdOrAgentsMd,
    /// Load both Claude instructions and AGENTS.md with canonical path and content deduplication.
    ClaudeMdAndAgentsMd,
    /// Load only Claude instructions; suppress AGENTS.md.
    ClaudeMd,
    /// Use upstream AGENTS.md discovery only; skip CLAUDE.md and `.claude/rules/`.
    AgentsMd,
    /// Load only managed/organization instructions; suppress user and project overrides.
    ManagedOnly,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PeerInboxScope {
    /// Interoperate with local Claude Code and Vellux sessions via `~/.claude/sessions/`
    /// (overridable via `CLAUDE_CONFIG_DIR`) and `/tmp/cc-socks/<pid>.sock`.
    #[default]
    ClaudeCompatible,
    /// Isolate peer discovery and socket registration under `<codex_home>/vellux-sessions/`.
    VelluxOnly,
    /// Disable local cross-session UDS inbox listener and peer discovery.
    Off,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CrossSessionInboundPolicy {
    /// Auto-deliver verified same-user messages when sender and receiver permission modes match;
    /// refuse mismatched or unknown modes with a `refused` receipt and local TUI notice.
    #[default]
    Auto,
    /// Accept all verified same-user local peer messages regardless of permission mode.
    Accept,
    /// Decline automatic delivery of inbound cross-session messages, notify the local TUI,
    /// and return a `refused` receipt (`reason = "policy_hold"`) so the sender knows delivery
    /// did not occur.
    Hold,
    /// Refuse inbound cross-session messages and return a `refused` receipt.
    Refuse,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct VelluxChannelsConfig {
    /// Enables MCP channel notification listening, `ChannelBridge`, and `McpPrompt` tools
    /// (part of the CC harness layer; controlled separately from local peer inbox).
    #[serde(default = "default_true")]
    pub enable_mcp_channels: bool,

    /// Allows unattributed upstream `codex queue` items to auto-wake an idle session.
    /// Defaults to `true` for seamless compatibility with upstream queue consumers.
    /// Even when `true`, unattributed queue items never gain user-authorization provenance.
    #[serde(default = "default_true")]
    pub allow_unattributed_queue_wakeup: bool,

    /// Reserved opt-in flag for remote permission forwarding over MCP Channels (default `false`;
    /// full interactive permission request forwarding is not enabled in v1.0.0).
    #[serde(default)]
    pub allow_permission_requests: bool,

    /// Explicit allowlist of MCP server names permitted to receive/reply to permission requests.
    #[serde(default)]
    pub allowed_permission_servers: Vec<String>,

    /// Local UDS peer inbox interoperability scope (`claude_compatible` | `vellux_only` | `off`).
    #[serde(default)]
    pub peer_inbox_scope: PeerInboxScope,

    /// Inbound policy for cross-session peer messages (`auto` | `accept` | `hold` | `refuse`).
    #[serde(default)]
    pub cross_session_inbound: CrossSessionInboundPolicy,

    /// Optional explicit Unix socket / named pipe path override (`--messaging-socket-path`).
    #[serde(default)]
    pub messaging_socket_path: Option<String>,

    /// Optional initial session display name for cross-session discovery (`--name`).
    #[serde(default)]
    pub session_name: Option<String>,
}

impl Default for VelluxChannelsConfig {
    fn default() -> Self {
        Self {
            enable_mcp_channels: true,
            allow_unattributed_queue_wakeup: true,
            allow_permission_requests: false,
            allowed_permission_servers: Vec::new(),
            peer_inbox_scope: PeerInboxScope::default(),
            cross_session_inbound: CrossSessionInboundPolicy::default(),
            messaging_socket_path: None,
            session_name: None,
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct VelluxMemoryConfig {
    #[serde(default = "default_max_index_lines")]
    pub max_index_lines: usize,
    #[serde(default = "default_max_index_bytes")]
    pub max_index_bytes: usize,
    /// Reserved for future topic prefetch timeout control (not yet wired in v1.0.0).
    #[serde(default = "default_prefetch_timeout_ms")]
    pub prefetch_timeout_ms: u64,
    /// Reserved for future topic prefetch cap (not yet wired in v1.0.0).
    #[serde(default = "default_max_prefetch_topics")]
    pub max_prefetch_topics: usize,
    /// Reserved for future per-topic prefetch byte cap (not yet wired in v1.0.0).
    #[serde(default = "default_max_prefetch_topic_bytes")]
    pub max_prefetch_topic_bytes: usize,
    /// Reserved for future session working-memory byte cap (not yet wired in v1.0.0).
    #[serde(default = "default_max_session_memory_bytes")]
    pub max_session_memory_bytes: usize,
    /// Reserved for future automatic consolidation hour threshold (not yet wired in v1.0.0).
    #[serde(default = "default_consolidation_min_hours")]
    pub consolidation_min_hours: u64,
    /// Reserved for future automatic consolidation session threshold (not yet wired in v1.0.0).
    #[serde(default = "default_consolidation_min_sessions")]
    pub consolidation_min_sessions: usize,
}

impl Default for VelluxMemoryConfig {
    fn default() -> Self {
        Self {
            max_index_lines: default_max_index_lines(),
            max_index_bytes: default_max_index_bytes(),
            prefetch_timeout_ms: default_prefetch_timeout_ms(),
            max_prefetch_topics: default_max_prefetch_topics(),
            max_prefetch_topic_bytes: default_max_prefetch_topic_bytes(),
            max_session_memory_bytes: default_max_session_memory_bytes(),
            consolidation_min_hours: default_consolidation_min_hours(),
            consolidation_min_sessions: default_consolidation_min_sessions(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct VelluxHeadlessConfig {
    #[serde(default)]
    pub max_turns: Option<u32>,
    /// Decimal USD budget string (e.g. `"2.50"`), avoiding floating-point drift in config equality.
    #[serde(default)]
    pub max_budget_usd: Option<String>,
    #[serde(default)]
    pub max_tokens: Option<u64>,
    #[serde(default)]
    pub fallback_models: Vec<String>,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub disallowed_tools: Vec<String>,
    #[serde(default)]
    pub tools: Vec<String>,
    /// Optional additional instructions appended to existing `developer_instructions`
    /// (`--append-system-prompt`).
    #[serde(default)]
    pub append_system_prompt: Option<String>,
}

impl VelluxHeadlessConfig {
    /// Validates all headless limits (`max_turns`, `max_tokens`, `max_budget_usd`) so
    /// direct `config.toml` values match CLI validation rules.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_turns == Some(0) {
            return Err("invalid vellux.headless.max_turns `0` (must be >= 1)".to_string());
        }
        if self.max_tokens == Some(0) {
            return Err("invalid vellux.headless.max_tokens `0` (must be >= 1)".to_string());
        }
        self.parse_max_budget_usd().map(|_| ())
    }

    /// Strictly parses and validates `max_budget_usd`, rejecting blank, non-numeric,
    /// zero, negative, or non-finite values instead of treating them as unlimited.
    pub fn parse_max_budget_usd(&self) -> Result<Option<f64>, String> {
        let Some(raw) = self.max_budget_usd.as_deref() else {
            return Ok(None);
        };
        let trimmed = raw.trim();
        let parsed = trimmed.parse::<f64>().map_err(|_| {
            format!("invalid vellux.headless.max_budget_usd `{raw}` (expected positive number)")
        })?;
        if !parsed.is_finite() || parsed <= 0.0 {
            return Err(format!(
                "invalid vellux.headless.max_budget_usd `{raw}` (must be a finite positive number)"
            ));
        }
        Ok(Some(parsed))
    }

    #[must_use]
    pub fn max_budget_usd_f64(&self) -> Option<f64> {
        self.parse_max_budget_usd().ok().flatten()
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct VelluxMcpConfig {
    #[serde(default)]
    pub strict_config: bool,
    #[serde(default)]
    pub extra_config: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_design_contract() {
        let cfg = VelluxConfig::default();
        assert!(cfg.enabled);
        assert_eq!(cfg.memory_mode, MemoryMode::CcProject);
        assert_eq!(cfg.agents_mode, AgentsMode::CcProtocol);
        assert_eq!(cfg.tasks_mode, TasksMode::CcTaskGraph);
        assert_eq!(
            cfg.instruction_files,
            InstructionFilesMode::ClaudeMdOrAgentsMd
        );
        assert!(cfg.channels.allow_unattributed_queue_wakeup);
        assert!(!cfg.channels.allow_permission_requests);
        assert!(cfg.uses_project_memory());
        assert!(cfg.uses_cc_agent_protocol());
        assert!(cfg.uses_cc_task_graph());
        assert!(!cfg.suppress_usage_limit_warnings);
        assert!(!cfg.suppresses_usage_limit_warnings());
    }

    #[test]
    fn disabling_master_switch_deactivates_project_memory_and_agents() {
        let cfg = VelluxConfig {
            enabled: false,
            suppress_usage_limit_warnings: true,
            ..Default::default()
        };
        assert!(!cfg.uses_project_memory());
        assert!(!cfg.uses_cc_agent_protocol());
        assert!(!cfg.uses_cc_task_graph());
        assert!(!cfg.suppresses_usage_limit_warnings());
    }

    #[test]
    fn usage_limit_warning_suppression_requires_explicit_opt_in() {
        let cfg = VelluxConfig {
            suppress_usage_limit_warnings: true,
            ..Default::default()
        };
        assert!(cfg.suppresses_usage_limit_warnings());
    }

    #[test]
    fn disabling_cc_harness_keeps_peer_inbox_and_gateway_options() {
        let cfg = VelluxConfig {
            cc_harness: false,
            suppress_usage_limit_warnings: true,
            ..Default::default()
        };
        assert!(!cfg.uses_cc_harness());
        assert!(!cfg.uses_project_memory());
        assert!(!cfg.uses_cc_agent_protocol());
        assert!(!cfg.uses_cc_task_graph());
        assert!(!cfg.uses_workspace_tools());
        assert!(!cfg.uses_automation_tools());
        assert!(!cfg.uses_hooks());
        assert!(!cfg.uses_workflows());
        assert!(!cfg.uses_cc_instructions());
        assert!(!cfg.uses_mcp_channels());
        assert!(cfg.uses_peer_inbox());
        assert!(cfg.suppresses_usage_limit_warnings());
    }

    #[test]
    fn individual_harness_switches_are_orthogonal() {
        let cfg = VelluxConfig {
            workspace_tools: false,
            automation_tools: false,
            hooks: false,
            instruction_files: InstructionFilesMode::AgentsMd,
            channels: VelluxChannelsConfig {
                enable_mcp_channels: false,
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(cfg.uses_cc_harness());
        assert!(!cfg.uses_workspace_tools());
        assert!(!cfg.uses_automation_tools());
        assert!(!cfg.uses_hooks());
        assert!(!cfg.uses_cc_instructions());
        assert!(!cfg.uses_mcp_channels());
        assert!(cfg.uses_project_memory());
        assert!(cfg.uses_cc_task_graph());
        assert!(cfg.uses_peer_inbox());
    }

    #[test]
    fn parse_max_budget_usd_rejects_invalid_and_non_positive_values() {
        assert_eq!(VelluxHeadlessConfig::default().parse_max_budget_usd(), Ok(None));
        for bad in ["", "  ", "oops", "0", "-1.5", "NaN", "inf", "-inf"] {
            let cfg = VelluxHeadlessConfig {
                max_budget_usd: Some(bad.to_string()),
                ..Default::default()
            };
            assert!(cfg.parse_max_budget_usd().is_err(), "expected error for `{bad}`");
        }
        let ok = VelluxHeadlessConfig {
            max_budget_usd: Some("2.50".to_string()),
            ..Default::default()
        };
        assert_eq!(ok.parse_max_budget_usd(), Ok(Some(2.5)));
        assert_eq!(ok.validate(), Ok(()));

        let zero_turns = VelluxHeadlessConfig {
            max_turns: Some(0),
            ..Default::default()
        };
        assert!(zero_turns.validate().is_err());

        let zero_tokens = VelluxHeadlessConfig {
            max_tokens: Some(0),
            ..Default::default()
        };
        assert!(zero_tokens.validate().is_err());
    }
}
