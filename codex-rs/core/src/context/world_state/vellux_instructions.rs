use super::PreviousSectionState;
use super::SectionTransition;
use super::WorldStateHash;
use super::WorldStateSection;
use super::WorldStateUpdate;
use crate::context::ContextualUserFragment;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ContentItemKind;
use codex_protocol::models::ContentItemMetadata;
use codex_protocol::models::input_text;
use serde::Deserialize;
use serde::Serialize;
use vellux_core::VelluxConfig;

/// Developer-role guidance describing Vellux tools, protocols, and trust boundaries.
#[derive(Clone, Debug)]
pub(crate) struct VelluxInstructions {
    instructions: String,
}

impl ContextualUserFragment for VelluxInstructions {
    fn content_metadata(&self) -> ContentItemMetadata {
        ContentItemMetadata::developer_instructions(/*from_additional_requirements*/ false)
    }

    fn content_kind(&self) -> ContentItemKind {
        ContentItemKind("vellux.developer_instructions".to_string())
    }

    fn role(&self) -> &'static str {
        "developer"
    }

    fn markers(&self) -> (&'static str, &'static str) {
        Self::type_markers()
    }

    fn type_markers() -> (&'static str, &'static str) {
        ("<vellux_instructions>", "</vellux_instructions>")
    }

    fn body(&self) -> ContentItem {
        input_text(format!("\n{}\n", self.instructions))
    }
}

/// Renders compact, capability-gated Vellux developer instructions.
#[must_use]
pub(crate) fn render_vellux_developer_instructions(cfg: &VelluxConfig) -> Option<String> {
    if !cfg.enabled {
        return None;
    }

    let mut sections = Vec::new();
    if cfg.uses_workspace_tools() {
        sections.push(
            "## Vellux Workspace Tools\n\
- Dedicated workspace tools are available alongside shell commands: `Read` (line ranges, `.ipynb`, read-state tracking), `Grep`, `Glob`, `Edit` / `Write` (per-turn `/rewind` checkpoints via `RewindPreview` / `RewindApply`), and `apply_patch` (multi-file/multi-hunk diffs).\n\
- Large tool outputs spill to disk as `<persisted-output>` with a `<ref-id>` and can be read in slices via `ReadPersistedOutput(ref_id=..., offset=..., max_bytes=...)`.\n\
- `SkillRun` handles `/<skill-name>` invocations including `$ARGUMENTS`, `${CLAUDE_SKILL_DIR}`, `!inline` shell commands, and `context: fork`."
                .to_string(),
        );
    }

    if cfg.uses_automation_tools() {
        sections.push(
            "## Background Automation & Worktrees\n\
- `Monitor` streams filtered lines from long-running commands/logs (managed with `TaskOutput` / `TaskStop`); `CronCreate` / `CronList` / `CronDelete` manage recurring or delayed prompts; `EnterWorktree` / `ExitWorktree` isolate git work in a separate worktree."
                .to_string(),
        );
    }

    if cfg.uses_cc_task_graph() {
        sections.push(
            "## Shared Task Graph\n\
- `TaskCreate`, `TaskUpdate`, `TaskList`, and `TaskGet` maintain a persistent dependency task graph across turns (`update_plan` is disabled in this mode)."
                .to_string(),
        );
    }

    if cfg.uses_workflows() {
        sections.push(
            "## Multi-Stage Workflows\n\
- `Workflow` (`start`, `next_stage`, `settle`, `status`, `cancel`) coordinates multi-stage and `/batch` subagent pipelines."
                .to_string(),
        );
    }

    if cfg.uses_peer_inbox() {
        sections.push(
            "## Cross-Session Messaging (`ListAgents` / `SendMessage`)\n\
- Other live local agent sessions (including Claude Code and other Vellux sessions on this machine) appear in `ListAgents` as `name [ref]`, status, and working directory, along with this session's own address.\n\
- `SendMessage({to: \"<name>\", message: \"...\"})` delivers a plain-text message to a peer session (append ` [ref]` if multiple peers share a name). For in-session subagents spawned by `spawn_agent`, use `send_message` / `followup_task`.\n\
- Messages from another agent session arrive wrapped in `<cross-session-message from=\"...\">`, and if a peer replies to a message you sent, a notification arrives automatically. Pass the `from` attribute value to `SendMessage.to` to reply."
                .to_string(),
        );
    }

    let mut notif_bullets: Vec<String> = Vec::new();
    if cfg.uses_cc_agent_protocol() || cfg.uses_automation_tools() || cfg.uses_hooks() {
        notif_bullets.push(
            "- `<task-notification>` carries completion or status events from background subagents, `Monitor`, `Cron`, or async hooks, with `<task-id>` and `<status>`."
                .to_string(),
        );
    }
    if cfg.uses_peer_inbox() || cfg.uses_mcp_channels() {
        let mut line = String::from("- ");
        if cfg.uses_peer_inbox() {
            line.push_str("`<cross-session-message ...>` carries a message from another agent session on this machine");
            if cfg.uses_mcp_channels() {
                line.push_str("; ");
            } else {
                line.push('.');
            }
        }
        if cfg.uses_mcp_channels() {
            line.push_str("`<channel ...>` and `McpPrompt` expansions carry external channel or prompt inputs.");
        }
        notif_bullets.push(line);
    }
    if !notif_bullets.is_empty() {
        sections.push(format!(
            "## Background Notifications & External Inputs\n{}",
            notif_bullets.join("\n")
        ));
    }

    if sections.is_empty() {
        None
    } else {
        Some(sections.join("\n\n"))
    }
}

/// World-state section ensuring Vellux developer instructions are emitted once per session
/// and updated only when the effective Vellux feature set changes.
#[derive(Clone, Debug)]
pub(crate) struct VelluxInstructionsState {
    instructions: Option<VelluxInstructions>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct VelluxInstructionsSnapshot {
    instructions: Option<WorldStateHash>,
}

impl VelluxInstructionsState {
    pub(crate) fn new(cfg: &VelluxConfig) -> Self {
        Self {
            instructions: render_vellux_developer_instructions(cfg)
                .map(|instructions| VelluxInstructions { instructions }),
        }
    }
}

impl WorldStateSection for VelluxInstructionsState {
    const ID: &'static str = "vellux_instructions";
    type Snapshot = VelluxInstructionsSnapshot;

    fn can_defer(&self) -> bool {
        false
    }

    fn matches_legacy_fragment(role: &str, text: &str) -> bool {
        role == "developer" && VelluxInstructions::matches_text(text)
    }

    fn has_retained_fragment_matcher() -> bool {
        true
    }

    fn matches_retained_fragment(role: &str, text: &str) -> bool {
        Self::matches_legacy_fragment(role, text)
    }

    fn render_diff(
        &self,
        previous: PreviousSectionState<'_, Self::Snapshot>,
    ) -> SectionTransition<Self::Snapshot> {
        let current = VelluxInstructionsSnapshot {
            instructions: self
                .instructions
                .as_ref()
                .map(WorldStateHash::from_fragment),
        };
        if matches!(previous, PreviousSectionState::Known(previous) if previous == &current) {
            return (None, Vec::new());
        }
        let Some(fragment) = self.instructions.clone() else {
            return (Some(current), Vec::new());
        };
        (
            Some(current),
            vec![WorldStateUpdate::fragment(fragment).standalone()],
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vellux_core::PeerInboxScope;

    #[test]
    fn renders_all_active_sections_when_vellux_enabled() {
        let cfg = VelluxConfig::default();
        let text = render_vellux_developer_instructions(&cfg).expect("vellux instructions");
        assert!(text.contains("## Vellux Workspace Tools"));
        assert!(text.contains("## Shared Task Graph"));
        assert!(text.contains("## Cross-Session Messaging (`ListAgents` / `SendMessage`)"));
        assert!(text.contains("<cross-session-message"));
        assert!(text.contains("<persisted-output>"));
        assert!(text.contains("<task-notification>"));
    }

    #[test]
    fn omits_instructions_when_vellux_disabled_or_peer_inbox_off() {
        let disabled = VelluxConfig {
            enabled: false,
            ..Default::default()
        };
        assert!(render_vellux_developer_instructions(&disabled).is_none());

        let mut no_peers = VelluxConfig::default();
        no_peers.channels.peer_inbox_scope = PeerInboxScope::Off;
        let text = render_vellux_developer_instructions(&no_peers).expect("enabled");
        assert!(!text.contains("## Cross-Session Messaging"));
    }
}
