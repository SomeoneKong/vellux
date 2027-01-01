use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;

/// Frozen Phase 1–3 Hook event set: 14 upstream Codex events + 17 added CC events = 31 named events.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum VelluxHookEvent {
    // Upstream 14 events
    PreModelRequest,
    PostModelRequest,
    PreToolUse,
    PermissionRequest,
    PostToolUse,
    PreCompact,
    PostCompact,
    SessionStart,
    SessionEnd,
    UserPromptSubmit,
    SubagentStart,
    SubagentStop,
    Stop,
    Interrupt,
    // Added 17 events
    Notification,
    PostToolUseFailure,
    StopFailure,
    TaskCreated,
    TaskCompleted,
    TeammateIdle,
    WorktreeCreate,
    WorktreeRemove,
    FileChanged,
    CwdChanged,
    PermissionDenied,
    InstructionsLoaded,
    ConfigChange,
    Elicitation,
    PostToolBatch,
    PreSkillShellCommand,
    ElicitationResult,
}

impl VelluxHookEvent {
    pub const ALL_31_EVENTS: [Self; 31] = [
        Self::PreModelRequest,
        Self::PostModelRequest,
        Self::PreToolUse,
        Self::PermissionRequest,
        Self::PostToolUse,
        Self::PreCompact,
        Self::PostCompact,
        Self::SessionStart,
        Self::SessionEnd,
        Self::UserPromptSubmit,
        Self::SubagentStart,
        Self::SubagentStop,
        Self::Stop,
        Self::Interrupt,
        Self::Notification,
        Self::PostToolUseFailure,
        Self::StopFailure,
        Self::TaskCreated,
        Self::TaskCompleted,
        Self::TeammateIdle,
        Self::WorktreeCreate,
        Self::WorktreeRemove,
        Self::FileChanged,
        Self::CwdChanged,
        Self::PermissionDenied,
        Self::InstructionsLoaded,
        Self::ConfigChange,
        Self::Elicitation,
        Self::PostToolBatch,
        Self::PreSkillShellCommand,
        Self::ElicitationResult,
    ];

    /// Returns the authoritative per-event adjudication policy preserving upstream exceptions.
    #[must_use]
    pub const fn policy(self) -> HookEventPolicy {
        match self {
            Self::SessionEnd => HookEventPolicy {
                allow_command: true,
                allow_mcp: false,
                allow_prompt: false,
                allow_agent: false,
                allow_http: false,
                can_block: false,
                on_failure_block_allowed: false,
                root_session_only: true,
                shares_stop_reentry_budget: false,
            },
            Self::PreModelRequest | Self::PostModelRequest => HookEventPolicy {
                allow_command: true,
                allow_mcp: true,
                allow_prompt: false,
                allow_agent: false,
                allow_http: false,
                can_block: false,
                on_failure_block_allowed: false,
                root_session_only: false,
                shares_stop_reentry_budget: false,
            },
            Self::PreToolUse | Self::PermissionRequest | Self::PreSkillShellCommand => {
                HookEventPolicy {
                    allow_command: true,
                    allow_mcp: true,
                    allow_prompt: true,
                    allow_agent: true,
                    allow_http: true,
                    can_block: true,
                    on_failure_block_allowed: true,
                    root_session_only: false,
                    shares_stop_reentry_budget: false,
                }
            }
            Self::Stop | Self::StopFailure | Self::TeammateIdle => HookEventPolicy {
                allow_command: true,
                allow_mcp: true,
                allow_prompt: true,
                allow_agent: true,
                allow_http: true,
                can_block: true,
                on_failure_block_allowed: true,
                root_session_only: false,
                shares_stop_reentry_budget: true,
            },
            Self::TaskCreated
            | Self::TaskCompleted
            | Self::ConfigChange
            | Self::Elicitation
            | Self::ElicitationResult
            | Self::UserPromptSubmit => HookEventPolicy {
                allow_command: true,
                allow_mcp: true,
                allow_prompt: true,
                allow_agent: false,
                allow_http: true,
                can_block: true,
                on_failure_block_allowed: true,
                root_session_only: false,
                shares_stop_reentry_budget: false,
            },
            Self::WorktreeCreate | Self::WorktreeRemove => HookEventPolicy {
                allow_command: true,
                allow_mcp: false,
                allow_prompt: false,
                allow_agent: false,
                allow_http: false,
                can_block: true,
                on_failure_block_allowed: true,
                root_session_only: false,
                shares_stop_reentry_budget: false,
            },
            Self::Notification
            | Self::PostToolUse
            | Self::PostToolUseFailure
            | Self::PostToolBatch
            | Self::PermissionDenied
            | Self::FileChanged
            | Self::CwdChanged
            | Self::InstructionsLoaded => HookEventPolicy {
                allow_command: true,
                allow_mcp: true,
                allow_prompt: true,
                allow_agent: false,
                allow_http: true,
                can_block: false,
                on_failure_block_allowed: false,
                root_session_only: false,
                shares_stop_reentry_budget: false,
            },
            Self::SessionStart
            | Self::PreCompact
            | Self::PostCompact
            | Self::SubagentStart
            | Self::SubagentStop
            | Self::Interrupt => HookEventPolicy {
                allow_command: true,
                allow_mcp: true,
                allow_prompt: false,
                allow_agent: false,
                allow_http: false,
                can_block: matches!(self, Self::SessionStart | Self::PreCompact),
                on_failure_block_allowed: matches!(self, Self::SessionStart | Self::PreCompact),
                root_session_only: false,
                shares_stop_reentry_budget: false,
            },
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HookExecutorKind {
    Command,
    McpTool,
    Prompt,
    Agent,
    Http,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HookEventPolicy {
    pub allow_command: bool,
    pub allow_mcp: bool,
    pub allow_prompt: bool,
    pub allow_agent: bool,
    pub allow_http: bool,
    pub can_block: bool,
    pub on_failure_block_allowed: bool,
    pub root_session_only: bool,
    pub shares_stop_reentry_budget: bool,
}

impl HookEventPolicy {
    #[must_use]
    pub const fn supports_executor(self, kind: HookExecutorKind) -> bool {
        match kind {
            HookExecutorKind::Command => self.allow_command,
            HookExecutorKind::McpTool => self.allow_mcp,
            HookExecutorKind::Prompt => self.allow_prompt,
            HookExecutorKind::Agent => self.allow_agent,
            HookExecutorKind::Http => self.allow_http,
        }
    }
}

/// Single execution owner for `WorktreeCreate` / `WorktreeRemove` preventing double create/delete.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeHookOwnership {
    /// Native `codex-worktree` creates and removes worktrees; Hook runs only as post-init observer.
    #[default]
    NativeObserver,
    /// Hook explicitly owns creation/removal; native creator is skipped and returned path is verified.
    HookDelegated,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HookOutcomeDecision {
    Allow,
    Block { reason: String },
    Stop { reason: String },
    AsyncRewake { summary: String },
}

pub const MAX_STOP_REENTRY_BUDGET: u32 = 3;

/// Runtime state tracking `once: true` consumption, shared Stop/StopFailure/TeammateIdle reentry
/// budget, recursion isolation, and `asyncRewake` exit-code-2 signaling.
#[derive(Debug, Default, Clone)]
pub struct HookRuntimeGuard {
    consumed_once_ids: BTreeSet<String>,
    stop_reentry_count: u32,
    in_hook_execution: bool,
}

impl HookRuntimeGuard {
    /// Atomically marks a `once: true` hook as consumed without modifying shared recursion state.
    pub fn consume_once(&mut self, hook_id: &str) -> bool {
        self.consumed_once_ids.insert(hook_id.to_string())
    }

    /// Checks whether a hook may fire now (blocks recursion and already-consumed `once: true` hooks).
    pub fn try_enter(&mut self, hook_id: &str, once: bool) -> bool {
        if self.in_hook_execution {
            return false;
        }
        if once && !self.consumed_once_ids.insert(hook_id.to_string()) {
            return false;
        }
        self.in_hook_execution = true;
        true
    }

    pub fn exit(&mut self) {
        self.in_hook_execution = false;
    }

    /// Evaluates a `Stop` / `StopFailure` / `TeammateIdle` continuation request against the shared
    /// 3-reentry cap. `should_stop` always takes precedence over `should_block`.
    pub fn adjudicate_stop_continuation(
        &mut self,
        should_stop: bool,
        should_block: bool,
        reason: &str,
    ) -> HookOutcomeDecision {
        if should_stop {
            return HookOutcomeDecision::Stop {
                reason: reason.to_string(),
            };
        }
        if should_block {
            if self.stop_reentry_count >= MAX_STOP_REENTRY_BUDGET {
                return HookOutcomeDecision::Stop {
                    reason: format!(
                        "stopped_check_unmet: exceeded {MAX_STOP_REENTRY_BUDGET} shared stop/idle reentries"
                    ),
                };
            }
            self.stop_reentry_count += 1;
            return HookOutcomeDecision::Block {
                reason: reason.to_string(),
            };
        }
        HookOutcomeDecision::Allow
    }

    pub fn reset_turn_reentry_budget(&mut self) {
        self.stop_reentry_count = 0;
    }

    /// Evaluates an `if` condition expression (e.g. `Bash(git *)`, `Edit(*.rs)`).
    #[must_use]
    pub fn matches_if_condition(condition: &str, tool_name: &str, subject: &str) -> bool {
        let trimmed = condition.trim();
        if trimmed.is_empty() {
            return true;
        }
        if let Some(open) = trimmed.find('(')
            && trimmed.ends_with(')')
        {
            let expected_tool = trimmed[..open].trim();
            let pattern = &trimmed[open + 1..trimmed.len() - 1];
            if !expected_tool.eq_ignore_ascii_case(tool_name) {
                return false;
            }
            return wildcard_match(pattern, subject);
        }
        trimmed.eq_ignore_ascii_case(tool_name)
    }

    /// Evaluates exit status of an `asyncRewake` hook: exit code 2 requests root wakeup.
    #[must_use]
    pub fn interpret_async_rewake(exit_code: i32, stdout_summary: &str) -> HookOutcomeDecision {
        if exit_code == 2 {
            HookOutcomeDecision::AsyncRewake {
                summary: stdout_summary.trim().to_string(),
            }
        } else {
            HookOutcomeDecision::Allow
        }
    }
}

fn wildcard_match(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix(":*") {
        return text.starts_with(prefix);
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return text.starts_with(prefix);
    }
    if let Some(suffix) = pattern.strip_prefix('*') {
        return text.ends_with(suffix);
    }
    text == pattern
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_matrix_has_31_unique_events_and_preserves_session_end_exceptions() {
        let unique: BTreeSet<_> = VelluxHookEvent::ALL_31_EVENTS.into_iter().collect();
        assert_eq!(unique.len(), 31);

        let se = VelluxHookEvent::SessionEnd.policy();
        assert!(se.allow_command);
        assert!(!se.allow_mcp);
        assert!(!se.allow_prompt);
        assert!(!se.on_failure_block_allowed);
        assert!(se.root_session_only);

        assert!(VelluxHookEvent::PreSkillShellCommand.policy().can_block);
        assert!(VelluxHookEvent::TaskCompleted.policy().can_block);
        assert!(VelluxHookEvent::ElicitationResult.policy().can_block);
    }

    #[test]
    fn guard_enforces_once_recursion_reentry_cap_if_condition_and_async_rewake() {
        let mut guard = HookRuntimeGuard::default();
        assert!(guard.try_enter("h-once", true));
        // Nested recursion blocked
        assert!(!guard.try_enter("h-other", false));
        guard.exit();
        // Second invocation of `once: true` blocked
        assert!(!guard.try_enter("h-once", true));
        assert!(guard.consume_once("h-consume-direct"));
        assert!(!guard.consume_once("h-consume-direct"));
        assert!(guard.consume_once("h-consume-other"));

        // Shared stop/idle reentry cap = 3
        for _ in 0..MAX_STOP_REENTRY_BUDGET {
            assert!(matches!(
                guard.adjudicate_stop_continuation(false, true, "keep going"),
                HookOutcomeDecision::Block { .. }
            ));
        }
        assert!(matches!(
            guard.adjudicate_stop_continuation(false, true, "keep going"),
            HookOutcomeDecision::Stop { .. }
        ));
        // `should_stop` always overrides `should_block`
        guard.reset_turn_reentry_budget();
        assert!(matches!(
            guard.adjudicate_stop_continuation(true, true, "hard stop"),
            HookOutcomeDecision::Stop { .. }
        ));

        assert!(HookRuntimeGuard::matches_if_condition("Bash(git *)", "Bash", "git status"));
        assert!(!HookRuntimeGuard::matches_if_condition("Bash(git *)", "Bash", "rm -rf /"));
        assert!(matches!(
            HookRuntimeGuard::interpret_async_rewake(2, "build failed"),
            HookOutcomeDecision::AsyncRewake { .. }
        ));
    }
}
