use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use crate::session::session::Session;
use crate::tools::handlers::vellux_tools::VelluxToolsState;
use crate::tools::handlers::vellux_tools::deliver_background_notification;
use codex_features::Feature;
use serde::Deserialize;
use serde_json::Value as JsonValue;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::process::Command as TokioCommand;
use vellux_core::HookExecutorKind;
use vellux_core::HookOutcomeDecision;
use vellux_core::HookRuntimeGuard;
use vellux_core::VelluxHookEvent;

#[derive(Debug, Clone, Deserialize)]
struct HookEntrySpec {
    #[serde(default)]
    id: Option<String>,
    #[serde(rename = "type", default = "default_hook_type")]
    kind: String,
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    prompt: Option<String>,
    #[serde(default)]
    server: Option<String>,
    #[serde(default, alias = "tool")]
    tool_name: Option<String>,
    #[serde(rename = "if", default)]
    if_condition: Option<String>,
    #[serde(default)]
    once: bool,
    #[serde(rename = "async", default)]
    is_async: bool,
    #[serde(rename = "asyncRewake", default)]
    async_rewake: bool,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
}

fn default_hook_type() -> String {
    "command".to_string()
}

const fn default_timeout_ms() -> u64 {
    10_000
}

#[derive(Debug, Clone, Deserialize)]
struct HookMatcherGroup {
    #[serde(default)]
    matcher: Option<String>,
    #[serde(default)]
    hooks: Vec<HookEntrySpec>,
}

#[derive(Debug, Default, Deserialize)]
struct SettingsHookEnvelope {
    #[serde(default)]
    hooks: HashMap<String, Vec<HookMatcherGroup>>,
}

fn event_matches_key(event: VelluxHookEvent, key: &str) -> bool {
    let canonical = format!("{event:?}");
    key.eq_ignore_ascii_case(&canonical)
        || key.replace('_', "").eq_ignore_ascii_case(&canonical)
}

#[derive(Debug, Clone)]
struct LoadedHookEntry {
    spec: HookEntrySpec,
    from_codex_hooks_file: bool,
}

fn is_native_codex_hook_event(event: VelluxHookEvent) -> bool {
    matches!(
        event,
        VelluxHookEvent::PreModelRequest
            | VelluxHookEvent::PostModelRequest
            | VelluxHookEvent::PreToolUse
            | VelluxHookEvent::PermissionRequest
            | VelluxHookEvent::PostToolUse
            | VelluxHookEvent::PreCompact
            | VelluxHookEvent::PostCompact
            | VelluxHookEvent::SessionStart
            | VelluxHookEvent::SessionEnd
            | VelluxHookEvent::UserPromptSubmit
            | VelluxHookEvent::SubagentStart
            | VelluxHookEvent::SubagentStop
            | VelluxHookEvent::Stop
            | VelluxHookEvent::Interrupt
    )
}

fn handled_by_native_codex_hooks(
    native_codex_hooks_enabled: bool,
    from_codex_hooks_file: bool,
    event: VelluxHookEvent,
    exec_kind: HookExecutorKind,
    hook: &HookEntrySpec,
) -> bool {
    native_codex_hooks_enabled
        && from_codex_hooks_file
        && is_native_codex_hook_event(event)
        && matches!(exec_kind, HookExecutorKind::Command | HookExecutorKind::McpTool)
        && !hook.async_rewake
}

fn load_matching_hooks(
    codex_home: &Path,
    cwd: &Path,
    event: VelluxHookEvent,
    tool_name: &str,
) -> Vec<LoadedHookEntry> {
    let candidate_files = [
        (codex_home.join("hooks.json"), true),
        (cwd.join(".codex").join("hooks.json"), true),
        (cwd.join(".claude").join("settings.json"), false),
    ];
    let mut matched = Vec::new();
    for (path, from_codex_hooks_file) in candidate_files {
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(envelope) = serde_json::from_str::<SettingsHookEnvelope>(&raw) else {
            continue;
        };
        for (event_key, groups) in envelope.hooks {
            if !event_matches_key(event, &event_key) {
                continue;
            }
            for group in groups {
                let matcher_ok = group.matcher.as_deref().is_none_or(|m| {
                    m.trim().is_empty()
                        || m == "*"
                        || m.split('|').any(|part| part.trim().eq_ignore_ascii_case(tool_name))
                });
                if matcher_ok {
                    matched.extend(group.hooks.into_iter().map(|spec| LoadedHookEntry {
                        spec,
                        from_codex_hooks_file,
                    }));
                }
            }
        }
    }
    matched
}

fn parse_executor_kind(raw: &str) -> Option<HookExecutorKind> {
    match raw.to_ascii_lowercase().as_str() {
        "command" => Some(HookExecutorKind::Command),
        "mcp" | "mcp_tool" => Some(HookExecutorKind::McpTool),
        "prompt" => Some(HookExecutorKind::Prompt),
        "agent" => Some(HookExecutorKind::Agent),
        "http" => Some(HookExecutorKind::Http),
        _ => None,
    }
}

tokio::task_local! {
    /// Per-task execution-chain recursion guard. Cancelling or dropping a hook future exits
    /// automatically via RAII, and independent concurrent tool calls never skip each other.
    static IN_VELLUX_HOOK_CHAIN: bool;
}

/// Dispatches all configured Vellux hooks for `event`, enforcing the 31-event policy matrix,
/// `if` condition filters, `once: true`, recursion isolation, and `asyncRewake` exit-code-2 signaling.
pub(crate) fn dispatch_vellux_hook<'a>(
    session: &'a Arc<Session>,
    codex_home: &'a Path,
    cwd: &'a Path,
    event: VelluxHookEvent,
    tool_name: &'a str,
    subject: &'a str,
    payload: JsonValue,
) -> futures::future::BoxFuture<'a, HookOutcomeDecision> {
    dispatch_vellux_hook_ref(
        session.as_ref(),
        Some(Arc::downgrade(session)),
        codex_home,
        cwd,
        event,
        tool_name,
        subject,
        payload,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_vellux_hook_ref<'a>(
    session: &'a Session,
    weak_session: Option<std::sync::Weak<Session>>,
    codex_home: &'a Path,
    cwd: &'a Path,
    event: VelluxHookEvent,
    tool_name: &'a str,
    subject: &'a str,
    payload: JsonValue,
) -> futures::future::BoxFuture<'a, HookOutcomeDecision> {
    Box::pin(async move {
    if !session.get_config().await.vellux.uses_hooks() {
        return HookOutcomeDecision::Allow;
    }
    let policy = event.policy();
    let hooks = load_matching_hooks(codex_home, cwd, event, tool_name);
    if hooks.is_empty() {
        return HookOutcomeDecision::Allow;
    }

    let native_codex_hooks_enabled = session.features().enabled(Feature::CodexHooks);
    let state = VelluxToolsState::for_session(session);
    let event_body = json!({
        "session_id": session.thread_id.to_string(),
        "hook_event_name": format!("{event:?}"),
        "tool_name": tool_name,
        "subject": subject,
        "cwd": cwd,
        "payload": payload,
    });
    let event_json_bytes = serde_json::to_vec(&event_body).unwrap_or_default();

    if IN_VELLUX_HOOK_CHAIN.try_with(|active| *active).unwrap_or(false) {
        return HookOutcomeDecision::Allow;
    }

    for (idx, loaded) in hooks.into_iter().enumerate() {
        let LoadedHookEntry {
            spec: hook,
            from_codex_hooks_file,
        } = loaded;
        let Some(exec_kind) = parse_executor_kind(&hook.kind) else {
            continue;
        };
        if handled_by_native_codex_hooks(
            native_codex_hooks_enabled,
            from_codex_hooks_file,
            event,
            exec_kind,
            &hook,
        ) {
            continue;
        }
        if !policy.supports_executor(exec_kind) {
            continue;
        }
        if let Some(ref cond) = hook.if_condition
            && !HookRuntimeGuard::matches_if_condition(cond, tool_name, subject)
        {
            continue;
        }

        let hook_id = hook
            .id
            .clone()
            .unwrap_or_else(|| format!("{event:?}#{idx}:{}", hook.command.as_deref().or(hook.url.as_deref()).unwrap_or("")));

        if hook.once {
            let allowed = state
                .hook_guard
                .lock()
                .map(|mut g| g.consume_once(&hook_id))
                .unwrap_or(false);
            if !allowed {
                continue;
            }
        }

        let decision = IN_VELLUX_HOOK_CHAIN
            .scope(true, async {
                match exec_kind {
                    HookExecutorKind::Command => {
                        let Some(cmd_str) = hook.command.clone() else {
                            return HookOutcomeDecision::Allow;
                        };
                        if hook.is_async || hook.async_rewake {
                            let cwd_bg = cwd.to_path_buf();
                            let payload_bg = event_json_bytes.clone();
                            let timeout_ms = hook.timeout_ms;
                            let rewake = hook.async_rewake;
                            let weak_sess = weak_session.clone();
                            tokio::spawn(async move {
                                if let Some((code, stdout)) =
                                    run_command_hook(&cmd_str, &cwd_bg, &payload_bg, timeout_ms)
                                        .await
                                    && rewake
                                    && let HookOutcomeDecision::AsyncRewake { summary } =
                                        HookRuntimeGuard::interpret_async_rewake(code, &stdout)
                                    && let Some(live) = weak_sess.and_then(|w| w.upgrade())
                                {
                                    let xml = format!(
                                        "<task-notification>\n  <task-id>hook-async-rewake</task-id>\n  <status>completed</status>\n  <summary>Hook asyncRewake signaled</summary>\n  <result>{summary}</result>\n</task-notification>"
                                    );
                                    let card = codex_protocol::vellux_card::VelluxCard::new(
                                        codex_protocol::vellux_card::VelluxCardKind::HookRewake,
                                        "asyncRewake",
                                        &summary,
                                    );
                                    Box::pin(deliver_background_notification(
                                        &live,
                                        "vellux_hook",
                                        xml,
                                        Some(card),
                                    ))
                                    .await;
                                }
                            });
                            return HookOutcomeDecision::Allow;
                        }

                        match run_command_hook(&cmd_str, cwd, &event_json_bytes, hook.timeout_ms)
                            .await
                        {
                            Some((0, _)) => HookOutcomeDecision::Allow,
                            Some((2, stdout)) if policy.can_block => HookOutcomeDecision::Block {
                                reason: if stdout.trim().is_empty() {
                                    format!("{event:?} hook blocked operation (exit code 2)")
                                } else {
                                    stdout.trim().to_string()
                                },
                            },
                            Some((code, stdout)) if policy.on_failure_block_allowed && code != 0 => {
                                HookOutcomeDecision::Block {
                                    reason: format!(
                                        "{event:?} hook failed (exit code {code}): {}",
                                        stdout.trim()
                                    ),
                                }
                            }
                            _ => HookOutcomeDecision::Allow,
                        }
                    }
                    HookExecutorKind::Http => {
                        let Some(url) = hook.url.clone() else {
                            return HookOutcomeDecision::Allow;
                        };
                        run_http_hook(&url, &event_body, hook.timeout_ms, policy.can_block).await
                    }
                    HookExecutorKind::McpTool => {
                        let (Some(server), Some(mcp_tool)) =
                            (hook.server.as_deref(), hook.tool_name.as_deref())
                        else {
                            return HookOutcomeDecision::Allow;
                        };
                        run_mcp_tool_hook(
                            session,
                            server,
                            mcp_tool,
                            &event_body,
                            hook.timeout_ms,
                            policy.can_block,
                        )
                        .await
                    }
                    HookExecutorKind::Prompt | HookExecutorKind::Agent => {
                        let Some(prompt_template) =
                            hook.prompt.as_deref().filter(|p| !p.trim().is_empty())
                        else {
                            return HookOutcomeDecision::Allow;
                        };
                        run_model_eval_hook(
                            session,
                            exec_kind,
                            prompt_template,
                            &event_body,
                            hook.timeout_ms,
                            policy.can_block,
                        )
                        .await
                    }
                }
            })
            .await;

        if matches!(
            decision,
            HookOutcomeDecision::Block { .. } | HookOutcomeDecision::Stop { .. }
        ) {
            return decision;
        }
    }

    HookOutcomeDecision::Allow
    })
}

async fn run_command_hook(
    command: &str,
    cwd: &Path,
    stdin_bytes: &[u8],
    timeout_ms: u64,
) -> Option<(i32, String)> {
    let mut cmd = if cfg!(windows) {
        let mut c = TokioCommand::new("powershell");
        c.args(["-NoProfile", "-Command", command]);
        c
    } else {
        let mut c = TokioCommand::new("sh");
        c.args(["-c", command]);
        c
    };
    cmd.current_dir(cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd.spawn().ok()?;
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(stdin_bytes).await;
        drop(stdin);
    }
    let output = tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait_with_output())
        .await
        .ok()?
        .ok()?;
    let code = output.status.code().unwrap_or(1);
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    Some((code, stdout))
}

async fn run_http_hook(
    url: &str,
    body: &JsonValue,
    timeout_ms: u64,
    can_block: bool,
) -> HookOutcomeDecision {
    let Some(val) = vellux_tools::post_hook_json(url, body, Duration::from_millis(timeout_ms)).await
    else {
        return HookOutcomeDecision::Allow;
    };
    parse_hook_json_value(&val, can_block, "HTTP hook")
}

async fn run_mcp_tool_hook(
    session: &Session,
    server: &str,
    tool_name: &str,
    body: &JsonValue,
    timeout_ms: u64,
    can_block: bool,
) -> HookOutcomeDecision {
    let call_fut = session
        .services
        .mcp_runtime
        .latest_call_tool_without_attribution(server, None, tool_name, Some(body.clone()), None);
    let Ok(Ok(result)) = tokio::time::timeout(Duration::from_millis(timeout_ms), call_fut).await else {
        return HookOutcomeDecision::Allow;
    };
    if let Some(structured) = result.structured_content.as_ref() {
        return parse_hook_json_value(structured, can_block, "MCP hook");
    }
    let text = result
        .content
        .iter()
        .filter_map(codex_protocol::mcp::plain_output_text)
        .collect::<Vec<_>>()
        .join("\n");
    parse_hook_text_decision(&text, can_block, "MCP hook")
}

async fn run_model_eval_hook(
    session: &Session,
    kind: HookExecutorKind,
    prompt_template: &str,
    body: &JsonValue,
    timeout_ms: u64,
    can_block: bool,
) -> HookOutcomeDecision {
    let base_config = session.get_config().await;
    let mut child_config = (*base_config).clone();
    child_config.ephemeral = true;
    child_config.vellux.enabled = false;
    let _ = child_config
        .permissions
        .approval_policy
        .set(codex_protocol::protocol::AskForApproval::Never);
    if kind == HookExecutorKind::Prompt {
        child_config.vellux.headless.allowed_tools = Vec::new();
    } else {
        let _ = child_config.permissions.set_legacy_sandbox_policy(
            codex_protocol::protocol::SandboxPolicy::new_read_only_policy(),
            child_config.cwd.as_path(),
        );
    }

    let event_json = serde_json::to_string_pretty(body).unwrap_or_else(|_| "{}".to_string());
    let mode_label = if kind == HookExecutorKind::Prompt {
        "prompt"
    } else {
        "agent"
    };
    let eval_prompt = format!(
        "{prompt_template}\n\nEvent payload:\n```json\n{event_json}\n```\n\n\
Return a single JSON object: `{{\"decision\": \"allow\" | \"block\", \"reason\": \"...\"}}`."
    );

    let spawn_req = crate::agent::api::SpawnRequest {
        caller: session.thread_id,
        config: child_config,
        input: crate::agent::api::AgentInput::Message {
            message: crate::agent::types::AgentMessage::Plaintext(eval_prompt),
            mode: crate::agent::types::MessageDeliveryMode::TriggerTurn,
            source_tool_call_id: None,
            source_response_id: None,
        },
        source: codex_protocol::protocol::SessionSource::SubAgent(
            codex_protocol::protocol::SubAgentSource::Other(format!("vellux_hook_{mode_label}")),
        ),
        options: crate::agent::types::SpawnAgentOptions {
            parent_thread_id: Some(session.thread_id),
            ..Default::default()
        },
    };

    let Ok((agent, _)) = session.services.agent_control.spawn(spawn_req).await else {
        return HookOutcomeDecision::Allow;
    };
    let child_id = agent.thread_id;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms.max(1_000));
    let mut final_text: Option<String> = None;

    if let Ok(state) = session.services.local_agent_runtime.upgrade()
        && let Ok(thread) = state.get_thread(child_id).await
    {
        loop {
            match thread.agent_status().await {
                codex_protocol::protocol::AgentStatus::Completed(msg) => {
                    final_text = msg;
                    break;
                }
                codex_protocol::protocol::AgentStatus::Errored(_)
                | codex_protocol::protocol::AgentStatus::Shutdown
                | codex_protocol::protocol::AgentStatus::Interrupted
                | codex_protocol::protocol::AgentStatus::NotFound => break,
                codex_protocol::protocol::AgentStatus::PendingInit
                | codex_protocol::protocol::AgentStatus::Running => {
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        let _ = thread.shutdown_and_wait().await;
    }

    match final_text {
        Some(text) => parse_hook_text_decision(&text, can_block, &format!("{mode_label} hook")),
        None => HookOutcomeDecision::Allow,
    }
}

fn parse_hook_json_value(val: &JsonValue, can_block: bool, source: &str) -> HookOutcomeDecision {
    if val.get("continue") == Some(&JsonValue::Bool(false)) {
        let reason = val
            .get("stopReason")
            .or_else(|| val.get("reason"))
            .and_then(JsonValue::as_str)
            .unwrap_or("stopped by hook")
            .to_string();
        return HookOutcomeDecision::Stop { reason };
    }
    let blocked = val
        .get("decision")
        .and_then(JsonValue::as_str)
        .is_some_and(|d| d.eq_ignore_ascii_case("block") || d.eq_ignore_ascii_case("deny"))
        || val.get("ok") == Some(&JsonValue::Bool(false));
    if can_block && blocked {
        let reason = val
            .get("reason")
            .and_then(JsonValue::as_str)
            .filter(|r| !r.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("blocked by {source}"));
        return HookOutcomeDecision::Block { reason };
    }
    HookOutcomeDecision::Allow
}

fn parse_hook_text_decision(text: &str, can_block: bool, source: &str) -> HookOutcomeDecision {
    let trimmed = text.trim();
    let candidate = if let Some(start) = trimmed.find('{')
        && let Some(end) = trimmed.rfind('}')
        && end > start
    {
        &trimmed[start..=end]
    } else {
        trimmed
    };
    let Ok(val) = serde_json::from_str::<JsonValue>(candidate) else {
        return HookOutcomeDecision::Allow;
    };
    parse_hook_json_value(&val, can_block, source)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_and_fenced_hook_json_decisions() {
        assert_eq!(
            parse_hook_text_decision(
                "```json\n{\"decision\": \"block\", \"reason\": \"forbidden\"}\n```",
                true,
                "prompt hook"
            ),
            HookOutcomeDecision::Block {
                reason: "forbidden".to_string()
            }
        );
        assert_eq!(
            parse_hook_text_decision("{\"ok\": false, \"reason\": \"failed\"}", true, "agent hook"),
            HookOutcomeDecision::Block {
                reason: "failed".to_string()
            }
        );
        assert_eq!(
            parse_hook_text_decision(
                "{\"continue\": false, \"stopReason\": \"halt\"}",
                false,
                "MCP hook"
            ),
            HookOutcomeDecision::Stop {
                reason: "halt".to_string()
            }
        );
        assert_eq!(
            parse_hook_text_decision("{\"decision\": \"block\"}", false, "prompt hook"),
            HookOutcomeDecision::Allow
        );
    }

    #[test]
    fn skips_codex_hooks_json_entries_already_owned_by_native_codex_hooks() {
        let command_hook = HookEntrySpec {
            id: None,
            kind: "command".to_string(),
            command: Some("echo {}".to_string()),
            url: None,
            prompt: None,
            server: None,
            tool_name: None,
            if_condition: None,
            once: false,
            is_async: false,
            async_rewake: false,
            timeout_ms: 5_000,
        };
        let async_rewake_hook = HookEntrySpec {
            async_rewake: true,
            ..command_hook.clone()
        };

        assert!(handled_by_native_codex_hooks(
            true,
            true,
            VelluxHookEvent::SessionStart,
            HookExecutorKind::Command,
            &command_hook,
        ));
        assert!(handled_by_native_codex_hooks(
            true,
            true,
            VelluxHookEvent::Stop,
            HookExecutorKind::Command,
            &command_hook,
        ));
        assert!(handled_by_native_codex_hooks(
            true,
            true,
            VelluxHookEvent::UserPromptSubmit,
            HookExecutorKind::McpTool,
            &command_hook,
        ));

        // Do not skip when native codex_hooks is disabled, for .claude/settings.json,
        // for Vellux-only events, for HTTP/prompt/agent executors, or for asyncRewake.
        assert!(!handled_by_native_codex_hooks(
            false,
            true,
            VelluxHookEvent::Stop,
            HookExecutorKind::Command,
            &command_hook,
        ));
        assert!(!handled_by_native_codex_hooks(
            true,
            false,
            VelluxHookEvent::Stop,
            HookExecutorKind::Command,
            &command_hook,
        ));
        assert!(!handled_by_native_codex_hooks(
            true,
            true,
            VelluxHookEvent::TaskCompleted,
            HookExecutorKind::Command,
            &command_hook,
        ));
        assert!(!handled_by_native_codex_hooks(
            true,
            true,
            VelluxHookEvent::Stop,
            HookExecutorKind::Http,
            &command_hook,
        ));
        assert!(!handled_by_native_codex_hooks(
            true,
            true,
            VelluxHookEvent::Stop,
            HookExecutorKind::Command,
            &async_rewake_hook,
        ));
    }
}
