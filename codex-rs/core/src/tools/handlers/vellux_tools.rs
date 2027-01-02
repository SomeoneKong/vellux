use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::Weak;
use std::time::Duration;

use crate::function_tool::FunctionCallError;
use crate::session::session::Session;
use crate::session::turn_context::TurnContext;
use crate::thread_spawn::ThreadSpawnRequest;
use crate::tools::context::ToolInvocation;
use crate::tools::context::ToolOutput;
use crate::tools::context::ToolPayload;
use crate::tools::context::boxed_tool_output;
use crate::tools::registry::CoreToolRuntime;
use crate::tools::registry::ToolExecutor;
use chrono::Local;
use chrono::Utc;
use codex_code_mode::CodeModeToolResult;
use codex_protocol::AgentPath;
use codex_protocol::ThreadId;
use codex_protocol::items::FunctionCallOutputItem;
use codex_protocol::items::TurnItem;
use codex_protocol::models::FunctionCallOutputBody;
use codex_protocol::models::FunctionCallOutputPayload;
use codex_protocol::models::ResponseInputItem;
use codex_protocol::protocol::Event;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::InterAgentCommunication;
use codex_protocol::protocol::WarningEvent;
use codex_protocol::turn_input::TurnStartOptions;
use codex_protocol::vellux_card::VELLUX_EVENT_NAME;
use codex_protocol::vellux_card::VELLUX_EVENT_NAMESPACE;
use codex_protocol::vellux_card::VelluxCard;
use codex_protocol::vellux_card::VelluxCardKind;
use codex_tools::JsonSchema;
use codex_tools::ResponsesApiTool;
use codex_tools::ToolName;
use codex_tools::ToolSpec;
use serde::Deserialize;
use serde_json::Value as JsonValue;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::BufReader;
use tokio::process::Command as TokioCommand;
use tokio_util::sync::CancellationToken;
use vellux_agents::BackgroundTaskKind;
use vellux_agents::CronJob;
use vellux_agents::CronJobStatus;
use vellux_agents::CronStore;
use vellux_agents::MainWorktreeScope;
use vellux_agents::TaskLifecycleState;
use vellux_agents::UnifiedTaskRegistry;
use vellux_agents::WorkflowItemState;
use vellux_agents::WorkflowOrchestrator;
use vellux_channels::ChannelBindingTable;
use vellux_channels::ChannelCapabilities;
use vellux_channels::DeliveryTracker;
use vellux_channels::InboundPeerEvent;
use vellux_channels::McpPromptDescriptor;
use vellux_channels::McpPromptRegistry;
use vellux_channels::PermissionBehavior;
use vellux_channels::PermissionDecisionOutcome;
use vellux_channels::PermissionRelayGuard;
use vellux_channels::RemotePermissionReply;
use vellux_channels::UdsInboxHandle;
use vellux_channels::UdsInboxStartConfig;
use vellux_channels::format_peer_listing;
use vellux_channels::list_local_peers;
use vellux_channels::parse_channel_notice;
use vellux_channels::resolve_peer_target;
use vellux_channels::resolve_sessions_dir;
use vellux_channels::send_uds_user_message_with_id;
use vellux_channels::start_uds_inbox;
use vellux_core::HookOutcomeDecision;
use vellux_core::HookRuntimeGuard;
use vellux_core::InputProvenance;
use vellux_core::VelluxHookEvent;
use vellux_core::atomic_write_bytes;
use vellux_core::is_governed_file;
use vellux_core::normalize_path_for_hash;
use vellux_core::sha256_hex;
use vellux_memory::MemoryCommitPipeline;
use vellux_memory::MemoryOp;
use vellux_memory::MemoryProposal;
use vellux_memory::detect_git_basis;
use vellux_memory::list_memory_topics;
use vellux_memory::read_memory_topic;
use vellux_rules::SkillContextMode;
use vellux_rules::expand_skill_invocation;
use vellux_rules::load_skill_file;
use vellux_tools::ContextBreakdown;
use vellux_tools::DEFAULT_SINGLE_TOOL_INLINE_BYTES;
use vellux_tools::FileCheckpointLog;
use vellux_tools::FileReadTracker;
use vellux_tools::GrepOptions;
use vellux_tools::GrepOutputMode;
use vellux_tools::MicrocompactPlanner;
use vellux_tools::PersistedOutputStore;
use vellux_tools::RewindPreviewStatus;
use vellux_tools::SharedTaskGraph;
use vellux_tools::WebFetchCache;
use vellux_tools::edit_file_structured;
use vellux_tools::ensure_within_sandbox;
use vellux_tools::glob_files;
use vellux_tools::grep_files_report;
use vellux_tools::read_file_tracked;
use vellux_tools::safe_web_fetch;
use vellux_tools::write_file_structured;

/// Thread-scoped runtime state stored inside `session.services.thread_extension_data`.
/// Persists across all turns of the thread.
pub struct VelluxToolsState {
    pub task_graph: Mutex<SharedTaskGraph>,
    pub bg_tasks: Mutex<UnifiedTaskRegistry>,
    pub read_tracker: Mutex<FileReadTracker>,
    pub checkpoints: Mutex<FileCheckpointLog>,
    pub webfetch_cache: Mutex<WebFetchCache>,
    pub worktree_scope: Mutex<MainWorktreeScope>,
    pub active_worktree_cwd: Mutex<Option<PathBuf>>,
    pub active_monitors: Mutex<BTreeMap<String, CancellationToken>>,
    pub cron_scheduler_token: Mutex<Option<CancellationToken>>,
    pub created_session_cron_dirs: Mutex<std::collections::BTreeSet<(PathBuf, PathBuf)>>,
    pub workflows: Mutex<BTreeMap<String, WorkflowOrchestrator>>,
    pub workflow_children: Mutex<BTreeMap<String, Vec<(String, ThreadId)>>>,
    pub persisted_outputs: Mutex<Option<PersistedOutputStore>>,
    pub microcompact: Mutex<MicrocompactPlanner>,
    pub hook_guard: Mutex<HookRuntimeGuard>,
    pub channel_bindings: Mutex<ChannelBindingTable>,
    pub channel_deliveries: Mutex<DeliveryTracker>,
    pub channel_listener_token: Mutex<Option<CancellationToken>>,
    pub permission_relay: Mutex<PermissionRelayGuard>,
    pub mcp_prompts: Mutex<McpPromptRegistry>,
}

impl VelluxToolsState {
    #[must_use]
    pub fn new_inner(thread_id: String) -> Self {
        Self {
            task_graph: Mutex::new(SharedTaskGraph::default()),
            bg_tasks: Mutex::new(UnifiedTaskRegistry::default()),
            read_tracker: Mutex::new(FileReadTracker::default()),
            checkpoints: Mutex::new(FileCheckpointLog::default()),
            webfetch_cache: Mutex::new(WebFetchCache::new(64, Duration::from_secs(300))),
            worktree_scope: Mutex::new(MainWorktreeScope::default()),
            active_worktree_cwd: Mutex::new(None),
            active_monitors: Mutex::new(BTreeMap::new()),
            cron_scheduler_token: Mutex::new(None),
            created_session_cron_dirs: Mutex::new(std::collections::BTreeSet::new()),
            workflows: Mutex::new(BTreeMap::new()),
            workflow_children: Mutex::new(BTreeMap::new()),
            persisted_outputs: Mutex::new(None),
            microcompact: Mutex::new(MicrocompactPlanner::default()),
            hook_guard: Mutex::new(HookRuntimeGuard::default()),
            channel_bindings: Mutex::new(ChannelBindingTable::new(thread_id)),
            channel_deliveries: Mutex::new(DeliveryTracker::new()),
            channel_listener_token: Mutex::new(None),
            permission_relay: Mutex::new(PermissionRelayGuard::new()),
            mcp_prompts: Mutex::new(McpPromptRegistry::default()),
        }
    }

    pub(crate) fn effective_cwd(&self, turn_cwd: &std::path::Path) -> PathBuf {
        self.active_worktree_cwd
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .unwrap_or_else(|| turn_cwd.to_path_buf())
    }

    pub(crate) fn for_session(session: &crate::session::session::Session) -> Arc<Self> {
        let tid = session.thread_id.to_string();
        session
            .services
            .thread_extension_data
            .get_or_init(|| Self::new_inner(tid))
    }

    pub(crate) fn for_invocation(invocation: &ToolInvocation) -> Arc<Self> {
        Self::for_session(&invocation.session)
    }

    /// Spills an oversized tool output to `<persisted-output>` on disk and returns the compact XML
    /// stub, or `None` if the output fits within the inline budget.
    pub(crate) fn maybe_spill_tool_output(
        &self,
        codex_home: &std::path::Path,
        cwd: &std::path::Path,
        tool_name: &str,
        origin_resource: &str,
        raw_output: &str,
    ) -> Option<String> {
        if raw_output.len() <= DEFAULT_SINGLE_TOOL_INLINE_BYTES {
            return None;
        }
        let mut guard = self.persisted_outputs.lock().ok()?;
        let store = guard.get_or_insert_with(|| {
            let spill_dir = project_runtime_dir(codex_home, cwd).join("persisted-outputs");
            PersistedOutputStore::new(spill_dir)
        });
        let attempt_id = uuid::Uuid::new_v4().to_string();
        let results = store.apply_batch_budget(
            cwd,
            &attempt_id,
            &InputProvenance::InteractiveUser,
            vec![(
                tool_name.to_string(),
                origin_resource.to_string(),
                raw_output.to_string(),
            )],
        );
        results.into_iter().next()
    }
}

struct JsonToolOutput {
    text: String,
    success: bool,
}

impl JsonToolOutput {
    fn ok(value: &JsonValue) -> Box<dyn ToolOutput> {
        boxed_tool_output(Self {
            text: serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".to_string()),
            success: true,
        })
    }

    fn text(text: String) -> Box<dyn ToolOutput> {
        boxed_tool_output(Self {
            text,
            success: true,
        })
    }
}

impl ToolOutput for JsonToolOutput {
    fn log_output(&self) -> String {
        self.text.clone()
    }

    fn success_for_logging(&self) -> bool {
        self.success
    }

    fn to_response_item(&self, call_id: &str, _payload: &ToolPayload) -> ResponseInputItem {
        let mut output = FunctionCallOutputPayload::from_text(self.text.clone());
        output.success = Some(self.success);
        ResponseInputItem::FunctionCallOutput {
            call_id: call_id.to_string(),
            output,
        }
    }

    fn code_mode_result(&self, _payload: &ToolPayload) -> CodeModeToolResult {
        let parsed = serde_json::from_str(&self.text)
            .unwrap_or_else(|_| JsonValue::String(self.text.clone()));
        CodeModeToolResult::from(parsed)
    }
}

fn extract_args<T: for<'de> Deserialize<'de>>(
    payload: ToolPayload,
    tool: &str,
) -> Result<T, FunctionCallError> {
    let arguments = match payload {
        ToolPayload::Function { arguments } => arguments,
        _ => {
            return Err(FunctionCallError::RespondToModel(format!(
                "{tool} received unsupported payload"
            )));
        }
    };
    serde_json::from_str(&arguments).map_err(|err| {
        FunctionCallError::RespondToModel(format!("invalid {tool} arguments: {err}"))
    })
}

fn project_runtime_dir(codex_home: &std::path::Path, cwd: &std::path::Path) -> PathBuf {
    let hash = sha256_hex(normalize_path_for_hash(cwd).as_bytes());
    codex_home.join("vellux-runtime").join(&hash[..16])
}

/// Declarative timeline visibility policy for every Vellux tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VelluxToolVisibility {
    /// Non-audited read-only or internal helper tool (including `SkillRun` and `McpPrompt`,
    /// whose underlying shell/subagent executions carry their own native visibility).
    Silent,
    /// State-changing tool whose committed facts (including partial commits on error)
    /// are emitted through `run_audited_tool` with cancellation protection after commit.
    Audited,
}

/// Compile-time declaration tying every Vellux tool handler to its visibility policy.
pub(crate) trait VelluxDeclaredTool: CoreToolRuntime {
    const VISIBILITY: VelluxToolVisibility;
}

/// Unified return value for audited Vellux tools separating model output from
/// factual user-visible timeline cards (supporting partial-commit cards on `Err`).
struct VelluxToolOutcome {
    result: Result<Box<dyn ToolOutput>, FunctionCallError>,
    card: Option<VelluxCard>,
}

impl VelluxToolOutcome {
    fn ok(value: &JsonValue, card: Option<VelluxCard>) -> Self {
        Self {
            result: Ok(JsonToolOutput::ok(value)),
            card,
        }
    }

    fn err(error: FunctionCallError, partial_card: Option<VelluxCard>) -> Self {
        Self {
            result: Err(error),
            card: partial_card,
        }
    }
}

/// Unified execution wrapper for all `Audited` Vellux tools:
/// - Rejects pre-cancelled invocations before side effects run;
/// - Emits the factual `VelluxCard` (including partial commits on `Err`) on the
///   originating session/turn while `finishes_on_cancellation()` shields post-commit emission.
fn run_audited_tool<F>(
    invocation: ToolInvocation,
    tool_label: &'static str,
    f: F,
) -> codex_tools::ToolExecutorFuture<'static>
where
    F: FnOnce(
            ToolInvocation,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = VelluxToolOutcome> + Send>>
        + Send
        + 'static,
{
    Box::pin(async move {
        if invocation.cancellation_token.is_cancelled() {
            return Err(FunctionCallError::RespondToModel(format!(
                "{tool_label} cancelled before execution."
            )));
        }
        let session = Arc::clone(&invocation.session);
        let turn = Arc::clone(&invocation.step_context.turn);
        let outcome = f(invocation).await;
        if let Some(card) = outcome.card {
            emit_vellux_card_turn_item(&session, &turn, card, /*is_steer*/ false).await;
        }
        outcome.result
    })
}

fn tool_card(label: impl AsRef<str>, body: impl AsRef<str>) -> VelluxCard {
    VelluxCard::new(VelluxCardKind::ToolActivity, label, body)
}

// ============================================================================
// Mutually Exclusive Shared Task Graph Tools (`tasks_mode = "cc_task_graph"`)
// ============================================================================

pub struct TaskCreateHandler;
pub struct TaskUpdateHandler;
pub struct TaskListHandler;
pub struct TaskGetHandler;

#[derive(Deserialize)]
struct TaskCreateArgs {
    subject: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    blocked_by: Vec<String>,
}

impl ToolExecutor<ToolInvocation> for TaskCreateHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("TaskCreate")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "TaskCreate".to_string(),
            description: "Creates a persistent task in the shared dependency task graph with optional `blocked_by` prerequisites.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("subject".to_string(), JsonSchema::string(Some("Short imperative task title".to_string()))),
                    ("description".to_string(), JsonSchema::string(Some("Detailed task instructions and acceptance criteria".to_string()))),
                    (
                        "blocked_by".to_string(),
                        JsonSchema::array(JsonSchema::string(Some("Upstream task ID".to_string())), Some("Upstream task IDs that must complete before this task can start".to_string())),
                    ),
                ]),
                Some(vec!["subject".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "TaskCreate", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let turn = invocation.step_context.turn.clone();
                let cwd = state.effective_cwd(turn.config.cwd.as_path());
                let args: TaskCreateArgs = match extract_args(invocation.payload, "TaskCreate") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let hook_decision = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &invocation.session,
                    turn.config.codex_home.as_path(),
                    &cwd,
                    VelluxHookEvent::TaskCreated,
                    "TaskCreate",
                    &args.subject,
                    json!({ "subject": args.subject, "description": args.description }),
                )
                .await;
                let hook_gate = match hook_decision {
                    HookOutcomeDecision::Block { reason }
                    | HookOutcomeDecision::Stop { reason } => Err(reason),
                    _ => Ok(()),
                };
                if invocation.cancellation_token.is_cancelled() {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(
                            "TaskCreate cancelled before task creation.".to_string(),
                        ),
                        None,
                    );
                }
                let created = {
                    let mut graph = match state.task_graph.lock() {
                        Ok(g) => g,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "task graph lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    match graph.create_task(args.subject, args.description, args.blocked_by, hook_gate)
                    {
                        Ok(c) => c,
                        Err(e) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(e.to_string()),
                                None,
                            );
                        }
                    }
                };
                let card = tool_card(format!("Task · created #{}", created.id), &created.subject);
                VelluxToolOutcome::ok(&json!(created), Some(card))
            })
        })
    }
}
impl CoreToolRuntime for TaskCreateHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for TaskCreateHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize)]
struct TaskUpdateArgs {
    task_id: String,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    add_blocked_by: Vec<String>,
}

impl ToolExecutor<ToolInvocation> for TaskUpdateHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("TaskUpdate")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "TaskUpdate".to_string(),
            description: "Updates a shared task's lifecycle state (`claim`, `complete`, `release`, `cancel`) or adds `add_blocked_by` dependencies.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("task_id".to_string(), JsonSchema::string(Some("Target task ID from TaskCreate or TaskList".to_string()))),
                    (
                        "action".to_string(),
                        JsonSchema::string_enum(
                            vec![
                                json!("claim"),
                                json!("complete"),
                                json!("release"),
                                json!("cancel"),
                            ],
                            Some("Lifecycle transition: `claim` to start, `complete` when done, `release` to unclaim, `cancel` to drop".to_string()),
                        ),
                    ),
                    ("owner".to_string(), JsonSchema::string(Some("Owner agent/session identifier (defaults to current session)".to_string()))),
                    (
                        "add_blocked_by".to_string(),
                        JsonSchema::array(JsonSchema::string(Some("Upstream task ID".to_string())), Some("Additional upstream task IDs that block this task".to_string())),
                    ),
                ]),
                Some(vec!["task_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "TaskUpdate", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let args: TaskUpdateArgs = match extract_args(invocation.payload, "TaskUpdate") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let mut added_deps: Vec<String> = Vec::new();
                if !args.add_blocked_by.is_empty() {
                    let mut graph = match state.task_graph.lock() {
                        Ok(g) => g,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "task graph lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    for dep in &args.add_blocked_by {
                        let already_present = graph
                            .get(&args.task_id)
                            .is_some_and(|t| t.blocked_by.contains(dep));
                        if let Err(e) = graph.add_dependency(&args.task_id, dep) {
                            let partial = (!added_deps.is_empty()).then(|| {
                                tool_card(
                                    format!("Task · partially updated #{}", args.task_id),
                                    format!(
                                        "added dependencies: {}; failed on `{dep}`: {e}",
                                        added_deps.join(", ")
                                    ),
                                )
                            });
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(e.to_string()),
                                partial,
                            );
                        }
                        if !already_present {
                            added_deps.push(dep.clone());
                        }
                    }
                }
                let partial_card = |err_msg: &str| {
                    (!added_deps.is_empty()).then(|| {
                        tool_card(
                            format!("Task · partially updated #{}", args.task_id),
                            format!(
                                "added dependencies: {}; action failed: {err_msg}",
                                added_deps.join(", ")
                            ),
                        )
                    })
                };
                let caller = args.owner.unwrap_or_else(|| "root".to_string());
                let mut unblocked = Vec::new();
                let mut action_changed = false;
                if let Some(action) = args.action.as_deref() {
                    match action {
                        "claim" => {
                            let res = state
                                .task_graph
                                .lock()
                                .map_err(|_| "task graph lock poisoned".to_string())
                                .and_then(|mut g| {
                                    g.claim_task(&args.task_id, caller)
                                        .map(|_| ())
                                        .map_err(|e| e.to_string())
                                });
                            if let Err(e) = res {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(e.clone()),
                                    partial_card(&e),
                                );
                            }
                            action_changed = true;
                        }
                        "complete" => {
                            struct CompletionTicketRollback<'a> {
                                graph: &'a Mutex<SharedTaskGraph>,
                                ticket: Option<vellux_tools::CompletionGateTicket>,
                            }
                            impl Drop for CompletionTicketRollback<'_> {
                                fn drop(&mut self) {
                                    if let Some(ticket) = self.ticket.take()
                                        && let Ok(mut g) = self.graph.lock()
                                    {
                                        let _ = g.finalize_completion(
                                            &ticket,
                                            Err("TaskUpdate cancelled".to_string()),
                                        );
                                    }
                                }
                            }
                            let ticket = match state
                                .task_graph
                                .lock()
                                .map_err(|_| "task graph lock poisoned".to_string())
                                .and_then(|mut g| {
                                    g.submit_for_completion(&args.task_id, &caller)
                                        .map_err(|e| e.to_string())
                                }) {
                                Ok(t) => t,
                                Err(e) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(e.clone()),
                                        partial_card(&e),
                                    );
                                }
                            };
                            let mut ticket_guard = CompletionTicketRollback {
                                graph: &state.task_graph,
                                ticket: Some(ticket),
                            };
                            let turn = invocation.step_context.turn.clone();
                            let cwd = state.effective_cwd(turn.config.cwd.as_path());
                            let hook_decision = tokio::select! {
                                biased;
                                _ = invocation.cancellation_token.cancelled() => {
                                    drop(ticket_guard);
                                    let msg = "TaskUpdate cancelled while awaiting TaskCompleted hook".to_string();
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(msg.clone()),
                                        partial_card(&msg),
                                    );
                                }
                                dec = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                                    &invocation.session,
                                    turn.config.codex_home.as_path(),
                                    &cwd,
                                    VelluxHookEvent::TaskCompleted,
                                    "TaskUpdate",
                                    &args.task_id,
                                    json!({ "task_id": args.task_id, "owner": caller }),
                                ) => dec,
                            };
                            if invocation.cancellation_token.is_cancelled() {
                                drop(ticket_guard);
                                let msg = "TaskUpdate cancelled before finalizing completion".to_string();
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(msg.clone()),
                                    partial_card(&msg),
                                );
                            }
                            let gate_res = match hook_decision {
                                HookOutcomeDecision::Block { reason }
                                | HookOutcomeDecision::Stop { reason } => Err(reason),
                                _ => Ok(()),
                            };
                            let ticket = ticket_guard
                                .ticket
                                .take()
                                .unwrap_or_else(|| unreachable!("ticket guard still holds ticket"));
                            let res = state
                                .task_graph
                                .lock()
                                .map_err(|_| "task graph lock poisoned".to_string())
                                .and_then(|mut g| {
                                    g.finalize_completion(&ticket, gate_res)
                                        .map_err(|e| e.to_string())
                                });
                            match res {
                                Ok(u) => {
                                    unblocked = u;
                                    action_changed = true;
                                }
                                Err(e) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(e.clone()),
                                        partial_card(&e),
                                    );
                                }
                            }
                        }
                        "release" => {
                            let res = state
                                .task_graph
                                .lock()
                                .map_err(|_| "task graph lock poisoned".to_string())
                                .and_then(|mut g| {
                                    let had_owner = g
                                        .get(&args.task_id)
                                        .is_some_and(|t| t.owner.is_some());
                                    g.release_owner(&args.task_id)
                                        .map(|_| had_owner)
                                        .map_err(|e| e.to_string())
                                });
                            match res {
                                Ok(changed) => action_changed = changed,
                                Err(e) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(e.clone()),
                                        partial_card(&e),
                                    );
                                }
                            }
                        }
                        "cancel" => {
                            let res = state
                                .task_graph
                                .lock()
                                .map_err(|_| "task graph lock poisoned".to_string())
                                .and_then(|mut g| {
                                    g.cancel_task(&args.task_id)
                                        .map(|_| ())
                                        .map_err(|e| e.to_string())
                                });
                            if let Err(e) = res {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(e.clone()),
                                    partial_card(&e),
                                );
                            }
                            action_changed = true;
                        }
                        other => {
                            let msg = format!("unsupported TaskUpdate action `{other}`");
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(msg.clone()),
                                partial_card(&msg),
                            );
                        }
                    }
                }
                let task = match state.task_graph.lock() {
                    Ok(graph) => match graph.get(&args.task_id).cloned() {
                        Some(t) => t,
                        None => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel("task not found".to_string()),
                                partial_card("task not found"),
                            );
                        }
                    },
                    Err(_) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(
                                "task graph lock poisoned".to_string(),
                            ),
                            partial_card("task graph lock poisoned"),
                        );
                    }
                };
                let card = (!added_deps.is_empty() || action_changed).then(|| {
                    tool_card(
                        format!("Task · #{} → {:?}", task.id, task.status),
                        &task.subject,
                    )
                });
                VelluxToolOutcome::ok(
                    &json!({
                        "task": task,
                        "newly_unblocked": unblocked,
                    }),
                    card,
                )
            })
        })
    }
}
impl CoreToolRuntime for TaskUpdateHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for TaskUpdateHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

impl ToolExecutor<ToolInvocation> for TaskListHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("TaskList")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "TaskList".to_string(),
            description: "Lists all tasks in the shared dependency task graph.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(BTreeMap::new(), None, Some(false.into())),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let graph = state
                .task_graph
                .lock()
                .map_err(|_| FunctionCallError::RespondToModel("task graph lock poisoned".to_string()))?;
            let list: Vec<_> = graph.list().into_iter().cloned().collect();
            Ok(JsonToolOutput::ok(&json!({ "tasks": list })))
        })
    }
}
impl CoreToolRuntime for TaskListHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct TaskGetArgs {
    task_id: String,
}

impl ToolExecutor<ToolInvocation> for TaskGetHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("TaskGet")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "TaskGet".to_string(),
            description: "Returns full details, status, owner, and dependency edges for one task in the shared task graph.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([("task_id".to_string(), JsonSchema::string(Some("Task ID returned by TaskCreate or TaskList".to_string())))]),
                Some(vec!["task_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let args: TaskGetArgs = extract_args(invocation.payload, "TaskGet")?;
            let graph = state
                .task_graph
                .lock()
                .map_err(|_| FunctionCallError::RespondToModel("task graph lock poisoned".to_string()))?;
            let task = graph
                .get(&args.task_id)
                .cloned()
                .ok_or_else(|| FunctionCallError::RespondToModel(format!("task `{}` not found", args.task_id)))?;
            Ok(JsonToolOutput::ok(&json!(task)))
        })
    }
}
impl CoreToolRuntime for TaskGetHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

// ============================================================================
// Structured File & Web Tools (`Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch`)
// ============================================================================

pub struct ReadToolHandler;
pub struct EditToolHandler;
pub struct WriteToolHandler;
pub struct GrepToolHandler;
pub struct GlobToolHandler;
pub struct WebFetchToolHandler;

#[derive(Deserialize)]
struct ReadArgs {
    file_path: String,
    #[serde(default = "default_one")]
    offset: usize,
    #[serde(default = "default_read_limit")]
    limit: usize,
}
const fn default_one() -> usize {
    1
}
const fn default_read_limit() -> usize {
    200
}

impl ToolExecutor<ToolInvocation> for ReadToolHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("Read")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "Read".to_string(),
            description: "Reads a text file or Jupyter `.ipynb` notebook inside the workspace and records read state used by `Edit`/`Write`. Supports `offset`/`limit` line pagination; oversized results spill to `<persisted-output>` readable via `ReadPersistedOutput`.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("file_path".to_string(), JsonSchema::string(Some("Path relative to workspace or absolute path inside the workspace".to_string()))),
                    ("offset".to_string(), JsonSchema::number(Some("1-based start line".to_string()))),
                    ("limit".to_string(), JsonSchema::number(Some("Maximum number of lines to read".to_string()))),
                ]),
                Some(vec!["file_path".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let cwd = state.effective_cwd(invocation.step_context.turn.config.cwd.as_path());
            let args: ReadArgs = extract_args(invocation.payload, "Read")?;
            let target = resolve_path(&cwd, &args.file_path);
            let mut tracker = state
                .read_tracker
                .lock()
                .map_err(|_| FunctionCallError::RespondToModel("read tracker lock poisoned".to_string()))?;
            let slice = read_file_tracked(&cwd, &target, args.offset, args.limit, 65_536, 1, Some(&mut tracker))
                .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            Ok(JsonToolOutput::text(slice.content))
        })
    }
}
impl CoreToolRuntime for ReadToolHandler {}

#[derive(Deserialize)]
struct EditArgs {
    file_path: String,
    old_string: String,
    new_string: String,
    #[serde(default)]
    replace_all: bool,
}

impl ToolExecutor<ToolInvocation> for EditToolHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("Edit")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "Edit".to_string(),
            description: "Performs an exact string replacement on a previously `Read` workspace file with staleness checks and automatic `/rewind` checkpoint recording. Requires `old_string` to match uniquely unless `replace_all` is `true`.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("file_path".to_string(), JsonSchema::string(Some("Workspace file path previously read via `Read`".to_string()))),
                    ("old_string".to_string(), JsonSchema::string(Some("Exact existing text to replace (including whitespace/indentation)".to_string()))),
                    ("new_string".to_string(), JsonSchema::string(Some("Replacement text (must differ from `old_string`)".to_string()))),
                    ("replace_all".to_string(), JsonSchema::boolean(Some("Replace every occurrence of `old_string` instead of requiring a unique match (default false)".to_string()))),
                ]),
                Some(vec!["file_path".to_string(), "old_string".to_string(), "new_string".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "Edit", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let cwd = state.effective_cwd(invocation.step_context.turn.config.cwd.as_path());
                let turn_id = invocation.step_context.turn.sub_id.clone();
                let args: EditArgs = match extract_args(invocation.payload, "Edit") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let target = resolve_path(&cwd, &args.file_path);
                let res = {
                    let mut tracker = match state.read_tracker.lock() {
                        Ok(t) => t,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "read tracker lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    let mut checkpoints = match state.checkpoints.lock() {
                        Ok(c) => c,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "checkpoints lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    match edit_file_structured(
                        &cwd,
                        &target,
                        &args.old_string,
                        &args.new_string,
                        args.replace_all,
                        true,
                        &[],
                        &turn_id,
                        "root",
                        1,
                        &mut tracker,
                        &mut checkpoints,
                    ) {
                        Ok(res) => res,
                        Err(e) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(e.to_string()),
                                None,
                            );
                        }
                    }
                };
                // Emit factual card immediately after atomic write commits so a slow
                // post-commit FileChanged hook cannot cause card loss on forced turn abort.
                let card = tool_card(
                    format!("Edit · {}", args.file_path),
                    format!("{} replacement(s)", res.replacements),
                );
                emit_vellux_card_turn_item(
                    &invocation.session,
                    &invocation.step_context.turn,
                    card,
                    /*is_steer*/ false,
                )
                .await;
                let _ = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &invocation.session,
                    invocation.step_context.turn.config.codex_home.as_path(),
                    &cwd,
                    VelluxHookEvent::FileChanged,
                    "Edit",
                    &args.file_path,
                    json!({ "file_path": target, "tool": "Edit" }),
                )
                .await;
                VelluxToolOutcome::ok(&json!(res), None)
            })
        })
    }
}
impl CoreToolRuntime for EditToolHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for EditToolHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize)]
struct WriteArgs {
    file_path: String,
    content: String,
}

impl ToolExecutor<ToolInvocation> for WriteToolHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("Write")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "Write".to_string(),
            description: "Creates a new workspace file or atomically overwrites an existing file (requiring prior `Read` on existing files) while recording a `/rewind` checkpoint.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("file_path".to_string(), JsonSchema::string(Some("Target workspace file path (parent directories created if needed)".to_string()))),
                    ("content".to_string(), JsonSchema::string(Some("Complete UTF-8 file contents to write".to_string()))),
                ]),
                Some(vec!["file_path".to_string(), "content".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "Write", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let cwd = state.effective_cwd(invocation.step_context.turn.config.cwd.as_path());
                let turn_id = invocation.step_context.turn.sub_id.clone();
                let args: WriteArgs = match extract_args(invocation.payload, "Write") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let target = resolve_path(&cwd, &args.file_path);
                let existed_before = target.exists();
                let res = {
                    let mut tracker = match state.read_tracker.lock() {
                        Ok(t) => t,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "read tracker lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    let mut checkpoints = match state.checkpoints.lock() {
                        Ok(c) => c,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "checkpoints lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    match write_file_structured(
                        &cwd,
                        &target,
                        &args.content,
                        true,
                        &[],
                        &turn_id,
                        "root",
                        1,
                        &mut tracker,
                        &mut checkpoints,
                    ) {
                        Ok(res) => res,
                        Err(e) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(e.to_string()),
                                None,
                            );
                        }
                    }
                };
                let action = if existed_before { "overwrote" } else { "created" };
                let card = tool_card(
                    format!("Write · {action} {}", args.file_path),
                    format!("{} bytes", args.content.len()),
                );
                emit_vellux_card_turn_item(
                    &invocation.session,
                    &invocation.step_context.turn,
                    card,
                    /*is_steer*/ false,
                )
                .await;
                let _ = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &invocation.session,
                    invocation.step_context.turn.config.codex_home.as_path(),
                    &cwd,
                    VelluxHookEvent::FileChanged,
                    "Write",
                    &args.file_path,
                    json!({ "file_path": target, "tool": "Write" }),
                )
                .await;
                VelluxToolOutcome::ok(&json!(res), None)
            })
        })
    }
}
impl CoreToolRuntime for WriteToolHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for WriteToolHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize)]
struct GrepArgs {
    pattern: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    glob: Option<String>,
    #[serde(default)]
    output_mode: Option<GrepOutputMode>,
    #[serde(default)]
    case_insensitive: bool,
    #[serde(default)]
    context_before: usize,
    #[serde(default)]
    context_after: usize,
    #[serde(default)]
    multiline: bool,
    #[serde(default)]
    offset: usize,
    #[serde(default)]
    head_limit: Option<usize>,
}

impl ToolExecutor<ToolInvocation> for GrepToolHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("Grep")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "Grep".to_string(),
            description: "Searches workspace files by regex, supporting `output_mode` (`files_with_matches`, `content`, `count`), context lines, and `head_limit`/`offset` pagination.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("pattern".to_string(), JsonSchema::string(Some("Regular expression pattern to search for".to_string()))),
                    ("path".to_string(), JsonSchema::string(Some("Optional file or subdirectory inside workspace to restrict search".to_string()))),
                    ("glob".to_string(), JsonSchema::string(Some("Optional glob filter on filenames (e.g. \"*.rs\", \"*.ts\")".to_string()))),
                    (
                        "output_mode".to_string(),
                        JsonSchema::string_enum(
                            vec![json!("content"), json!("files_with_matches"), json!("count")],
                            Some("Result format: `files_with_matches` (paths only), `content` (matching lines), or `count` (per-file counts)".to_string()),
                        ),
                    ),
                    ("case_insensitive".to_string(), JsonSchema::boolean(Some("Perform case-insensitive regex matching (default false)".to_string()))),
                    ("context_before".to_string(), JsonSchema::number(Some("Number of lines to include before each match in `content` mode".to_string()))),
                    ("context_after".to_string(), JsonSchema::number(Some("Number of lines to include after each match in `content` mode".to_string()))),
                    ("multiline".to_string(), JsonSchema::boolean(Some("Allow `.` to match newlines and patterns to span multiple lines (default false)".to_string()))),
                    ("offset".to_string(), JsonSchema::number(Some("Skip the first N matching entries for pagination".to_string()))),
                    ("head_limit".to_string(), JsonSchema::number(Some("Maximum number of matching entries to return".to_string()))),
                ]),
                Some(vec!["pattern".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let cwd = state.effective_cwd(invocation.step_context.turn.config.cwd.as_path());
            let args: GrepArgs = extract_args(invocation.payload, "Grep")?;
            let search_dir = args
                .path
                .as_deref()
                .map_or_else(|| cwd.clone(), |p| resolve_path(&cwd, p));
            let opts = GrepOptions {
                case_insensitive: args.case_insensitive,
                include_glob: args.glob,
                output_mode: args.output_mode.unwrap_or_default(),
                context_before: args.context_before,
                context_after: args.context_after,
                multiline: args.multiline,
                offset: args.offset,
                max_matches: args.head_limit.unwrap_or(200),
            };
            let report = grep_files_report(&cwd, &search_dir, &args.pattern, &opts)
                .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            Ok(JsonToolOutput::ok(&json!(report)))
        })
    }
}
impl CoreToolRuntime for GrepToolHandler {}

#[derive(Deserialize)]
struct GlobArgs {
    pattern: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default = "default_glob_limit")]
    max_results: usize,
}
const fn default_glob_limit() -> usize {
    200
}

impl ToolExecutor<ToolInvocation> for GlobToolHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("Glob")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "Glob".to_string(),
            description: "Finds workspace files matching a glob pattern (e.g. `**/*.rs`, `src/**/*.tsx`), sorted by modification time (newest first).".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("pattern".to_string(), JsonSchema::string(Some("Glob pattern to match file paths against".to_string()))),
                    ("path".to_string(), JsonSchema::string(Some("Optional subdirectory inside workspace to search from".to_string()))),
                    ("max_results".to_string(), JsonSchema::number(Some("Maximum number of file paths to return".to_string()))),
                ]),
                Some(vec!["pattern".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let cwd = state.effective_cwd(invocation.step_context.turn.config.cwd.as_path());
            let args: GlobArgs = extract_args(invocation.payload, "Glob")?;
            let search_dir = args
                .path
                .as_deref()
                .map_or_else(|| cwd.clone(), |p| resolve_path(&cwd, p));
            let res = glob_files(&cwd, &search_dir, &args.pattern, args.max_results)
                .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            Ok(JsonToolOutput::ok(&json!(res)))
        })
    }
}
impl CoreToolRuntime for GlobToolHandler {}

#[derive(Deserialize)]
struct WebFetchArgs {
    url: String,
    #[serde(default = "default_fetch_bytes")]
    max_bytes: usize,
}
const fn default_fetch_bytes() -> usize {
    65_536
}

impl ToolExecutor<ToolInvocation> for WebFetchToolHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("WebFetch")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "WebFetch".to_string(),
            description: "Fetches a public HTTP/HTTPS URL with per-hop SSRF DNS pinning, converts HTML to Markdown, and caches responses for 5 minutes.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("url".to_string(), JsonSchema::string(Some("Fully qualified public http:// or https:// URL to fetch".to_string()))),
                    ("max_bytes".to_string(), JsonSchema::number(Some("Optional maximum response size in bytes".to_string()))),
                ]),
                Some(vec!["url".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let args: WebFetchArgs = extract_args(invocation.payload, "WebFetch")?;
            if let Ok(cache) = state.webfetch_cache.lock()
                && let Some(hit) = cache.get(&args.url)
            {
                return Ok(JsonToolOutput::ok(&json!({
                    "final_url": hit.final_url,
                    "status": hit.status,
                    "cached": true,
                    "truncated": hit.truncated,
                    "body": hit.body,
                })));
            }
            let resp = safe_web_fetch(
                &args.url,
                args.max_bytes,
                Duration::from_secs(20),
                CancellationToken::new(),
            )
            .await
            .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            if let Ok(mut cache) = state.webfetch_cache.lock() {
                cache.insert(args.url, resp.clone());
            }
            Ok(JsonToolOutput::ok(&json!({
                "final_url": resp.final_url,
                "status": resp.status,
                "cached": false,
                "truncated": resp.truncated,
                "body": resp.body,
            })))
        })
    }
}
impl CoreToolRuntime for WebFetchToolHandler {}

// ============================================================================
// Background Task, Monitor, Cron & Worktree Tools
// ============================================================================

pub struct TaskOutputHandler;
pub struct TaskStopHandler;
pub struct MonitorHandler;
pub struct CronCreateHandler;
pub struct CronListHandler;
pub struct CronDeleteHandler;
pub struct EnterWorktreeHandler;
pub struct ExitWorktreeHandler;

#[derive(Deserialize)]
struct TaskOutputArgs {
    task_id: String,
    #[serde(default)]
    offset: usize,
}

impl ToolExecutor<ToolInvocation> for TaskOutputHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("TaskOutput")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "TaskOutput".to_string(),
            description: "Reads bounded incremental or final stdout/stderr pages (up to 32 KiB per call) from a managed background task (such as a `Monitor`) starting at `offset` bytes. Pass `next_offset` from the prior call to tail incrementally; repeat while `has_more` is true.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("task_id".to_string(), JsonSchema::string(Some("Background task ID returned by Monitor or `<task-notification>`".to_string()))),
                    ("offset".to_string(), JsonSchema::number(Some("Absolute byte offset to start reading from (default 0)".to_string()))),
                ]),
                Some(vec!["task_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        const MAX_TASK_OUTPUT_PAGE_BYTES: usize = 32 * 1024;
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let args: TaskOutputArgs = extract_args(invocation.payload, "TaskOutput")?;
            let reg = state
                .bg_tasks
                .lock()
                .map_err(|_| FunctionCallError::RespondToModel("bg tasks lock poisoned".to_string()))?;
            let chunk = reg
                .read_output_bounded(&args.task_id, args.offset, MAX_TASK_OUTPUT_PAGE_BYTES)
                .ok_or_else(|| FunctionCallError::RespondToModel(format!("background task `{}` not found", args.task_id)))?;
            Ok(JsonToolOutput::ok(&json!({
                "task_id": chunk.task_id,
                "state": chunk.state,
                "start_offset": chunk.start_offset,
                "next_offset": chunk.next_offset,
                "output_truncated": chunk.output_truncated,
                "has_more": chunk.has_more,
                "content": chunk.content,
            })))
        })
    }
}
impl CoreToolRuntime for TaskOutputHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

pub(crate) async fn deliver_background_notification(
    session: &Arc<Session>,
    source_name: &str,
    xml_body: String,
    card: Option<VelluxCard>,
) {
    deliver_background_notification_inner(session, source_name, xml_body, card, None, None, None)
        .await;
}

async fn deliver_background_notification_with_cwd(
    session: &Arc<Session>,
    source_name: &str,
    xml_body: String,
    card: Option<VelluxCard>,
    hook_cwd: PathBuf,
) {
    deliver_background_notification_inner(
        session,
        source_name,
        xml_body,
        card,
        None,
        None,
        Some(hook_cwd),
    )
    .await;
}

async fn deliver_channel_background_notification(
    session: &Arc<Session>,
    xml_body: String,
    card: VelluxCard,
    epoch: vellux_core::ChannelBindingEpoch,
    delivery_id: String,
) {
    deliver_background_notification_inner(
        session,
        "vellux_channel",
        xml_body,
        Some(card),
        Some(epoch),
        Some(delivery_id),
        None,
    )
    .await;
}

pub(crate) fn is_channel_binding_epoch_still_valid(
    session: &Session,
    epoch: &vellux_core::ChannelBindingEpoch,
) -> bool {
    let state = VelluxToolsState::for_session(session);
    state
        .channel_bindings
        .lock()
        .ok()
        .is_some_and(|bindings| bindings.validate_epoch(epoch, true).is_ok())
}

pub(crate) fn release_channel_stale_reservation(
    session: &Session,
    delivery_id: &str,
    reason: &str,
) {
    let state = VelluxToolsState::for_session(session);
    if let Ok(mut deliveries) = state.channel_deliveries.lock() {
        deliveries.release_stale_reservation(delivery_id, reason);
    }
}

pub(crate) fn mark_channel_delivery_consumed(session: &Session, delivery_id: &str, turn_id: &str) {
    let state = VelluxToolsState::for_session(session);
    if let Ok(mut deliveries) = state.channel_deliveries.lock() {
        deliveries.mark_recorded_in_turn(delivery_id, turn_id);
    }
}

async fn emit_deferred_queued_warning(session: &Session, sub_id: String, label: &str, reason: &str) {
    // Emit a compact single-line status warning without duplicating the full message body
    // so live chat does not show duplicate full cards once the message is later consumed.
    session
        .send_event_raw(Event {
            id: sub_id,
            msg: EventMsg::Warning(WarningEvent {
                message: format!("Vellux queued notification ({label}): {reason}"),
            }),
        })
        .await;
}

/// Emits a compact one-line queued notice for any unnotified Vellux mailbox notifications
/// remaining in the mailbox when the session is interrupted or idle without auto-waking.
pub(crate) fn notify_deferred_queued_mail_if_needed(
    session: &Arc<Session>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
    Box::pin(async move {
        let deferred_reason =
            if session.is_interrupted() && !session.has_outstanding_durable_sleep() {
                Some("queued while interrupted (send a prompt to process)")
            } else if session.input_queue.has_pending_mailbox_items()
                && session.active_turn.lock().await.is_none()
            {
                Some("queued (not started automatically; send a prompt to process)")
            } else {
                None
            };
        let Some(reason) = deferred_reason else {
            return;
        };
        let unnotified = session.input_queue.take_unnotified_vellux_mailbox_cards();
        for (card, epoch) in unnotified {
            if let Some(ref ep) = epoch
                && !is_channel_binding_epoch_still_valid(session, ep)
            {
                continue;
            }
            let sub_id = format!("vellux-q-{}", &uuid::Uuid::new_v4().to_string()[..8]);
            emit_deferred_queued_warning(session, sub_id, &card.label, reason).await;
        }
    })
}

async fn deliver_background_notification_inner(
    session: &Arc<Session>,
    source_name: &str,
    xml_body: String,
    card: Option<VelluxCard>,
    channel_epoch: Option<vellux_core::ChannelBindingEpoch>,
    channel_delivery_id: Option<String>,
    hook_cwd_override: Option<PathBuf>,
) {
    if let Some(ref epoch) = channel_epoch
        && !is_channel_binding_epoch_still_valid(session, epoch)
    {
        if let Some(ref delivery_id) = channel_delivery_id {
            release_channel_stale_reservation(
                session,
                delivery_id,
                "channel binding epoch expired before enqueue",
            );
        }
        return;
    }
    let author = AgentPath::root()
        .join(source_name)
        .unwrap_or_else(|_| AgentPath::root());
    let hook_xml = xml_body.clone();
    let comm = InterAgentCommunication::new(
        author,
        AgentPath::root(),
        Vec::new(),
        xml_body,
        true,
    );
    let mut pending = crate::PendingAgentMessage::from(comm);
    if let Some(card) = card {
        pending = pending.with_vellux_card(card);
    }
    if let Some(epoch) = channel_epoch {
        pending = pending.with_channel_binding_epoch(epoch);
    }
    if let Some(delivery_id) = channel_delivery_id {
        pending = pending.with_channel_delivery_id(delivery_id);
    }
    let sub_id = format!("vellux-bg-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    // Enqueue immediately BEFORE spawning the fire-and-forget Notification hook so
    // session shutdown never misses an already-received message while a hook runs.
    crate::session::handlers::inter_agent_communication(
        session,
        sub_id,
        pending,
        TurnStartOptions::default(),
    )
    .await;
    notify_deferred_queued_mail_if_needed(session).await;
    if source_name != "vellux_hook" {
        let hook_session = Arc::clone(session);
        let hook_source = source_name.to_string();
        tokio::spawn(async move {
            let cfg = hook_session.get_config().await;
            if cfg.vellux.uses_hooks() {
                let hook_cwd = hook_cwd_override.unwrap_or_else(|| cfg.cwd.to_path_buf());
                let _ = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &hook_session,
                    cfg.codex_home.as_path(),
                    hook_cwd.as_path(),
                    VelluxHookEvent::Notification,
                    &hook_source,
                    &hook_source,
                    json!({ "source": hook_source, "body": hook_xml }),
                )
                .await;
            }
        });
    }
}

fn is_worktree_trusted(
    config: &crate::config::Config,
    effective_cwd: &std::path::Path,
    worktree_root: &std::path::Path,
) -> bool {
    let Ok(toml) = crate::config::deserialize_config_toml_with_base(
        config.config_layer_stack.effective_config(),
        config.codex_home.as_path(),
    ) else {
        return false;
    };
    let canonical_cwd = dunce::canonicalize(effective_cwd).ok();
    let canonical_wt = canonical_cwd
        .as_deref()
        .map(vellux_memory::resolve_project_memory_root);
    let repo_root =
        codex_git_utils::repository_identity(canonical_wt.as_deref().unwrap_or(worktree_root))
            .map(|id| id.primary_root.to_path_buf());
    let project = toml
        .get_active_project(effective_cwd, canonical_cwd.as_deref())
        .or_else(|| toml.get_active_project(worktree_root, canonical_wt.as_deref()))
        .or_else(|| {
            repo_root
                .as_deref()
                .and_then(|root| toml.get_active_project(root, None))
        });
    !project.is_some_and(|project| project.is_untrusted())
}

fn cron_claim_policy(
    config: &crate::config::Config,
    effective_cwd: &std::path::Path,
    worktree_root: &std::path::Path,
) -> (bool, bool) {
    let repo_trusted = is_worktree_trusted(config, effective_cwd, worktree_root);
    let allow_durable = !config.ephemeral;
    (repo_trusted, allow_durable)
}

fn verify_linked_worktree_identity(
    current_git_root: &std::path::Path,
    target_path: &std::path::Path,
) -> Result<PathBuf, String> {
    let canon_current = dunce::canonicalize(current_git_root)
        .map_err(|e| format!("failed to canonicalize current git root: {e}"))?;
    let canon_target = dunce::canonicalize(target_path)
        .map_err(|e| format!("failed to canonicalize target path `{}`: {e}", target_path.display()))?;
    if canon_current == canon_target {
        return Err(
            "EnterWorktree target path must be distinct from the current repository checkout"
                .to_string(),
        );
    }
    let current_id = codex_git_utils::repository_identity(&canon_current).ok_or_else(|| {
        "failed to resolve verified git repository identity for current workspace".to_string()
    })?;
    let target_id = codex_git_utils::repository_identity(&canon_target).ok_or_else(|| {
        format!(
            "target path `{}` is not a valid git worktree checkout",
            canon_target.display()
        )
    })?;
    if target_id.common_dir != current_id.common_dir {
        return Err(format!(
            "target path `{}` belongs to a different git repository",
            canon_target.display()
        ));
    }
    if !target_id.relative_cwd.as_os_str().is_empty() {
        return Err(format!(
            "target path `{}` is a subdirectory, not a git worktree root",
            canon_target.display()
        ));
    }
    Ok(canon_target)
}

pub(crate) fn maybe_resume_durable_cron(
    session: &Arc<Session>,
    config: &crate::config::Config,
    cwd: &std::path::Path,
) {
    if session.shutting_down.is_cancelled()
        || config.ephemeral
        || !config.vellux.uses_automation_tools()
    {
        return;
    }
    let state = VelluxToolsState::for_session(session);
    let effective_cwd = state.effective_cwd(cwd);
    let wt_root = vellux_memory::resolve_project_memory_root(&effective_cwd);
    if !is_worktree_trusted(config, &effective_cwd, &wt_root) {
        return;
    }
    let runtime_dir = project_runtime_dir(config.codex_home.as_path(), &wt_root);
    let store = CronStore::new(&wt_root, &runtime_dir);
    if store.has_active_durable_jobs().unwrap_or(false) {
        ensure_cron_scheduler_running(&state, session);
    }
}

/// Immediately cancels the background cron polling loop before shutdown drains in-flight turns,
/// preventing durable one-shot jobs from being claimed while the session can no longer run turns.
pub(crate) fn stop_cron_scheduler(session: &Session) {
    let state = VelluxToolsState::for_session(session);
    if let Ok(mut token_guard) = state.cron_scheduler_token.lock()
        && let Some(token) = token_guard.take()
    {
        token.cancel();
    }
}

fn ensure_cron_scheduler_running(state: &Arc<VelluxToolsState>, session: &Arc<Session>) {
    if session.shutting_down.is_cancelled() {
        return;
    }
    let Ok(mut guard) = state.cron_scheduler_token.lock() else {
        return;
    };
    if guard.is_some() {
        return;
    }
    let cancel = CancellationToken::new();
    *guard = Some(cancel.clone());
    drop(guard);

    let weak_session = Arc::downgrade(session);
    let session_id = session.thread_id.to_string();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(15));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    let Some(live_session) = weak_session.upgrade() else {
                        break;
                    };
                    if live_session.shutting_down.is_cancelled() || cancel.is_cancelled() {
                        break;
                    }
                    let live_cfg = live_session.get_config().await;
                    if !live_cfg.vellux.uses_automation_tools() {
                        continue;
                    }
                    let live_cwd = live_session.current_cwd().await;
                    let live_state = VelluxToolsState::for_session(&live_session);
                    let effective_cwd = live_state.effective_cwd(live_cwd.as_path());
                    let wt_root = vellux_memory::resolve_project_memory_root(&effective_cwd);
                    let runtime_dir = project_runtime_dir(live_cfg.codex_home.as_path(), &wt_root);
                    let (repo_trusted, allow_durable) =
                        cron_claim_policy(&live_cfg, &effective_cwd, &wt_root);
                    if live_session.shutting_down.is_cancelled() || cancel.is_cancelled() {
                        break;
                    }
                    let store = CronStore::new(&wt_root, &runtime_dir);
                    if let Ok(claimed) = store.claim_due_occurrences_for_session_if(
                        Utc::now(),
                        repo_trusted,
                        Some(&session_id),
                        allow_durable,
                        || live_session.shutting_down.is_cancelled() || cancel.is_cancelled(),
                    ) {
                        for occ in claimed {
                            let xml = format!(
                                "<task-notification>\n  <task-id>{}</task-id>\n  <delivery-id>{}-min-{}</delivery-id>\n  <status>completed</status>\n  <summary>Scheduled cron occurrence due</summary>\n  <result>{}</result>\n</task-notification>",
                                occ.job_id, occ.job_id, occ.occurrence_minute, occ.prompt
                            );
                            let card = VelluxCard::new(
                                VelluxCardKind::CronTriggered,
                                &occ.job_id,
                                &occ.prompt,
                            );
                            deliver_background_notification_with_cwd(
                                &live_session,
                                "vellux_cron",
                                xml,
                                Some(card),
                                effective_cwd.clone(),
                            )
                            .await;
                        }
                    }
                }
            }
        }
    });
}

#[derive(Deserialize)]
struct TaskStopArgs {
    task_id: String,
}

impl ToolExecutor<ToolInvocation> for TaskStopHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("TaskStop")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "TaskStop".to_string(),
            description: "Gracefully terminates a running background task or live `Monitor` and stops future `<task-notification>` events from it.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([("task_id".to_string(), JsonSchema::string(Some("Background task ID to terminate".to_string())))]),
                Some(vec!["task_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "TaskStop", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let args: TaskStopArgs = match extract_args(invocation.payload, "TaskStop") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let stopped = match state.bg_tasks.lock() {
                    Ok(mut reg) => reg.request_stop(&args.task_id),
                    Err(_) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel("bg tasks lock poisoned".to_string()),
                            None,
                        );
                    }
                };
                let cancelled_process = state
                    .active_monitors
                    .lock()
                    .ok()
                    .and_then(|mut map| map.remove(&args.task_id))
                    .map(|token| {
                        token.cancel();
                        true
                    })
                    .unwrap_or(false);
                let card = stopped
                    .then(|| tool_card(format!("TaskStop · stop requested {}", args.task_id), ""));
                VelluxToolOutcome::ok(
                    &json!({
                        "task_id": args.task_id,
                        "stop_requested": stopped,
                        "process_cancelled": cancelled_process,
                    }),
                    card,
                )
            })
        })
    }
}
impl CoreToolRuntime for TaskStopHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for TaskStopHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize)]
struct MonitorArgs {
    command: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

impl ToolExecutor<ToolInvocation> for MonitorHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("Monitor")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "Monitor".to_string(),
            description: "Spawns a background shell watcher whose stdout lines stream into `TaskOutput` (256 KiB rolling buffer) and emit batched `<task-notification>` events (up to 100 batches; poll `TaskOutput` if the cap is reached); stops when the process exits or `TaskStop` is called.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("command".to_string(), JsonSchema::string(Some("Shell command emitting filtered event lines to stdout".to_string()))),
                    ("description".to_string(), JsonSchema::string(Some("Short human-readable label describing what is being monitored".to_string()))),
                    ("timeout_ms".to_string(), JsonSchema::number(Some("Optional maximum runtime in milliseconds before auto-stopping".to_string()))),
                ]),
                Some(vec!["command".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "Monitor", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let cwd = state.effective_cwd(invocation.step_context.turn.config.cwd.as_path());
                let thread_id = invocation
                    .session
                    .services
                    .thread_extension_data
                    .level_id()
                    .to_string();
                let args: MonitorArgs = match extract_args(invocation.payload, "Monitor") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let task_id = format!("mon-{}", &uuid::Uuid::new_v4().to_string()[..8]);
                let attempt_id = uuid::Uuid::new_v4().to_string();
                let desc = args
                    .description
                    .unwrap_or_else(|| format!("Monitor: {}", args.command));
                let registered = {
                    let mut reg = match state.bg_tasks.lock() {
                        Ok(r) => r,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "bg tasks lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    reg.register(
                        task_id.clone(),
                        attempt_id,
                        thread_id,
                        BackgroundTaskKind::Monitor,
                        desc,
                    )
                    .clone()
                };

            let cancel = CancellationToken::new();
            if let Ok(mut map) = state.active_monitors.lock() {
                map.insert(task_id.clone(), cancel.clone());
            }

            let command_str = args.command.clone();
            let timeout_ms = args.timeout_ms;
            let state_bg = Arc::clone(&state);
            let weak_session = Arc::downgrade(&invocation.session);
            let tid_bg = task_id.clone();

            tokio::spawn(async move {
                let mut cmd = if cfg!(windows) {
                    let mut c = TokioCommand::new("powershell");
                    c.args(["-NoProfile", "-Command", &command_str]);
                    c
                } else {
                    let mut c = TokioCommand::new("sh");
                    c.args(["-c", &command_str]);
                    c
                };
                cmd.current_dir(&cwd)
                    .stdout(Stdio::piped())
                    .stderr(Stdio::null())
                    .kill_on_drop(true);

                let Ok(mut child) = cmd.spawn() else {
                    if let Ok(mut map) = state_bg.active_monitors.lock() {
                        map.remove(&tid_bg);
                    }
                    let xml = state_bg.bg_tasks.lock().ok().and_then(|mut reg| {
                        reg.emit_notification(
                            &tid_bg,
                            TaskLifecycleState::Failed,
                            "Monitor command failed to spawn",
                            None,
                            None,
                        )
                        .map(|n| n.render_xml())
                    });
                    if let (Some(sess), Some(body)) = (weak_session.upgrade(), xml) {
                        let card = VelluxCard::new(
                            VelluxCardKind::MonitorEvent,
                            &tid_bg,
                            "Monitor command failed to spawn",
                        );
                        deliver_background_notification(&sess, "vellux_monitor", body, Some(card))
                            .await;
                    }
                    return;
                };

                let Some(stdout) = child.stdout.take() else {
                    return;
                };
                const MONITOR_BATCH_WINDOW: Duration = Duration::from_millis(500);
                const MONITOR_BATCH_MAX_LINES: usize = 20;
                const MONITOR_MAX_EVENT_BATCHES: usize = 100;

                let mut lines = BufReader::new(stdout).lines();
                let deadline = timeout_ms.map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
                let mut buffered_lines: Vec<String> = Vec::new();
                let mut flush_deadline: Option<tokio::time::Instant> = None;
                let mut emitted_batches: usize = 0;
                let mut suppressed_lines: usize = 0;

                let flush_batch = |batch: &mut Vec<String>,
                                   emitted: &mut usize,
                                   suppressed: &mut usize,
                                   state_bg: &Arc<VelluxToolsState>,
                                   tid_bg: &str|
                 -> Option<(String, VelluxCard)> {
                    if batch.is_empty() {
                        return None;
                    }
                    let count = batch.len();
                    if *emitted >= MONITOR_MAX_EVENT_BATCHES {
                        *suppressed = suppressed.saturating_add(count);
                        batch.clear();
                        return None;
                    }
                    let hit_cap = *emitted + 1 == MONITOR_MAX_EVENT_BATCHES;
                    let cap_header = "[Notification cap (100 batches) reached; poll TaskOutput (256 KiB rolling buffer) for further output]";
                    let joined = batch.join("\n");
                    let summary = if count == 1 {
                        if hit_cap {
                            format!("Monitor event (notification cap reached; poll TaskOutput): {}", batch[0])
                        } else {
                            format!("Monitor event: {}", batch[0])
                        }
                    } else if hit_cap {
                        format!("Monitor events ({count} lines; notification cap reached; poll TaskOutput)")
                    } else {
                        format!("Monitor events ({count} lines)")
                    };
                    let xml_result = if hit_cap {
                        format!("{cap_header}\n{joined}")
                    } else {
                        joined.clone()
                    };
                    // Only drain batch & increment emitted AFTER the registry accepts Running;
                    // if TaskStop already moved the task to Stopping, keep batch for terminal flush.
                    let xml = state_bg.bg_tasks.lock().ok().and_then(|mut reg| {
                        reg.emit_notification(
                            tid_bg,
                            TaskLifecycleState::Running,
                            summary,
                            Some(xml_result),
                            None,
                        )
                        .map(|n| n.render_xml())
                    })?;
                    batch.clear();
                    *emitted += 1;
                    let card_body = if hit_cap {
                        if count == 1 {
                            format!("{cap_header}\n{joined}")
                        } else {
                            format!("{cap_header}\n({count} lines)\n{joined}")
                        }
                    } else if count == 1 {
                        joined
                    } else {
                        format!("({count} lines)\n{joined}")
                    };
                    let card = VelluxCard::new(VelluxCardKind::MonitorEvent, tid_bg, card_body);
                    Some((xml, card))
                };

                let terminal_state = loop {
                    let sleep_fut = async {
                        if let Some(d) = deadline {
                            tokio::time::sleep_until(d).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    };
                    let flush_fut = async {
                        if let Some(d) = flush_deadline {
                            tokio::time::sleep_until(d).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    };
                    tokio::select! {
                        _ = cancel.cancelled() => {
                            let _ = child.kill().await;
                            break TaskLifecycleState::Cancelled;
                        }
                        _ = sleep_fut => {
                            let _ = child.kill().await;
                            break TaskLifecycleState::TimedOut;
                        }
                        _ = flush_fut => {
                            flush_deadline = None;
                            if let Some((body, card)) = flush_batch(
                                &mut buffered_lines,
                                &mut emitted_batches,
                                &mut suppressed_lines,
                                &state_bg,
                                &tid_bg,
                            ) && let Some(sess) = weak_session.upgrade()
                            {
                                deliver_background_notification(&sess, "vellux_monitor", body, Some(card)).await;
                            }
                        }
                        line_res = lines.next_line() => {
                            match line_res {
                                Ok(Some(line)) => {
                                    if let Ok(mut reg) = state_bg.bg_tasks.lock() {
                                        reg.append_output(&tid_bg, &format!("{line}\n"));
                                    }
                                    buffered_lines.push(line);
                                    if buffered_lines.len() >= MONITOR_BATCH_MAX_LINES {
                                        flush_deadline = None;
                                        if let Some((body, card)) = flush_batch(
                                            &mut buffered_lines,
                                            &mut emitted_batches,
                                            &mut suppressed_lines,
                                            &state_bg,
                                            &tid_bg,
                                        ) && let Some(sess) = weak_session.upgrade()
                                        {
                                            deliver_background_notification(&sess, "vellux_monitor", body, Some(card)).await;
                                        }
                                    } else if flush_deadline.is_none() {
                                        flush_deadline = Some(tokio::time::Instant::now() + MONITOR_BATCH_WINDOW);
                                    }
                                }
                                Ok(None) => {
                                    // Flush any buffered lines immediately when stdout closes
                                    // while the child process continues running.
                                    if let Some((body, card)) = flush_batch(
                                        &mut buffered_lines,
                                        &mut emitted_batches,
                                        &mut suppressed_lines,
                                        &state_bg,
                                        &tid_bg,
                                    ) && let Some(sess) = weak_session.upgrade()
                                    {
                                        deliver_background_notification(
                                            &sess,
                                            "vellux_monitor",
                                            body,
                                            Some(card),
                                        )
                                        .await;
                                    }
                                    let wait_sleep = async {
                                        if let Some(d) = deadline {
                                            tokio::time::sleep_until(d).await;
                                        } else {
                                            std::future::pending::<()>().await;
                                        }
                                    };
                                    tokio::select! {
                                        _ = cancel.cancelled() => {
                                            let _ = child.kill().await;
                                            break TaskLifecycleState::Cancelled;
                                        }
                                        _ = wait_sleep => {
                                            let _ = child.kill().await;
                                            break TaskLifecycleState::TimedOut;
                                        }
                                        status = child.wait() => {
                                            if status.ok().is_some_and(|s| s.success()) {
                                                break TaskLifecycleState::Completed;
                                            }
                                            break TaskLifecycleState::Failed;
                                        }
                                    }
                                }
                                Err(_) => break TaskLifecycleState::Failed,
                            }
                        }
                    }
                };

                // Fold any remaining buffered lines directly into the single terminal notification
                // so we never emit a late `Running` notification or regress `Stopping -> Running`.
                let trailing_output = if buffered_lines.is_empty() {
                    None
                } else if emitted_batches >= MONITOR_MAX_EVENT_BATCHES {
                    suppressed_lines = suppressed_lines.saturating_add(buffered_lines.len());
                    buffered_lines.clear();
                    None
                } else {
                    Some(std::mem::take(&mut buffered_lines).join("\n"))
                };

                let exit_summary = if suppressed_lines > 0 {
                    format!(
                        "Monitor exited ({terminal_state:?}; {suppressed_lines} additional output line(s) suppressed after batch cap; use TaskOutput to inspect)"
                    )
                } else {
                    format!("Monitor exited ({terminal_state:?})")
                };
                if let Ok(mut map) = state_bg.active_monitors.lock() {
                    map.remove(&tid_bg);
                }
                let terminal_xml = state_bg.bg_tasks.lock().ok().and_then(|mut reg| {
                    reg.emit_notification(
                        &tid_bg,
                        terminal_state,
                        exit_summary.clone(),
                        trailing_output.clone(),
                        None,
                    )
                    .map(|n| n.render_xml())
                });
                if let (Some(sess), Some(body)) = (weak_session.upgrade(), terminal_xml) {
                    let card_body = match trailing_output {
                        Some(ref tail) => format!("{exit_summary}\n{tail}"),
                        None => exit_summary.clone(),
                    };
                    let card = VelluxCard::new(
                        VelluxCardKind::MonitorEvent,
                        &tid_bg,
                        card_body,
                    );
                    deliver_background_notification(&sess, "vellux_monitor", body, Some(card))
                        .await;
                }
            });

            let card = tool_card(
                format!("Monitor · starting {}", registered.task_id),
                &args.command,
            );
            VelluxToolOutcome::ok(
                &json!({
                    "task_id": registered.task_id,
                    "kind": registered.kind,
                    "state": registered.state,
                    "timeout_ms": args.timeout_ms,
                    "command": args.command,
                    "spawned": true,
                }),
                Some(card),
            )
            })
        })
    }
}
impl CoreToolRuntime for MonitorHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for MonitorHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize)]
struct CronCreateArgs {
    expression: String,
    prompt: String,
    #[serde(default = "default_true_bool")]
    recurring: bool,
    #[serde(default)]
    durable: bool,
}
const fn default_true_bool() -> bool {
    true
}

impl ToolExecutor<ToolInvocation> for CronCreateHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("CronCreate")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "CronCreate".to_string(),
            description: "Schedules a 5-field cron job (`min hour dom mon dow`, evaluated in local time) that delivers `prompt` as a `<task-notification>` when due and ensures the background scheduler is running. Set `recurring: false` for a one-shot delayed reminder; set `durable: true` to persist across restarts for this worktree.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("expression".to_string(), JsonSchema::string(Some("Standard 5-field local-time cron expression (e.g. `*/5 * * * *`)".to_string()))),
                    ("prompt".to_string(), JsonSchema::string(Some("Instruction text delivered when the schedule fires".to_string()))),
                    ("recurring".to_string(), JsonSchema::boolean(Some("Keep firing on every match (true) or fire once and auto-disable (false); default true".to_string()))),
                    ("durable".to_string(), JsonSchema::boolean(Some("Persist this cron job on disk across restarts for the current worktree (default false)".to_string()))),
                ]),
                Some(vec!["expression".to_string(), "prompt".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "CronCreate", |invocation| {
            Box::pin(async move {
                if invocation.session.shutting_down.is_cancelled() {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(
                            "cannot create cron job while session is shutting down".to_string(),
                        ),
                        None,
                    );
                }
                let state = VelluxToolsState::for_invocation(&invocation);
                let turn = invocation.step_context.turn.clone();
                let args: CronCreateArgs = match extract_args(invocation.payload, "CronCreate") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let effective_cwd = state.effective_cwd(turn.config.cwd.as_path());
                let wt_root = vellux_memory::resolve_project_memory_root(&effective_cwd);
                if !is_worktree_trusted(&turn.config, &effective_cwd, &wt_root) {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(format!(
                            "cannot create cron job in untrusted worktree `{}`",
                            wt_root.display()
                        )),
                        None,
                    );
                }
                let runtime_dir = project_runtime_dir(turn.config.codex_home.as_path(), &wt_root);
                let store = CronStore::new(&wt_root, &runtime_dir);
                let job_id = format!("cron-{}", &uuid::Uuid::new_v4().to_string()[..8]);
                let offset_secs = Local::now().offset().local_minus_utc();
                let job = match store.create_job(CronJob {
                    job_id,
                    expression: args.expression,
                    prompt: args.prompt,
                    recurring: args.recurring,
                    durable: args.durable,
                    worktree_root: wt_root.clone(),
                    timezone_offset_secs: offset_secs,
                    status: CronJobStatus::Active,
                    expires_at: None,
                    created_at: Utc::now(),
                    last_claimed_minute: None,
                    consecutive_failures: 0,
                    owner_session_id: Some(invocation.session.thread_id.to_string()),
                }) {
                    Ok(job) => job,
                    Err(e) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(e.to_string()),
                            None,
                        );
                    }
                };
                if !args.durable
                    && let Ok(mut dirs) = state.created_session_cron_dirs.lock()
                {
                    dirs.insert((wt_root, runtime_dir));
                }
                ensure_cron_scheduler_running(&state, &invocation.session);
                let scope = if job.durable { "durable" } else { "session" };
                let card = tool_card(
                    format!("Cron · created {} ({}, {scope})", job.job_id, job.expression),
                    &job.prompt,
                );
                VelluxToolOutcome::ok(&json!(job), Some(card))
            })
        })
    }
}
impl CoreToolRuntime for CronCreateHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for CronCreateHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

impl ToolExecutor<ToolInvocation> for CronListHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("CronList")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "CronList".to_string(),
            description: "Lists active and paused cron jobs for the current worktree.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(BTreeMap::new(), None, Some(false.into())),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let turn = invocation.step_context.turn.clone();
            let wt_root = vellux_memory::resolve_project_memory_root(
                &state.effective_cwd(turn.config.cwd.as_path()),
            );
            let runtime_dir = project_runtime_dir(turn.config.codex_home.as_path(), &wt_root);
            let store = CronStore::new(&wt_root, runtime_dir);
            let session_id = invocation.session.thread_id.to_string();
            let jobs = store
                .list_jobs_for_session(Some(&session_id))
                .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            Ok(JsonToolOutput::ok(&json!({ "jobs": jobs })))
        })
    }
}
impl CoreToolRuntime for CronListHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct CronDeleteArgs {
    job_id: String,
}

impl ToolExecutor<ToolInvocation> for CronDeleteHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("CronDelete")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "CronDelete".to_string(),
            description: "Deletes a scheduled cron job by `job_id` (from `CronCreate` or `CronList`) and cancels any pending unstarted occurrences.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([("job_id".to_string(), JsonSchema::string(Some("Cron job ID to delete".to_string())))]),
                Some(vec!["job_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "CronDelete", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let turn = invocation.step_context.turn.clone();
                let args: CronDeleteArgs = match extract_args(invocation.payload, "CronDelete") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let wt_root = vellux_memory::resolve_project_memory_root(
                    &state.effective_cwd(turn.config.cwd.as_path()),
                );
                let runtime_dir = project_runtime_dir(turn.config.codex_home.as_path(), &wt_root);
                let store = CronStore::new(&wt_root, runtime_dir);
                let session_id = invocation.session.thread_id.to_string();
                let deleted = match store.delete_job_for_session(&args.job_id, Some(&session_id)) {
                    Ok(d) => d,
                    Err(e) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(e.to_string()),
                            None,
                        );
                    }
                };
                let card = deleted.then(|| tool_card(format!("Cron · deleted {}", args.job_id), ""));
                VelluxToolOutcome::ok(
                    &json!({
                        "job_id": args.job_id,
                        "deleted": deleted,
                    }),
                    card,
                )
            })
        })
    }
}
impl CoreToolRuntime for CronDeleteHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for CronDeleteHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize)]
struct EnterWorktreeArgs {
    path: String,
    #[serde(default)]
    base_commit_oid: Option<String>,
    #[serde(default)]
    branch: Option<String>,
}

impl ToolExecutor<ToolInvocation> for EnterWorktreeHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("EnterWorktree")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "EnterWorktree".to_string(),
            description: "Creates (if needed) and enters a single-level isolated `git worktree` scope, redirecting subsequent `Read`/`Edit`/`Write`/`Grep`/`Glob` operations into that worktree without disturbing the primary working tree (exited via `ExitWorktree`).".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("path".to_string(), JsonSchema::string(Some("Target directory path for the git worktree".to_string()))),
                    ("base_commit_oid".to_string(), JsonSchema::string(Some("Optional git commit/ref to base the new worktree on (defaults to HEAD)".to_string()))),
                    ("branch".to_string(), JsonSchema::string(Some("Optional new branch name to create in the worktree".to_string()))),
                ]),
                Some(vec!["path".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "EnterWorktree", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let cwd = invocation.step_context.turn.config.cwd.to_path_buf();
                let args: EnterWorktreeArgs =
                    match extract_args(invocation.payload, "EnterWorktree") {
                        Ok(args) => args,
                        Err(err) => return VelluxToolOutcome::err(err, None),
                    };
                let git_root = {
                    let out = match TokioCommand::new("git")
                        .args(["rev-parse", "--show-toplevel"])
                        .current_dir(&cwd)
                        .output()
                        .await
                    {
                        Ok(o) => o,
                        Err(e) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(format!(
                                    "failed to invoke git rev-parse --show-toplevel: {e}"
                                )),
                                None,
                            );
                        }
                    };
                    if !out.status.success() {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(
                                "EnterWorktree requires the current workspace to be inside a git repository"
                                    .to_string(),
                            ),
                            None,
                        );
                    }
                    PathBuf::from(String::from_utf8_lossy(&out.stdout).trim())
                };

                let target_path = resolve_path(&cwd, &args.path);
                let norm_git_root = vellux_core::normalize_path_for_hash(
                    &dunce::canonicalize(&git_root).unwrap_or_else(|_| git_root.clone()),
                );
                let norm_target = vellux_core::normalize_path_for_hash(
                    &dunce::canonicalize(&target_path).unwrap_or_else(|_| target_path.clone()),
                );
                if norm_target == norm_git_root {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(
                            "EnterWorktree target path must be distinct from the current repository root"
                                .to_string(),
                        ),
                        None,
                    );
                }

                let base_ref = args.base_commit_oid.unwrap_or_else(|| "HEAD".to_string());
                let resolved_base = {
                    let out = TokioCommand::new("git")
                        .args(["rev-parse", "--verify", &format!("{base_ref}^{{commit}}")])
                        .current_dir(&git_root)
                        .output()
                        .await
                        .ok();
                    match out
                        .filter(|o| o.status.success())
                        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                        .filter(|s| !s.is_empty())
                    {
                        Some(oid) => oid,
                        None => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(format!(
                                    "failed to resolve base commit ref `{base_ref}` to a commit OID"
                                )),
                                None,
                            );
                        }
                    }
                };

                let canon_git_root =
                    dunce::canonicalize(&git_root).unwrap_or_else(|_| git_root.clone());
                if codex_git_utils::repository_identity(&canon_git_root).is_none() {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(
                            "EnterWorktree requires a standard git repository with a verifiable primary `.git` directory"
                                .to_string(),
                        ),
                        None,
                    );
                }

                if invocation.cancellation_token.is_cancelled() {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(
                            "EnterWorktree cancelled before creating or entering worktree."
                                .to_string(),
                        ),
                        None,
                    );
                }

                let mut git_created = false;
                let existed_before = target_path.exists();
                if !existed_before {
                    let mut git = TokioCommand::new("git");
                    git.current_dir(&git_root).arg("worktree").arg("add");
                    if let Some(ref branch_name) = args.branch {
                        git.args(["-b", branch_name]);
                    } else {
                        git.arg("--detach");
                    }
                    git.arg(&target_path).arg(&resolved_base);
                    let output = match git.output().await {
                        Ok(o) => o,
                        Err(e) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(format!(
                                    "failed to invoke git worktree add: {e}"
                                )),
                                None,
                            );
                        }
                    };
                    if !output.status.success() {
                        let stderr = String::from_utf8_lossy(&output.stderr);
                        let err_msg = format!("git worktree add failed: {}", stderr.trim());
                        let partial = verify_linked_worktree_identity(&git_root, &target_path)
                            .ok()
                            .map(|created_path| {
                                tool_card(
                                    format!(
                                        "Worktree · created {} (git worktree add failed, not entered)",
                                        created_path.display()
                                    ),
                                    &err_msg,
                                )
                            });
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(err_msg),
                            partial,
                        );
                    }
                    git_created = true;
                }
                let partial_created_card = |err_msg: &str| {
                    git_created.then(|| {
                        tool_card(
                            format!("Worktree · created {} (enter failed)", target_path.display()),
                            err_msg,
                        )
                    })
                };
                let target_path = match verify_linked_worktree_identity(&git_root, &target_path) {
                    Ok(p) => p,
                    Err(e) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(e.clone()),
                            partial_created_card(&e),
                        );
                    }
                };
                if invocation.cancellation_token.is_cancelled() {
                    let msg = "EnterWorktree cancelled before entering worktree.".to_string();
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(msg.clone()),
                        partial_created_card(&msg),
                    );
                }

                {
                    let mut scope = match state.worktree_scope.lock() {
                        Ok(s) => s,
                        Err(_) => {
                            let msg = "worktree scope lock poisoned".to_string();
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(msg.clone()),
                                partial_created_card(&msg),
                            );
                        }
                    };
                    if let Err(e) = scope.enter(&cwd, target_path.clone(), resolved_base.clone()) {
                        let msg = e.to_string();
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(msg.clone()),
                            partial_created_card(&msg),
                        );
                    }
                }
                if let Ok(mut active) = state.active_worktree_cwd.lock() {
                    *active = Some(target_path.clone());
                }
                maybe_resume_durable_cron(
                    &invocation.session,
                    &invocation.step_context.turn.config,
                    invocation.step_context.turn.config.cwd.as_path(),
                );

                let action = if git_created {
                    "created & entered"
                } else {
                    "entered"
                };
                let card = tool_card(format!("Worktree · {action} {}", target_path.display()), "");
                emit_vellux_card_turn_item(
                    &invocation.session,
                    &invocation.step_context.turn,
                    card,
                    /*is_steer*/ false,
                )
                .await;

                let codex_home = invocation.step_context.turn.config.codex_home.as_path();
                let _ = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &invocation.session,
                    codex_home,
                    &target_path,
                    VelluxHookEvent::WorktreeCreate,
                    "EnterWorktree",
                    &args.path,
                    json!({ "worktree_path": target_path, "base_commit_oid": resolved_base }),
                )
                .await;
                let _ = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &invocation.session,
                    codex_home,
                    &target_path,
                    VelluxHookEvent::CwdChanged,
                    "EnterWorktree",
                    &args.path,
                    json!({ "old_cwd": cwd, "new_cwd": target_path }),
                )
                .await;

                VelluxToolOutcome::ok(
                    &json!({
                        "entered": target_path,
                        "return_root": cwd,
                        "base_commit_oid": resolved_base,
                        "git_worktree_created": git_created,
                        "memory_boundary_marked": true,
                    }),
                    None,
                )
            })
        })
    }
}
impl CoreToolRuntime for EnterWorktreeHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for EnterWorktreeHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize, Default)]
struct ExitWorktreeArgs {
    #[serde(default)]
    cleanup_if_clean: bool,
}

impl ToolExecutor<ToolInvocation> for ExitWorktreeHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("ExitWorktree")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "ExitWorktree".to_string(),
            description: "Exits the active isolated worktree after verifying active writers have converged, retaining dirty or committed worktrees safely.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([(
                    "cleanup_if_clean".to_string(),
                    JsonSchema::boolean(Some("Remove git worktree only when clean and without new commits".to_string())),
                )]),
                None,
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "ExitWorktree", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let args: ExitWorktreeArgs =
                    extract_args(invocation.payload, "ExitWorktree").unwrap_or_default();
                let plan = {
                    let mut scope = match state.worktree_scope.lock() {
                        Ok(s) => s,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "worktree scope lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    match scope.exit() {
                        Ok(p) => p,
                        Err(e) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(e.to_string()),
                                None,
                            );
                        }
                    }
                };
                if let Ok(mut active) = state.active_worktree_cwd.lock() {
                    *active = None;
                }
                maybe_resume_durable_cron(
                    &invocation.session,
                    &invocation.step_context.turn.config,
                    invocation.step_context.turn.config.cwd.as_path(),
                );

                let mut removed = false;
                let mut retained_reason: Option<String> = None;
                if args.cleanup_if_clean && plan.exited_worktree.exists() {
                    if invocation.cancellation_token.is_cancelled() {
                        retained_reason = Some("cancelled before cleanup".to_string());
                    } else {
                        let status_res = tokio::select! {
                            biased;
                            _ = invocation.cancellation_token.cancelled() => None,
                            out = TokioCommand::new("git")
                                .args(["status", "--porcelain"])
                                .current_dir(&plan.exited_worktree)
                                .output() => Some(out.ok()),
                        };
                        let Some(status_out) = status_res else {
                            retained_reason = Some("cancelled before cleanup".to_string());
                            let card = tool_card(
                                format!(
                                    "Worktree · exited {} (cancelled before cleanup)",
                                    plan.exited_worktree.display()
                                ),
                                format!("returned to {}", plan.return_root.display()),
                            );
                            emit_vellux_card_turn_item(
                                &invocation.session,
                                &invocation.step_context.turn,
                                card,
                                /*is_steer*/ false,
                            )
                            .await;
                            return VelluxToolOutcome::ok(
                                &json!({
                                    "return_root": plan.return_root,
                                    "exited_worktree": plan.exited_worktree,
                                    "base_commit_oid": plan.base_commit_oid,
                                    "return_root_exists": plan.return_root_exists,
                                    "removed": false,
                                    "retained_reason": retained_reason,
                                }),
                                None,
                            );
                        };
                        let is_clean = status_out
                            .as_ref()
                            .is_some_and(|o| o.status.success() && o.stdout.is_empty());

                        let commits_res = tokio::select! {
                            biased;
                            _ = invocation.cancellation_token.cancelled() => None,
                            out = TokioCommand::new("git")
                                .args([
                                    "rev-list",
                                    "--count",
                                    &format!("{}..HEAD", plan.base_commit_oid),
                                ])
                                .current_dir(&plan.exited_worktree)
                                .output() => Some(out.ok()),
                        };
                        let Some(commits_out) = commits_res else {
                            retained_reason = Some("cancelled before cleanup".to_string());
                            let card = tool_card(
                                format!(
                                    "Worktree · exited {} (cancelled before cleanup)",
                                    plan.exited_worktree.display()
                                ),
                                format!("returned to {}", plan.return_root.display()),
                            );
                            emit_vellux_card_turn_item(
                                &invocation.session,
                                &invocation.step_context.turn,
                                card,
                                /*is_steer*/ false,
                            )
                            .await;
                            return VelluxToolOutcome::ok(
                                &json!({
                                    "return_root": plan.return_root,
                                    "exited_worktree": plan.exited_worktree,
                                    "base_commit_oid": plan.base_commit_oid,
                                    "return_root_exists": plan.return_root_exists,
                                    "removed": false,
                                    "retained_reason": retained_reason,
                                }),
                                None,
                            );
                        };
                        let new_commit_count = commits_out
                            .as_ref()
                            .filter(|o| o.status.success())
                            .and_then(|o| String::from_utf8_lossy(&o.stdout).trim().parse::<u64>().ok());

                        if invocation.cancellation_token.is_cancelled() {
                            retained_reason = Some("cancelled before cleanup".to_string());
                        } else if !is_clean {
                            retained_reason = Some("worktree has uncommitted changes".to_string());
                        } else if new_commit_count.is_none() {
                            retained_reason = Some(
                                "unable to verify commit history beyond base_commit_oid"
                                    .to_string(),
                            );
                        } else if new_commit_count.is_some_and(|n| n > 0) {
                            retained_reason =
                                Some("worktree has new commits beyond base_commit_oid".to_string());
                        } else if plan.return_root_exists {
                            let rm = TokioCommand::new("git")
                                .args(["worktree", "remove"])
                                .arg(&plan.exited_worktree)
                                .current_dir(&plan.return_root)
                                .output()
                                .await
                                .ok();
                            removed = rm.is_some_and(|o| o.status.success());
                            if !removed {
                                retained_reason =
                                    Some("git worktree remove returned non-zero status".to_string());
                            }
                        }
                    }
                }

                let disposition = if removed {
                    "removed"
                } else if let Some(reason) = retained_reason.as_deref() {
                    reason
                } else {
                    "retained"
                };
                let card = tool_card(
                    format!(
                        "Worktree · exited {} ({disposition})",
                        plan.exited_worktree.display()
                    ),
                    format!("returned to {}", plan.return_root.display()),
                );
                emit_vellux_card_turn_item(
                    &invocation.session,
                    &invocation.step_context.turn,
                    card,
                    /*is_steer*/ false,
                )
                .await;

                let codex_home = invocation.step_context.turn.config.codex_home.as_path();
                let _ = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &invocation.session,
                    codex_home,
                    &plan.return_root,
                    VelluxHookEvent::WorktreeRemove,
                    "ExitWorktree",
                    &plan.exited_worktree.to_string_lossy(),
                    json!({ "exited_worktree": plan.exited_worktree, "removed": removed }),
                )
                .await;
                let _ = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                    &invocation.session,
                    codex_home,
                    &plan.return_root,
                    VelluxHookEvent::CwdChanged,
                    "ExitWorktree",
                    &plan.return_root.to_string_lossy(),
                    json!({ "old_cwd": plan.exited_worktree, "new_cwd": plan.return_root }),
                )
                .await;

                VelluxToolOutcome::ok(
                    &json!({
                        "return_root": plan.return_root,
                        "exited_worktree": plan.exited_worktree,
                        "base_commit_oid": plan.base_commit_oid,
                        "return_root_exists": plan.return_root_exists,
                        "removed": removed,
                        "retained_reason": retained_reason,
                    }),
                    None,
                )
            })
        })
    }
}
impl CoreToolRuntime for ExitWorktreeHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for ExitWorktreeHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

// ============================================================================
// Workflow Orchestration, Context Governance & File Rewind Tools
// ============================================================================

pub struct WorkflowHandler;
pub struct ReadPersistedOutputHandler;
pub struct ContextStatusHandler;
pub struct RewindPreviewHandler;

#[derive(Deserialize)]
struct WorkflowStageItemArg {
    item_id: String,
    prompt: String,
    #[serde(default)]
    isolated_worktree: Option<String>,
}

#[derive(Deserialize)]
struct WorkflowArgs {
    action: String,
    #[serde(default)]
    workflow_id: Option<String>,
    #[serde(default)]
    stages: Vec<Vec<WorkflowStageItemArg>>,
    #[serde(default)]
    item_id: Option<String>,
    #[serde(default)]
    item_state: Option<WorkflowItemState>,
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    retained_branch_or_path: Option<String>,
    #[serde(default = "default_true_bool")]
    spawn_subagents: bool,
}

fn sanitize_agent_task_name(raw: &str) -> String {
    if !raw.is_empty()
        && raw
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return raw.to_string();
    }
    let mut out = String::with_capacity(raw.len());
    let mut prev_underscore = false;
    for ch in raw.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_lowercase() || lower.is_ascii_digit() {
            out.push(lower);
            prev_underscore = false;
        } else if !prev_underscore && !out.is_empty() {
            out.push('_');
            prev_underscore = true;
        }
    }
    let trimmed = out.trim_matches('_');
    let base = if trimmed.is_empty() { "task" } else { trimmed };
    let digest = vellux_core::sha256_hex(raw.as_bytes());
    let short_hash = &digest[..6];
    format!("{base}_{short_hash}")
}

fn reconcile_failed_workflow_spawns(
    state: &VelluxToolsState,
    wf_id: &str,
    spawned_agents: &[JsonValue],
) -> Option<vellux_agents::WorkflowSummary> {
    let failed: Vec<(String, String)> = spawned_agents
        .iter()
        .filter(|entry| entry.get("spawned").and_then(|v| v.as_bool()) == Some(false))
        .filter_map(|entry| {
            let item_id = entry.get("item_id")?.as_str()?.to_string();
            let err = entry
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("subagent spawn failed")
                .to_string();
            Some((item_id, err))
        })
        .collect();
    if failed.is_empty() {
        return None;
    }
    let mut workflows = state.workflows.lock().ok()?;
    let wf = workflows.get_mut(wf_id)?;
    for (item_id, err) in failed {
        let _ = wf.record_item_settled(&item_id, WorkflowItemState::Failed, Some(err), None);
    }
    Some(wf.summary())
}

async fn spawn_workflow_items(
    state: &Arc<VelluxToolsState>,
    invocation: &ToolInvocation,
    wf_id: &str,
    items: &[vellux_agents::WorkflowItem],
) -> Vec<JsonValue> {
    let mut spawned_results = Vec::new();
    for item in items {
        if invocation.cancellation_token.is_cancelled() {
            spawned_results.push(json!({
                "item_id": item.item_id,
                "spawned": false,
                "error": "cancelled before subagent spawn",
            }));
            continue;
        }
        let prompt = format!("[Workflow {wf_id} item {}]\n{}", item.item_id, item.prompt);
        let req = ThreadSpawnRequest {
            task_name: sanitize_agent_task_name(&format!("{wf_id}_{}", item.item_id)),
            message: crate::agent::types::AgentMessage::Plaintext(prompt),
            fork_mode: None,
            agent_type: None,
            model: None,
            reasoning_effort: None,
            service_tier: None,
        };
        let spawn_res = tokio::select! {
            biased;
            _ = invocation.cancellation_token.cancelled() => {
                spawned_results.push(json!({
                    "item_id": item.item_id,
                    "spawned": false,
                    "error": "cancelled during subagent spawn",
                }));
                continue;
            }
            res = crate::thread_spawn::spawn(
                &invocation.session,
                &invocation.step_context,
                &invocation.call_id,
                req,
                None,
            ) => res,
        };
        match spawn_res {
            Ok(spawned) => {
                let tid = spawned.agent.thread_id;
                if let Ok(mut map) = state.workflow_children.lock() {
                    map.entry(wf_id.to_string())
                        .or_default()
                        .push((item.item_id.clone(), tid));
                }
                spawned_results.push(json!({
                    "item_id": item.item_id,
                    "thread_id": tid.to_string(),
                    "agent_path": String::from(spawned.task_name),
                    "spawned": true,
                }));
            }
            Err(err) => {
                spawned_results.push(json!({
                    "item_id": item.item_id,
                    "spawned": false,
                    "error": format!("{err:?}"),
                }));
            }
        }
    }
    spawned_results
}

impl ToolExecutor<ToolInvocation> for WorkflowHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("Workflow")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "Workflow".to_string(),
            description: "Orchestrates deterministic multi-stage and `/batch` subagent pipelines. Lifecycle: `start` with `stages` (each stage is an array of parallel items) -> `settle` each item as subagents finish -> `next_stage` to dispatch the next stage -> `status` to inspect or `cancel` to abort cleanly.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    (
                        "action".to_string(),
                        JsonSchema::string_enum(
                            vec![
                                json!("start"),
                                json!("next_stage"),
                                json!("settle"),
                                json!("cancel"),
                                json!("status"),
                            ],
                            Some("Workflow lifecycle operation: `start` creates and dispatches stage 0; `settle` records an item outcome; `next_stage` advances; `status` inspects; `cancel` aborts".to_string()),
                        ),
                    ),
                    ("workflow_id".to_string(), JsonSchema::string(Some("Workflow ID (required for `next_stage`, `settle`, `cancel`, `status`; optional custom ID for `start`)".to_string()))),
                    (
                        "stages".to_string(),
                        JsonSchema::array(
                            JsonSchema::array(
                                JsonSchema::object(
                                    BTreeMap::from([
                                        ("item_id".to_string(), JsonSchema::string(Some("Unique identifier for this workflow item".to_string()))),
                                        ("prompt".to_string(), JsonSchema::string(Some("Task prompt passed to the spawned subagent for this item".to_string()))),
                                    ]),
                                    Some(vec!["item_id".to_string(), "prompt".to_string()]),
                                    Some(false.into()),
                                ),
                                Some("Parallel items executed within one workflow stage".to_string()),
                            ),
                            Some("Ordered stages of workflow items for `start`".to_string()),
                        ),
                    ),
                    ("item_id".to_string(), JsonSchema::string(Some("Target item ID to update when `action = \"settle\"`".to_string()))),
                    ("item_state".to_string(), JsonSchema::string(Some("Terminal item state for `settle`: `completed`, `failed`, or `cancelled`".to_string()))),
                    ("summary".to_string(), JsonSchema::string(Some("Short outcome summary recorded during `settle`".to_string()))),
                    ("retained_branch_or_path".to_string(), JsonSchema::string(Some("Optional retained worktree path or branch recorded during `settle`".to_string()))),
                    ("spawn_subagents".to_string(), JsonSchema::boolean(Some("Spawn real subagent threads for dispatched stage items (default true)".to_string()))),
                ]),
                Some(vec!["action".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "Workflow", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let vellux_cfg = invocation.step_context.turn.config.vellux.clone();
                let args: WorkflowArgs = match extract_args(invocation.payload.clone(), "Workflow")
                {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };

                let spawn_summary = |spawned: &[JsonValue]| -> String {
                    if spawned.is_empty() {
                        return String::new();
                    }
                    let ok_count = spawned
                        .iter()
                        .filter(|v| v.get("error").is_none())
                        .count();
                    let err_count = spawned.len().saturating_sub(ok_count);
                    if err_count > 0 {
                        format!("spawned {ok_count}, failed {err_count}")
                    } else {
                        format!("spawned {ok_count} subagent(s)")
                    }
                };

                match args.action.as_str() {
                    "start" => {
                        if args
                            .stages
                            .iter()
                            .flatten()
                            .any(|item| item.isolated_worktree.is_some())
                        {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "Workflow item `isolated_worktree` is not supported in this Vellux build; use `EnterWorktree` for single-level git worktree isolation".to_string(),
                                ),
                                None,
                            );
                        }
                        let wf_id = args
                            .workflow_id
                            .unwrap_or_else(|| format!("wf-{}", &uuid::Uuid::new_v4().to_string()[..8]));
                        let stages: Vec<Vec<(String, String, Option<PathBuf>)>> = args
                            .stages
                            .into_iter()
                            .map(|stage| {
                                stage
                                    .into_iter()
                                    .map(|item| (item.item_id, item.prompt, None))
                                    .collect()
                            })
                            .collect();
                        let (summary, dispatch) = {
                            let mut workflows = match state.workflows.lock() {
                                Ok(w) => w,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "workflows lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            let mut wf = match WorkflowOrchestrator::start(
                                wf_id.clone(),
                                vellux_cfg.enable_code_mode,
                                vellux_cfg.tasks_mode,
                                stages,
                            ) {
                                Ok(w) => w,
                                Err(e) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(e.to_string()),
                                        None,
                                    );
                                }
                            };
                            let dispatch = wf.next_stage_dispatch();
                            let summary = wf.summary();
                            workflows.insert(wf_id.clone(), wf);
                            (summary, dispatch)
                        };
                        let spawned_agents = if args.spawn_subagents {
                            spawn_workflow_items(&state, &invocation, &wf_id, &dispatch).await
                        } else {
                            Vec::new()
                        };
                        let summary =
                            reconcile_failed_workflow_spawns(&state, &wf_id, &spawned_agents)
                                .unwrap_or(summary);
                        let card = tool_card(
                            format!("Workflow · started {wf_id}"),
                            spawn_summary(&spawned_agents),
                        );
                        VelluxToolOutcome::ok(
                            &json!({
                                "summary": summary,
                                "dispatch": dispatch,
                                "spawned_agents": spawned_agents,
                            }),
                            Some(card),
                        )
                    }
                    "next_stage" => {
                        let Some(wf_id) = args.workflow_id else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "workflow_id is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let (summary, dispatch) = {
                            let mut workflows = match state.workflows.lock() {
                                Ok(w) => w,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "workflows lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            let Some(wf) = workflows.get_mut(&wf_id) else {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(format!(
                                        "workflow `{wf_id}` not found"
                                    )),
                                    None,
                                );
                            };
                            let dispatch = wf.next_stage_dispatch();
                            (wf.summary(), dispatch)
                        };
                        let spawned_agents = if args.spawn_subagents {
                            spawn_workflow_items(&state, &invocation, &wf_id, &dispatch).await
                        } else {
                            Vec::new()
                        };
                        let summary =
                            reconcile_failed_workflow_spawns(&state, &wf_id, &spawned_agents)
                                .unwrap_or(summary);
                        let card = (!dispatch.is_empty()).then(|| {
                            tool_card(
                                format!(
                                    "Workflow · dispatched {} item(s) in {wf_id}",
                                    dispatch.len()
                                ),
                                spawn_summary(&spawned_agents),
                            )
                        });
                        VelluxToolOutcome::ok(
                            &json!({
                                "summary": summary,
                                "dispatch": dispatch,
                                "spawned_agents": spawned_agents,
                            }),
                            card,
                        )
                    }
                    "settle" => {
                        let Some(wf_id) = args.workflow_id else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "workflow_id is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let Some(item_id) = args.item_id else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "item_id is required for settle".to_string(),
                                ),
                                None,
                            );
                        };
                        let Some(item_state) = args.item_state else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "item_state is required for settle".to_string(),
                                ),
                                None,
                            );
                        };
                        let (summary, next_dispatch) = {
                            let mut workflows = match state.workflows.lock() {
                                Ok(w) => w,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "workflows lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            let Some(wf) = workflows.get_mut(&wf_id) else {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(format!(
                                        "workflow `{wf_id}` not found"
                                    )),
                                    None,
                                );
                            };
                            if let Err(e) = wf.record_item_settled(
                                &item_id,
                                item_state,
                                args.summary,
                                args.retained_branch_or_path,
                            ) {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(e.to_string()),
                                    None,
                                );
                            }
                            let next_dispatch = wf.next_stage_dispatch();
                            (wf.summary(), next_dispatch)
                        };
                        let spawned_agents = if args.spawn_subagents && !next_dispatch.is_empty() {
                            spawn_workflow_items(&state, &invocation, &wf_id, &next_dispatch).await
                        } else {
                            Vec::new()
                        };
                        let summary =
                            reconcile_failed_workflow_spawns(&state, &wf_id, &spawned_agents)
                                .unwrap_or(summary);
                        let body = if !next_dispatch.is_empty() {
                            let s = spawn_summary(&spawned_agents);
                            if s.is_empty() {
                                format!("advanced next stage ({} item(s))", next_dispatch.len())
                            } else {
                                format!("advanced next stage ({s})")
                            }
                        } else {
                            String::new()
                        };
                        let card = tool_card(
                            format!("Workflow · settled {wf_id}/{item_id} ({item_state:?})"),
                            body,
                        );
                        VelluxToolOutcome::ok(
                            &json!({
                                "summary": summary,
                                "next_dispatch": next_dispatch,
                                "spawned_agents": spawned_agents,
                            }),
                            Some(card),
                        )
                    }
                    "cancel" => {
                        let Some(wf_id) = args.workflow_id else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "workflow_id is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let (summary, inflight_to_converge) = {
                            let mut workflows = match state.workflows.lock() {
                                Ok(w) => w,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "workflows lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            let Some(wf) = workflows.get_mut(&wf_id) else {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(format!(
                                        "workflow `{wf_id}` not found"
                                    )),
                                    None,
                                );
                            };
                            let inflight = match wf.request_cancel() {
                                Ok(i) => i,
                                Err(e) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(e.to_string()),
                                        None,
                                    );
                                }
                            };
                            (wf.summary(), inflight)
                        };
                        let converging_count = summary
                            .ordered_results
                            .iter()
                            .filter(|item| {
                                matches!(
                                    item.state,
                                    WorkflowItemState::ConvergingCancel | WorkflowItemState::Running
                                )
                            })
                            .count();
                        let card = match summary.run_state {
                            vellux_agents::WorkflowRunState::Cancelled => {
                                Some(tool_card(format!("Workflow · cancelled {wf_id}"), ""))
                            }
                            vellux_agents::WorkflowRunState::Cancelling => {
                                if inflight_to_converge.is_empty() {
                                    // Idempotent repeat cancel while still converging: no new state transition.
                                    None
                                } else {
                                    Some(tool_card(
                                        format!("Workflow · cancelling {wf_id}"),
                                        format!(
                                            "{converging_count} in-flight item(s) awaiting convergence"
                                        ),
                                    ))
                                }
                            }
                            vellux_agents::WorkflowRunState::PartialSucceeded => Some(tool_card(
                                format!(
                                    "Workflow · partially succeeded (remaining cancelled) {wf_id}"
                                ),
                                "",
                            )),
                            other => Some(tool_card(
                                format!("Workflow · cancel requested for {wf_id} ({other:?})"),
                                "",
                            )),
                        };
                        if let Some(card) = card {
                            emit_vellux_card_turn_item(
                                &invocation.session,
                                &invocation.step_context.turn,
                                card,
                                /*is_steer*/ false,
                            )
                            .await;
                        }
                        let child_threads: Vec<(String, ThreadId)> = state
                            .workflow_children
                            .lock()
                            .ok()
                            .and_then(|map| map.get(&wf_id).cloned())
                            .unwrap_or_default();
                        let mut signalled_threads = Vec::new();
                        for (item_id, tid) in child_threads {
                            if inflight_to_converge.contains(&item_id) {
                                let _ = invocation
                                    .session
                                    .services
                                    .agent_control
                                    .interrupt(
                                        invocation.session.thread_id,
                                        crate::agent::api::AgentTarget::Reference(tid.to_string()),
                                        invocation.step_context.turn.multi_agent_version,
                                    )
                                    .await;
                                signalled_threads.push(tid.to_string());
                            }
                        }
                        VelluxToolOutcome::ok(
                            &json!({
                                "summary": summary,
                                "inflight_to_converge": inflight_to_converge,
                                "signalled_threads": signalled_threads,
                            }),
                            None,
                        )
                    }
                    "status" => {
                        let Some(wf_id) = args.workflow_id else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "workflow_id is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let workflows = match state.workflows.lock() {
                            Ok(w) => w,
                            Err(_) => {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(
                                        "workflows lock poisoned".to_string(),
                                    ),
                                    None,
                                );
                            }
                        };
                        let Some(wf) = workflows.get(&wf_id) else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(format!(
                                    "workflow `{wf_id}` not found"
                                )),
                                None,
                            );
                        };
                        VelluxToolOutcome::ok(&json!(wf.summary()), None)
                    }
                    other => VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(format!(
                            "unsupported Workflow action `{other}`"
                        )),
                        None,
                    ),
                }
            })
        })
    }
}
impl CoreToolRuntime for WorkflowHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for WorkflowHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

#[derive(Deserialize)]
struct ReadPersistedOutputArgs {
    ref_id: String,
    #[serde(default)]
    offset: usize,
    #[serde(default = "default_persisted_chunk_bytes")]
    max_bytes: usize,
}
const fn default_persisted_chunk_bytes() -> usize {
    8192
}

impl ToolExecutor<ToolInvocation> for ReadPersistedOutputHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("ReadPersistedOutput")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "ReadPersistedOutput".to_string(),
            description: "Reads a paginated byte slice from a `<persisted-output>` spill reference (`<ref-id>`) after verifying workspace access.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("ref_id".to_string(), JsonSchema::string(Some("Exact `<ref-id>` value from the `<persisted-output>` stub".to_string()))),
                    ("offset".to_string(), JsonSchema::number(Some("Byte offset to start reading from (default 0)".to_string()))),
                    ("max_bytes".to_string(), JsonSchema::number(Some("Maximum bytes to return in this slice (default 16384)".to_string()))),
                ]),
                Some(vec!["ref_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let turn = invocation.step_context.turn.clone();
            let cwd = turn.config.cwd.to_path_buf();
            let args: ReadPersistedOutputArgs =
                extract_args(invocation.payload, "ReadPersistedOutput")?;
            let mut guard = state
                .persisted_outputs
                .lock()
                .map_err(|_| FunctionCallError::RespondToModel("persisted outputs lock poisoned".to_string()))?;
            let store = guard.get_or_insert_with(|| {
                let spill_dir = project_runtime_dir(turn.config.codex_home.as_path(), &cwd)
                    .join("persisted-outputs");
                PersistedOutputStore::new(spill_dir)
            });
            let slice = store
                .read_paginated(&args.ref_id, &cwd, args.offset, args.max_bytes, |origin| {
                    let target = resolve_path(&cwd, origin);
                    ensure_within_sandbox(&cwd, &target).is_ok()
                })
                .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            Ok(JsonToolOutput::text(slice))
        })
    }
}
impl CoreToolRuntime for ReadPersistedOutputHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct ContextStatusArgs {
    #[serde(default)]
    model_window_tokens: Option<u64>,
    #[serde(default)]
    foldable_old_tool_tokens: Option<usize>,
}

impl ToolExecutor<ToolInvocation> for ContextStatusHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("ContextStatus")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "ContextStatus".to_string(),
            description: "Reports `/context` token usage breakdown (measured vs estimated) and evaluates whether an explicit context-window reset or microcompact is advisable.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("model_window_tokens".to_string(), JsonSchema::number(Some("Optional override for model context window size in tokens".to_string()))),
                    ("foldable_old_tool_tokens".to_string(), JsonSchema::number(Some("Optional estimate of foldable old tool output tokens".to_string()))),
                ]),
                None,
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let args: ContextStatusArgs = extract_args(invocation.payload, "ContextStatus")?;
            let token_status = crate::session::context_window::context_window_token_status(
                &invocation.session,
                &invocation.step_context.turn,
            )
            .await;

            let (decision, window_gen) = {
                let mut planner = state.microcompact.lock().map_err(|_| {
                    FunctionCallError::RespondToModel("microcompact lock poisoned".to_string())
                })?;
                let decision = args
                    .foldable_old_tool_tokens
                    .map(|tokens| planner.evaluate(tokens));
                (decision, planner.window_generation)
            };

            let mut window_reset_requested = false;
            if let Some(ref d) = decision
                && d.should_switch_window
            {
                if d.clear_previous_response_id {
                    invocation
                        .session
                        .request_new_context_window(&invocation.step_context.turn)
                        .await;
                    window_reset_requested = true;
                }
                if d.invalidate_read_visibility
                    && let Ok(mut tracker) = state.read_tracker.lock()
                {
                    tracker.mark_all_window_evicted();
                }
            }

            let model_window = args
                .model_window_tokens
                .or_else(|| {
                    token_status
                        .full_context_window_limit
                        .and_then(|v| u64::try_from(v).ok())
                })
                .unwrap_or(200_000);
            let measured = u64::try_from(token_status.active_context_tokens)
                .ok()
                .filter(|v| *v > 0);
            let breakdown = ContextBreakdown {
                model_window_tokens: model_window,
                measured_last_prompt_tokens: measured,
                estimated_system_prompt_tokens: 4_000,
                estimated_rules_tokens: 1_500,
                estimated_mcp_tools_tokens: 2_000,
                estimated_memory_tokens: 1_000,
                estimated_conversation_tokens: measured.unwrap_or(8_000),
                window_generation: window_gen,
            };
            Ok(JsonToolOutput::ok(&json!({
                "breakdown": breakdown,
                "table": breakdown.render_table(),
                "window_reset_requested": window_reset_requested,
                "microcompact": decision.map(|d| json!({
                    "should_switch_window": d.should_switch_window,
                    "new_window_generation": d.new_window_generation,
                    "clear_previous_response_id": d.clear_previous_response_id,
                    "invalidate_read_visibility": d.invalidate_read_visibility,
                    "estimated_saved_tokens": d.estimated_saved_tokens,
                })),
            })))
        })
    }
}
impl CoreToolRuntime for ContextStatusHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct RewindPreviewArgs {
    target_turn_id: String,
}

impl ToolExecutor<ToolInvocation> for RewindPreviewHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("RewindPreview")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "RewindPreview".to_string(),
            description: "Dry-runs `/rewind` continuity verification for `Edit`/`Write`/`apply_patch` checkpoints recorded since `target_turn_id`, reporting which files can be cleanly restored and which have conflicts.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([("target_turn_id".to_string(), JsonSchema::string(Some("Turn ID to rewind file edits back to".to_string())))]),
                Some(vec!["target_turn_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let args: RewindPreviewArgs = extract_args(invocation.payload, "RewindPreview")?;
            let checkpoints = state
                .checkpoints
                .lock()
                .map_err(|_| FunctionCallError::RespondToModel("checkpoints lock poisoned".to_string()))?;
            let files: Vec<JsonValue> = checkpoints
                .segments_for_turn(&args.target_turn_id)
                .into_iter()
                .map(|seg| {
                    let is_memory = seg
                        .file_path
                        .components()
                        .any(|c| c.as_os_str() == ".memory");
                    let is_gov = is_governed_file(&seg.file_path, &seg.worktree_root, &[]);
                    let status = FileCheckpointLog::preview_restore(seg, is_memory, is_gov);
                    json!({
                        "file_path": seg.file_path,
                        "actor_id": seg.actor_id,
                        "has_intervening_external_edit": seg.has_intervening_external_edit,
                        "status": format!("{status:?}"),
                    })
                })
                .collect();
            Ok(JsonToolOutput::ok(&json!({
                "target_turn_id": args.target_turn_id,
                "tracked_scope_disclosure": "Only Edit/Write/apply_patch file edits are tracked; Shell, Hook, and MCP side-effects are not reverted automatically.",
                "files": files,
            })))
        })
    }
}
impl CoreToolRuntime for RewindPreviewHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

pub struct RewindApplyHandler;

impl ToolExecutor<ToolInvocation> for RewindApplyHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("RewindApply")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "RewindApply".to_string(),
            description: "Applies continuity-verified file-level `/rewind` restoration for `Edit`/`Write`/`apply_patch` checkpoints recorded in `target_turn_id`, skipping conflicted files, `.memory/`, and governed files.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([("target_turn_id".to_string(), JsonSchema::string(Some("Turn ID whose recorded file checkpoints should be restored".to_string())))]),
                Some(vec!["target_turn_id".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "RewindApply", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let args: RewindPreviewArgs =
                    match extract_args(invocation.payload, "RewindApply") {
                        Ok(args) => args,
                        Err(err) => return VelluxToolOutcome::err(err, None),
                    };
                let segments: Vec<_> = {
                    let checkpoints = match state.checkpoints.lock() {
                        Ok(c) => c,
                        Err(_) => {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "checkpoints lock poisoned".to_string(),
                                ),
                                None,
                            );
                        }
                    };
                    checkpoints
                        .segments_for_turn(&args.target_turn_id)
                        .into_iter()
                        .cloned()
                        .collect()
                };

                let mut restored = Vec::new();
                let mut skipped = Vec::new();
                for seg in segments.into_iter().rev() {
                    let is_memory = seg
                        .file_path
                        .components()
                        .any(|c| c.as_os_str() == ".memory");
                    let is_gov = is_governed_file(&seg.file_path, &seg.worktree_root, &[]);
                    let status = FileCheckpointLog::preview_restore(&seg, is_memory, is_gov);
                    if status != RewindPreviewStatus::SafeToRestore {
                        skipped.push(json!({
                            "file_path": seg.file_path,
                            "reason": format!("{status:?}"),
                        }));
                        continue;
                    }
                    let op_res = if seg.before_exists {
                        let bytes = seg.before_bytes.as_deref().unwrap_or(&[]);
                        atomic_write_bytes(&seg.file_path, bytes).map(|()| {
                            if let Ok(mut tracker) = state.read_tracker.lock() {
                                tracker.update_after_own_write(
                                    &seg.worktree_root,
                                    &seg.file_path,
                                    bytes,
                                    1,
                                );
                            }
                        })
                    } else if seg.file_path.exists() {
                        std::fs::remove_file(&seg.file_path)
                    } else {
                        Ok(())
                    };
                    if let Err(e) = op_res {
                        let partial = (!restored.is_empty()).then(|| {
                            let restored_list = restored
                                .iter()
                                .map(|p: &PathBuf| p.display().to_string())
                                .collect::<Vec<_>>()
                                .join("\n");
                            tool_card(
                                format!(
                                    "Rewind · partially restored {} file(s) (failed on {})",
                                    restored.len(),
                                    seg.file_path.display()
                                ),
                                format!("{restored_list}\nerror: {e}"),
                            )
                        });
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(e.to_string()),
                            partial,
                        );
                    }
                    restored.push(seg.file_path);
                }

                let card = (!restored.is_empty()).then(|| {
                    let restored_list = restored
                        .iter()
                        .map(|p| p.display().to_string())
                        .collect::<Vec<_>>()
                        .join("\n");
                    tool_card(
                        format!("Rewind · restored {} file(s)", restored.len()),
                        restored_list,
                    )
                });
                VelluxToolOutcome::ok(
                    &json!({
                        "target_turn_id": args.target_turn_id,
                        "restored_files": restored,
                        "skipped_files": skipped,
                        "tracked_scope_disclosure": "Only Edit/Write/apply_patch file edits are reverted; Shell, Hook, and MCP side-effects remain untouched.",
                    }),
                    card,
                )
            })
        })
    }
}
impl CoreToolRuntime for RewindApplyHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for RewindApplyHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

// ============================================================================
// Project-Local `.memory/` Tools (`memory_mode = "cc_project"`)
// ============================================================================

pub struct MemoryListHandler;
pub struct MemoryReadHandler;
pub struct MemoryWriteHandler;
pub struct MemoryDeleteHandler;

impl ToolExecutor<ToolInvocation> for MemoryListHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("MemoryList")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "MemoryList".to_string(),
            description: "Lists durable Markdown topic files stored in `<project_root>/.memory/`.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(BTreeMap::new(), None, Some(false.into())),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let cwd = invocation.step_context.turn.config.cwd.to_path_buf();
            let project_root = vellux_memory::resolve_project_memory_root(&cwd);
            let topics = list_memory_topics(&project_root);
            Ok(JsonToolOutput::ok(&json!({
                "memory_dir": project_root.join(".memory"),
                "topics": topics,
            })))
        })
    }
}
impl CoreToolRuntime for MemoryListHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct MemoryTopicArgs {
    topic_path: String,
}

impl ToolExecutor<ToolInvocation> for MemoryReadHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("MemoryRead")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "MemoryRead".to_string(),
            description: "Reads a Markdown topic file from `<project_root>/.memory/`.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([(
                    "topic_path".to_string(),
                    JsonSchema::string(Some("Relative Markdown filename inside `.memory/` (e.g. `architecture.md`)".to_string())),
                )]),
                Some(vec!["topic_path".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let cwd = invocation.step_context.turn.config.cwd.to_path_buf();
            let project_root = vellux_memory::resolve_project_memory_root(&cwd);
            let args: MemoryTopicArgs = extract_args(invocation.payload, "MemoryRead")?;
            let content = read_memory_topic(&project_root, &args.topic_path)
                .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            Ok(JsonToolOutput::text(content))
        })
    }
}
impl CoreToolRuntime for MemoryReadHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct MemoryWriteArgs {
    topic_path: String,
    title: String,
    content: String,
}

impl ToolExecutor<ToolInvocation> for MemoryWriteHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("MemoryWrite")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "MemoryWrite".to_string(),
            description: "Atomically writes or updates a topic file in `<project_root>/.memory/` and updates `MEMORY.md` under an OS exclusive lock with secret redaction checks.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("topic_path".to_string(), JsonSchema::string(Some("Relative `.md` topic path under `.memory/`".to_string()))),
                    ("title".to_string(), JsonSchema::string(Some("Short topic title".to_string()))),
                    ("content".to_string(), JsonSchema::string(Some("Markdown body (must not contain secrets)".to_string()))),
                ]),
                Some(vec!["topic_path".to_string(), "title".to_string(), "content".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "MemoryWrite", |invocation| {
            Box::pin(async move {
                let turn = invocation.step_context.turn.clone();
                let project_root =
                    vellux_memory::resolve_project_memory_root(turn.config.cwd.as_path());
                let args: MemoryWriteArgs = match extract_args(invocation.payload, "MemoryWrite") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let runtime_dir = project_runtime_dir(turn.config.codex_home.as_path(), &project_root)
                    .join("memory");
                let pipeline = MemoryCommitPipeline::new(&project_root, runtime_dir);
                let basis = detect_git_basis(&project_root);
                let topic_label = args.topic_path.clone();
                let proposal = MemoryProposal {
                    proposal_id: format!("mem-{}", &uuid::Uuid::new_v4().to_string()[..8]),
                    producer: "tool".to_string(),
                    git_basis: basis.clone(),
                    base_index_hash: None,
                    base_topic_hashes: BTreeMap::new(),
                    ops: vec![MemoryOp::Upsert {
                        topic_path: args.topic_path,
                        title: args.title,
                        content: args.content,
                    }],
                    is_user_explicit: true,
                };
                let outcome = match pipeline.commit(&proposal, &basis, true) {
                    Ok(o) => o,
                    Err(e) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(e.to_string()),
                            None,
                        );
                    }
                };
                match outcome {
                    vellux_memory::CommitOutcome::Committed { .. } => {
                        let card = Some(tool_card(format!("Memory · wrote {topic_label}"), ""));
                        VelluxToolOutcome::ok(
                            &json!({
                                "outcome": format!("{outcome:?}"),
                                "git_branch": basis.git_branch,
                            }),
                            card,
                        )
                    }
                    vellux_memory::CommitOutcome::PartialCommitted {
                        summary,
                        recovery_ref,
                    } => {
                        let failed = summary
                            .failed_topics
                            .iter()
                            .map(|(name, err)| format!("{name}: {err}"))
                            .collect::<Vec<_>>()
                            .join("; ");
                        let done = if summary.applied_topics.is_empty() {
                            summary.mutated_stages.join(", ")
                        } else {
                            summary.applied_topics.join(", ")
                        };
                        let partial_card = (!summary.applied_topics.is_empty()
                            || !summary.mutated_stages.is_empty())
                        .then(|| {
                            tool_card(
                                format!("Memory · partially wrote {topic_label}"),
                                format!("completed: {done}; failed: {failed}"),
                            )
                        });
                        VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(format!(
                                "MemoryWrite partially committed (recovery_ref={recovery_ref}, completed=[{done}], failed=[{failed}])"
                            )),
                            partial_card,
                        )
                    }
                    vellux_memory::CommitOutcome::Conflicted { .. } => VelluxToolOutcome::ok(
                        &json!({
                            "outcome": format!("{outcome:?}"),
                            "git_branch": basis.git_branch,
                        }),
                        None,
                    ),
                }
            })
        })
    }
}
impl CoreToolRuntime for MemoryWriteHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for MemoryWriteHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

impl ToolExecutor<ToolInvocation> for MemoryDeleteHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("MemoryDelete")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "MemoryDelete".to_string(),
            description: "Deletes a topic file from `<project_root>/.memory/` and records a branch-scoped tombstone.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([(
                    "topic_path".to_string(),
                    JsonSchema::string(Some("Relative `.md` topic path under `.memory/`".to_string())),
                )]),
                Some(vec!["topic_path".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "MemoryDelete", |invocation| {
            Box::pin(async move {
                let turn = invocation.step_context.turn.clone();
                let project_root =
                    vellux_memory::resolve_project_memory_root(turn.config.cwd.as_path());
                let args: MemoryTopicArgs = match extract_args(invocation.payload, "MemoryDelete") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                let runtime_dir = project_runtime_dir(turn.config.codex_home.as_path(), &project_root)
                    .join("memory");
                let pipeline = MemoryCommitPipeline::new(&project_root, runtime_dir);
                let basis = detect_git_basis(&project_root);
                let topic_label = args.topic_path.clone();
                let proposal = MemoryProposal {
                    proposal_id: format!("mem-{}", &uuid::Uuid::new_v4().to_string()[..8]),
                    producer: "tool".to_string(),
                    git_basis: basis.clone(),
                    base_index_hash: None,
                    base_topic_hashes: BTreeMap::new(),
                    ops: vec![MemoryOp::Delete {
                        topic_path: args.topic_path,
                    }],
                    is_user_explicit: true,
                };
                let outcome = match pipeline.commit(&proposal, &basis, true) {
                    Ok(o) => o,
                    Err(e) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(e.to_string()),
                            None,
                        );
                    }
                };
                match outcome {
                    vellux_memory::CommitOutcome::Committed { .. } => {
                        let card = Some(tool_card(format!("Memory · deleted {topic_label}"), ""));
                        VelluxToolOutcome::ok(
                            &json!({
                                "outcome": format!("{outcome:?}"),
                                "git_branch": basis.git_branch,
                            }),
                            card,
                        )
                    }
                    vellux_memory::CommitOutcome::PartialCommitted {
                        summary,
                        recovery_ref,
                    } => {
                        let failed = summary
                            .failed_topics
                            .iter()
                            .map(|(name, err)| format!("{name}: {err}"))
                            .collect::<Vec<_>>()
                            .join("; ");
                        let done = if summary.applied_topics.is_empty() {
                            summary.mutated_stages.join(", ")
                        } else {
                            summary.applied_topics.join(", ")
                        };
                        let partial_card = (!summary.applied_topics.is_empty()
                            || !summary.mutated_stages.is_empty())
                        .then(|| {
                            tool_card(
                                format!("Memory · partially deleted {topic_label}"),
                                format!("completed: {done}; failed: {failed}"),
                            )
                        });
                        VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(format!(
                                "MemoryDelete partially committed (recovery_ref={recovery_ref}, completed=[{done}], failed=[{failed}])"
                            )),
                            partial_card,
                        )
                    }
                    vellux_memory::CommitOutcome::Conflicted { .. } => VelluxToolOutcome::ok(
                        &json!({
                            "outcome": format!("{outcome:?}"),
                            "git_branch": basis.git_branch,
                        }),
                        None,
                    ),
                }
            })
        })
    }
}
impl CoreToolRuntime for MemoryDeleteHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for MemoryDeleteHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

// ============================================================================
// Live Skill Runtime (`SkillRun`), MCP Prompts (`McpPrompt`), & Channels (`ChannelBridge`)
// ============================================================================

pub struct SkillRunHandler;
pub struct McpPromptHandler;
pub struct ChannelBridgeHandler;

#[derive(Deserialize)]
struct SkillRunArgs {
    skill_name: String,
    #[serde(default)]
    arguments: String,
    #[serde(default)]
    execute_inline_shell: bool,
}

fn find_skill_path(codex_home: &std::path::Path, cwd: &std::path::Path, name: &str) -> Option<(PathBuf, bool)> {
    let direct = PathBuf::from(name);
    if direct.is_file() {
        let is_project = direct.starts_with(cwd);
        return Some((direct, is_project));
    }
    let clean = name.trim_start_matches('/');
    let project_candidates = [
        cwd.join(".claude").join("commands").join(format!("{clean}.md")),
        cwd.join(".claude").join("skills").join(clean).join("SKILL.md"),
        cwd.join(".codex").join("skills").join(clean).join("SKILL.md"),
    ];
    for p in project_candidates {
        if p.is_file() {
            return Some((p, true));
        }
    }
    let user_candidates = [
        codex_home.join("skills").join(clean).join("SKILL.md"),
    ];
    for p in user_candidates {
        if p.is_file() {
            return Some((p, false));
        }
    }
    None
}

impl ToolExecutor<ToolInvocation> for SkillRunHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("SkillRun")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "SkillRun".to_string(),
            description: "Loads and executes a SKILL.md or .claude/commands/*.md skill with $ARGUMENTS/${CLAUDE_SKILL_DIR} expansion, PreSkillShellCommand-gated !inline commands, and context: fork subagent dispatch.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    ("skill_name".to_string(), JsonSchema::string(Some("Skill or command name (or explicit file path)".to_string()))),
                    ("arguments".to_string(), JsonSchema::string(Some("Raw argument string for $ARGUMENTS / $0..$N".to_string()))),
                    ("execute_inline_shell".to_string(), JsonSchema::boolean(Some("Execute post-substitution !inline shell directives after PreSkillShellCommand hook gating".to_string()))),
                ]),
                Some(vec!["skill_name".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let turn = invocation.step_context.turn.clone();
            let cwd = state.effective_cwd(turn.config.cwd.as_path());
            let args: SkillRunArgs = extract_args(invocation.payload.clone(), "SkillRun")?;
            let (skill_path, is_project) =
                find_skill_path(turn.config.codex_home.as_path(), &cwd, &args.skill_name)
                    .ok_or_else(|| {
                        FunctionCallError::RespondToModel(format!(
                            "skill or command `{}` not found",
                            args.skill_name
                        ))
                    })?;
            let def = load_skill_file(&skill_path, is_project)
                .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
            let loaded_hooks = std::collections::BTreeSet::new();
            let expanded = expand_skill_invocation(
                &def,
                &args.arguments,
                true,
                turn.config.vellux.instruction_files,
                true,
                &[],
                &loaded_hooks,
            )
            .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;

            let mut final_prompt = expanded.expanded_prompt.clone();
            let mut shell_results = Vec::new();
            if args.execute_inline_shell {
                for directive in &expanded.inline_commands {
                    let decision = crate::tools::handlers::vellux_hooks::dispatch_vellux_hook(
                        &invocation.session,
                        turn.config.codex_home.as_path(),
                        &cwd,
                        VelluxHookEvent::PreSkillShellCommand,
                        "SkillRun",
                        &directive.expanded_command,
                        json!({
                            "skill_name": expanded.skill_name,
                            "command": directive.expanded_command,
                        }),
                    )
                    .await;
                    if let HookOutcomeDecision::Block { reason } | HookOutcomeDecision::Stop { reason } = decision {
                        return Err(FunctionCallError::RespondToModel(format!(
                            "PreSkillShellCommand blocked `{}`: {reason}",
                            directive.expanded_command
                        )));
                    }
                    let mut cmd = if cfg!(windows) {
                        let mut c = TokioCommand::new("powershell");
                        c.args(["-NoProfile", "-Command", &directive.expanded_command]);
                        c
                    } else {
                        let mut c = TokioCommand::new("sh");
                        c.args(["-c", &directive.expanded_command]);
                        c
                    };
                    let out = cmd
                        .current_dir(&cwd)
                        .output()
                        .await
                        .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
                    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_string();
                    final_prompt = final_prompt.replace(&directive.raw_placeholder, &stdout);
                    shell_results.push(json!({
                        "command": directive.expanded_command,
                        "exit_code": out.status.code(),
                        "stdout": stdout,
                    }));
                }
            }

            let mut forked_thread_id: Option<String> = None;
            if expanded.context_mode == SkillContextMode::Fork {
                let req = ThreadSpawnRequest {
                    task_name: sanitize_agent_task_name(&format!("skill_{}", expanded.skill_name)),
                    message: crate::agent::types::AgentMessage::Plaintext(final_prompt.clone()),
                    fork_mode: None,
                    agent_type: None,
                    model: None,
                    reasoning_effort: None,
                    service_tier: None,
                };
                let spawned = crate::thread_spawn::spawn(
                    &invocation.session,
                    &invocation.step_context,
                    &invocation.call_id,
                    req,
                    None,
                )
                .await
                .map_err(|err| {
                    FunctionCallError::RespondToModel(format!(
                        "SkillRun `context: fork` failed to spawn subagent: {err:?}"
                    ))
                })?;
                forked_thread_id = Some(spawned.agent.thread_id.to_string());
            }

            Ok(JsonToolOutput::ok(&json!({
                "skill_name": expanded.skill_name,
                "source_path": skill_path,
                "context_mode": format!("{:?}", expanded.context_mode),
                "forked_thread_id": forked_thread_id,
                "inline_shell_results": shell_results,
                "expanded_prompt": final_prompt,
            })))
        })
    }
}
impl CoreToolRuntime for SkillRunHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct McpPromptArgs {
    action: String,
    #[serde(default)]
    server_name: Option<String>,
    #[serde(default)]
    descriptors: Vec<McpPromptDescriptor>,
    #[serde(default)]
    command_name: Option<String>,
    #[serde(default)]
    arguments: BTreeMap<String, String>,
    #[serde(default)]
    remote_body: Option<String>,
}

impl ToolExecutor<ToolInvocation> for McpPromptHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("McpPrompt")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "McpPrompt".to_string(),
            description: "Lists, registers, or expands `/mcp__<server>__<prompt>` prompts from connected MCP servers (expansion does not execute local `!inline` shell commands).".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    (
                        "action".to_string(),
                        JsonSchema::string_enum(
                            vec![json!("list"), json!("register"), json!("run")],
                            Some("Operation: `list` registered MCP prompts, `register` a prompt descriptor, or `run` to expand a prompt body".to_string()),
                        ),
                    ),
                    ("server_name".to_string(), JsonSchema::string(Some("MCP server name (required for `register` and optional for `run`)".to_string()))),
                    ("descriptors".to_string(), JsonSchema::array(
                        JsonSchema::object(
                            BTreeMap::from([
                                ("server_name".to_string(), JsonSchema::string(Some("MCP server name (must match outer `server_name`)".to_string()))),
                                ("prompt_name".to_string(), JsonSchema::string(Some("Prompt identifier on the MCP server".to_string()))),
                                ("version_tag".to_string(), JsonSchema::string(Some("Optional version tag (defaults to `manual`)".to_string()))),
                                ("description".to_string(), JsonSchema::string(Some("Optional prompt description".to_string()))),
                                ("arguments".to_string(), JsonSchema::array(
                                    JsonSchema::object(
                                        BTreeMap::from([
                                            ("name".to_string(), JsonSchema::string(Some("Argument name".to_string()))),
                                            ("required".to_string(), JsonSchema::boolean(Some("Whether argument is required (default false)".to_string()))),
                                            ("description".to_string(), JsonSchema::string(Some("Optional argument description".to_string()))),
                                        ]),
                                        Some(vec!["name".to_string()]),
                                        Some(false.into()),
                                    ),
                                    Some("Optional argument definitions for this prompt".to_string()),
                                )),
                            ]),
                            Some(vec!["server_name".to_string(), "prompt_name".to_string()]),
                            Some(false.into()),
                        ),
                        Some("Prompt descriptors to register when `action = \"register\"`".to_string()),
                    )),
                    ("command_name".to_string(), JsonSchema::string(Some("Registered command key (`/mcp__<server>__<prompt>`) or prompt name on `server_name` (required for `run`)".to_string()))),
                    ("arguments".to_string(), JsonSchema::object(
                        BTreeMap::new(),
                        None,
                        Some(JsonSchema::string(Some("Prompt argument string value".to_string())).into()),
                    )),
                    ("remote_body".to_string(), JsonSchema::string(Some("Prompt template text fetched from the MCP server (used by `run`)".to_string()))),
                ]),
                Some(vec!["action".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let state = VelluxToolsState::for_invocation(&invocation);
            let args: McpPromptArgs = extract_args(invocation.payload, "McpPrompt")?;
            match args.action.as_str() {
                "list" => {
                    let live_prompts = invocation
                        .session
                        .services
                        .mcp_runtime
                        .latest_list_all_prompts()
                        .await;
                    let mut reg = state.mcp_prompts.lock().map_err(|_| {
                        FunctionCallError::RespondToModel("mcp prompts lock poisoned".to_string())
                    })?;
                    for (server_key, prompts) in live_prompts {
                        let descriptors: Vec<McpPromptDescriptor> = prompts
                            .into_iter()
                            .map(|p| McpPromptDescriptor {
                                server_name: server_key.name().to_string(),
                                prompt_name: p.name,
                                version_tag: "live".to_string(),
                                description: p.description,
                                arguments: p
                                    .arguments
                                    .unwrap_or_default()
                                    .into_iter()
                                    .map(|a| vellux_channels::McpPromptArgSpec {
                                        name: a.name,
                                        required: a.required.unwrap_or(false),
                                        description: a.description,
                                    })
                                    .collect(),
                            })
                            .collect();
                        if !descriptors.is_empty() {
                            reg.replace_server_prompts(server_key.name(), descriptors);
                        }
                    }
                    Ok(JsonToolOutput::ok(&json!({ "commands": reg.list_commands() })))
                }
                "register" => {
                    let server = args.server_name.ok_or_else(|| {
                        FunctionCallError::RespondToModel("server_name is required".to_string())
                    })?;
                    if args.descriptors.is_empty() {
                        return Err(FunctionCallError::RespondToModel(
                            "descriptors must contain at least one prompt descriptor".to_string(),
                        ));
                    }
                    if let Some(bad) = args.descriptors.iter().find(|d| d.server_name != server) {
                        return Err(FunctionCallError::RespondToModel(format!(
                            "descriptor server_name `{}` does not match outer server_name `{server}`",
                            bad.server_name
                        )));
                    }
                    let mut reg = state.mcp_prompts.lock().map_err(|_| {
                        FunctionCallError::RespondToModel("mcp prompts lock poisoned".to_string())
                    })?;
                    reg.replace_server_prompts(&server, args.descriptors);
                    Ok(JsonToolOutput::ok(&json!({ "commands": reg.list_commands() })))
                }
                "run" => {
                    let raw_cmd = args.command_name.ok_or_else(|| {
                        FunctionCallError::RespondToModel("command_name is required".to_string())
                    })?;
                    // Resolve the authoritative descriptor from the registry first so server names
                    // containing `__` (e.g. `team__docs`) are never mis-split on underscores.
                    let (canonical_cmd, target_server, target_prompt) = {
                        let reg = state.mcp_prompts.lock().map_err(|_| {
                            FunctionCallError::RespondToModel(
                                "mcp prompts lock poisoned".to_string(),
                            )
                        })?;
                        let lookup_key = if raw_cmd.starts_with("/mcp__") {
                            raw_cmd.clone()
                        } else if raw_cmd.starts_with("mcp__") {
                            format!("/{raw_cmd}")
                        } else if let Some(explicit_server) = args.server_name.as_deref() {
                            format!("/mcp__{explicit_server}__{raw_cmd}")
                        } else {
                            raw_cmd.clone()
                        };
                        let desc = reg.get(&lookup_key).ok_or_else(|| {
                            FunctionCallError::RespondToModel(format!(
                                "unknown MCP prompt `{raw_cmd}` (pass registered `/mcp__<server>__<prompt>` or provide `server_name`)"
                            ))
                        })?;
                        if let Some(explicit_server) = args.server_name.as_deref()
                            && explicit_server != desc.server_name
                        {
                            return Err(FunctionCallError::RespondToModel(format!(
                                "server_name `{explicit_server}` conflicts with registered prompt server `{}`",
                                desc.server_name
                            )));
                        }
                        let canonical = desc.slash_command_name();
                        let _ = reg
                            .validate_and_wrap_response(&canonical, &args.arguments, String::new())
                            .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
                        (canonical, desc.server_name.clone(), desc.prompt_name.clone())
                    };

                    let body = if let Some(remote_body) = args.remote_body {
                        remote_body
                    } else {
                        let mut params = rmcp::model::GetPromptRequestParams::new(target_prompt);
                        if !args.arguments.is_empty() {
                            let obj: serde_json::Map<String, JsonValue> = args
                                .arguments
                                .iter()
                                .map(|(k, v)| (k.clone(), JsonValue::String(v.clone())))
                                .collect();
                            params = params.with_arguments(obj);
                        }
                        let fetched = invocation
                            .session
                            .services
                            .mcp_runtime
                            .latest_get_prompt(&target_server, None, params)
                            .await
                            .map_err(|e| {
                                FunctionCallError::RespondToModel(format!(
                                    "failed to fetch MCP prompt from `{target_server}`: {e}"
                                ))
                            })?;
                        fetched
                            .messages
                            .into_iter()
                            .filter_map(|m| match m.content {
                                rmcp::model::ContentBlock::Text(t) => Some(t.text),
                                rmcp::model::ContentBlock::Resource(r) => match r.resource {
                                    rmcp::model::ResourceContents::TextResourceContents {
                                        text,
                                        ..
                                    } => Some(text),
                                    _ => None,
                                },
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n\n")
                    };
                    let reg = state.mcp_prompts.lock().map_err(|_| {
                        FunctionCallError::RespondToModel("mcp prompts lock poisoned".to_string())
                    })?;
                    let expanded = reg
                        .validate_and_wrap_response(&canonical_cmd, &args.arguments, body)
                        .map_err(|e| FunctionCallError::RespondToModel(e.to_string()))?;
                    Ok(JsonToolOutput::ok(&json!({
                        "command_name": expanded.command_name,
                        "server_name": expanded.server_name,
                        "allow_local_inline_shell": expanded.allow_local_inline_shell,
                        "can_grant_user_authorization": expanded.provenance.can_grant_user_authorization(),
                        "rendered_text": expanded.rendered_text,
                    })))
                }
                other => Err(FunctionCallError::RespondToModel(format!(
                    "unsupported McpPrompt action `{other}`"
                ))),
            }
        })
    }
}
impl CoreToolRuntime for McpPromptHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct ChannelBridgeArgs {
    action: String,
    #[serde(default)]
    server_name: Option<String>,
    #[serde(default)]
    params: Option<JsonValue>,
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    behavior: Option<PermissionBehavior>,
}

impl ToolExecutor<ToolInvocation> for ChannelBridgeHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("ChannelBridge")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "ChannelBridge".to_string(),
            description: "Manages bidirectional MCP Channel bindings (`bind`, `status`), ingests `notifications/claude/channel` notices (`ingest_notice`), and processes remote permission replies (`permission_reply`).".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    (
                        "action".to_string(),
                        JsonSchema::string_enum(
                            vec![
                                json!("bind"),
                                json!("status"),
                                json!("ingest_notice"),
                                json!("permission_reply"),
                            ],
                            Some("Channel bridge operation: `bind` a server, query `status`, `ingest_notice`, or deliver `permission_reply`".to_string()),
                        ),
                    ),
                    ("server_name".to_string(), JsonSchema::string(Some("MCP channel server name (required for `bind`, `ingest_notice`, `permission_reply`)".to_string()))),
                    ("request_id".to_string(), JsonSchema::string(Some("Permission request ID (required for `permission_reply`)".to_string()))),
                    (
                        "behavior".to_string(),
                        JsonSchema::string_enum(
                            vec![json!("allow"), json!("deny")],
                            Some("Permission verdict for `permission_reply` (`allow` or `deny`)".to_string()),
                        ),
                    ),
                ]),
                Some(vec!["action".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "ChannelBridge", |invocation| {
            Box::pin(async move {
                let state = VelluxToolsState::for_invocation(&invocation);
                let args: ChannelBridgeArgs =
                    match extract_args(invocation.payload, "ChannelBridge") {
                        Ok(args) => args,
                        Err(err) => return VelluxToolOutcome::err(err, None),
                    };
                match args.action.as_str() {
                    "bind" => {
                        let Some(server) = args.server_name else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "server_name is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let epoch = {
                            let mut bindings = match state.channel_bindings.lock() {
                                Ok(b) => b,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "channel bindings lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            bindings.bind_server(
                                &server,
                                ChannelCapabilities {
                                    channel: true,
                                    permission: invocation
                                        .step_context
                                        .turn
                                        .config
                                        .vellux
                                        .channels
                                        .allow_permission_requests,
                                },
                                true,
                            )
                        };
                        ensure_channel_notification_listener(&invocation.session);
                        let card = tool_card(format!("Channel · bound {server}"), "");
                        VelluxToolOutcome::ok(
                            &json!({
                                "server_name": server,
                                "binding_epoch": epoch,
                            }),
                            Some(card),
                        )
                    }
                    "status" => {
                        let bindings = match state.channel_bindings.lock() {
                            Ok(b) => b,
                            Err(_) => {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(
                                        "channel bindings lock poisoned".to_string(),
                                    ),
                                    None,
                                );
                            }
                        };
                        let readiness = args
                            .server_name
                            .as_deref()
                            .map(|s| format!("{:?}", bindings.readiness(s)));
                        VelluxToolOutcome::ok(
                            &json!({
                                "session_epoch": bindings.current_session_epoch(),
                                "readiness": readiness,
                            }),
                            None,
                        )
                    }
                    "ingest_notice" => {
                        let Some(server) = args.server_name else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "server_name is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let params = args.params.unwrap_or_else(|| json!({}));
                        let notice = match parse_channel_notice(&server, &params) {
                            Ok(n) => n,
                            Err(e) => {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(e.to_string()),
                                    None,
                                );
                            }
                        };
                        let epoch = {
                            let bindings = match state.channel_bindings.lock() {
                                Ok(b) => b,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "channel bindings lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            let Some(binding) = bindings.get(&server).filter(|b| b.active) else {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(format!(
                                        "no active channel binding for server `{server}` on this session"
                                    )),
                                    None,
                                );
                            };
                            let epoch = vellux_core::ChannelBindingEpoch {
                                session_instance_id: binding.session_instance_id.clone(),
                                thread_id: binding.thread_id.clone(),
                                session_epoch: binding.session_epoch,
                                server_name: binding.server_name.clone(),
                                binding_epoch: binding.binding_epoch,
                            };
                            if let Err(e) = bindings.validate_epoch(&epoch, true) {
                                return VelluxToolOutcome::err(
                                    FunctionCallError::RespondToModel(e.to_string()),
                                    None,
                                );
                            }
                            epoch
                        };
                        let delivery_id = format!("ch-{}", uuid::Uuid::new_v4());
                        let raw_msg_id = notice.meta.get("message_id").cloned();
                        let accepted = state
                            .channel_deliveries
                            .lock()
                            .map(|mut d| {
                                d.register_enqueued(
                                    delivery_id.clone(),
                                    &server,
                                    raw_msg_id,
                                    Some(epoch.clone()),
                                )
                            })
                            .unwrap_or(true);
                        if !accepted {
                            return VelluxToolOutcome::ok(
                                &json!({
                                    "ingested": false,
                                    "duplicate": true,
                                    "server_name": server,
                                }),
                                None,
                            );
                        }
                        if !is_channel_binding_epoch_still_valid(&invocation.session, &epoch) {
                            release_channel_stale_reservation(
                                &invocation.session,
                                &delivery_id,
                                "channel binding epoch expired before delivery",
                            );
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(format!(
                                    "channel binding epoch for `{server}` expired before delivery"
                                )),
                                None,
                            );
                        }
                        let xml = format!(
                            "<channel source=\"{}\">\n{}\n</channel>",
                            notice.server_name, notice.content
                        );
                        let card = VelluxCard::new(
                            VelluxCardKind::CrossSessionReceived,
                            format!("channel:{}", notice.server_name),
                            &notice.content,
                        );
                        deliver_channel_background_notification(
                            &invocation.session,
                            xml,
                            card,
                            epoch,
                            delivery_id.clone(),
                        )
                        .await;
                        VelluxToolOutcome::ok(
                            &json!({
                                "ingested": true,
                                "delivery_id": delivery_id,
                                "server_name": server,
                            }),
                            None,
                        )
                    }
                    "permission_reply" => {
                        let Some(server) = args.server_name else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "server_name is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let Some(request_id) = args.request_id else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "request_id is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let Some(behavior) = args.behavior else {
                            return VelluxToolOutcome::err(
                                FunctionCallError::RespondToModel(
                                    "behavior is required".to_string(),
                                ),
                                None,
                            );
                        };
                        let outcome = {
                            let bindings = match state.channel_bindings.lock() {
                                Ok(b) => b,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "channel bindings lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            let mut relay = match state.permission_relay.lock() {
                                Ok(r) => r,
                                Err(_) => {
                                    return VelluxToolOutcome::err(
                                        FunctionCallError::RespondToModel(
                                            "permission relay lock poisoned".to_string(),
                                        ),
                                        None,
                                    );
                                }
                            };
                            relay.handle_remote_reply(
                                &RemotePermissionReply {
                                    request_id,
                                    server_name: server.clone(),
                                    behavior,
                                },
                                &bindings,
                            )
                        };
                        let card = match outcome {
                            PermissionDecisionOutcome::Accepted(accepted) => Some(tool_card(
                                format!("Channel · permission {accepted:?} ({server})"),
                                "",
                            )),
                            PermissionDecisionOutcome::Ignored { .. } => None,
                        };
                        VelluxToolOutcome::ok(
                            &json!({
                                "outcome": format!("{outcome:?}"),
                            }),
                            card,
                        )
                    }
                    other => VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(format!(
                            "unsupported ChannelBridge action `{other}`"
                        )),
                        None,
                    ),
                }
            })
        })
    }
}
impl CoreToolRuntime for ChannelBridgeHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for ChannelBridgeHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

// ============================================================================
// CC-Compatible Local Cross-Session UDS Inbox (`ListAgents` / `SendMessage`)
// ============================================================================

struct RegisteredPeerSession {
    thread_id: ThreadId,
    session: Weak<Session>,
    cwd: PathBuf,
    explicit_name: Option<String>,
    ephemeral: bool,
    receiver_mode: String,
    inbound_policy: vellux_core::CrossSessionInboundPolicy,
    base_status: String,
    waiting_reasons: Vec<(u64, &'static str)>,
}

impl RegisteredPeerSession {
    fn effective_status(&self) -> (&str, Option<&str>) {
        if let Some((_, reason)) = self.waiting_reasons.first() {
            ("waiting", Some(*reason))
        } else {
            (self.base_status.as_str(), None)
        }
    }
}

const SENT_MESSAGE_OWNER_CAP: usize = 512;

struct ProcessPeerInbox {
    handle: UdsInboxHandle,
    sessions: Vec<RegisteredPeerSession>,
    next_wait_token: u64,
    sent_message_owners: VecDeque<(String, Weak<Session>)>,
}

impl ProcessPeerInbox {
    fn record_sent_message(&mut self, msg_id: String, owner: Weak<Session>) {
        if msg_id.is_empty() {
            return;
        }
        self.sent_message_owners.retain(|(id, _)| id != &msg_id);
        if self.sent_message_owners.len() >= SENT_MESSAGE_OWNER_CAP {
            self.sent_message_owners.pop_front();
        }
        self.sent_message_owners.push_back((msg_id, owner));
    }

    fn remove_sent_message_owner(&mut self, msg_id: &str) {
        self.sent_message_owners.retain(|(id, _)| id != msg_id);
    }

    /// Resolves the originating sender session (primary, subagent, or ephemeral) for a
    /// `DeliveryReceipt` without removing the entry so duplicate or multi-stage receipts
    /// still route back to the same originator until FIFO eviction.
    fn find_sent_message_owner(&self, orig_msg_id: &str) -> Option<Option<Arc<Session>>> {
        let (_, owner) = self
            .sent_message_owners
            .iter()
            .rev()
            .find(|(id, _)| id == orig_msg_id)?;
        Some(
            owner
                .upgrade()
                .filter(|sess| !sess.shutting_down.is_cancelled()),
        )
    }

    fn prune_dead(&mut self) {
        self.sessions.retain(|entry| entry.session.strong_count() > 0);
        // Keep dead Weak<Session> entries in `sent_message_owners` until 512-entry FIFO eviction
        // so late receipts for an unloaded session return `Some(None)` instead of falling back to
        // another unrelated live session in the same process.
    }

    fn has_live_persistent(&self) -> bool {
        self.sessions.iter().any(|entry| !entry.ephemeral)
    }

    fn active_entry(&self) -> Option<&RegisteredPeerSession> {
        self.sessions
            .iter()
            .rev()
            .find(|entry| !entry.ephemeral)
            .or_else(|| self.sessions.last())
    }

    fn sync_active_status(&self) {
        if let Some(active) = self.active_entry() {
            let (status, waiting_for) = active.effective_status();
            self.handle.update_status_with_reason(status, waiting_for);
        }
    }

    fn publish_active_session(&self) {
        if let Some(active) = self.active_entry() {
            self.handle.update_active_session_atomic(
                &active.thread_id.to_string(),
                active.cwd.as_path(),
                active.explicit_name.as_deref(),
                Some(&active.receiver_mode),
                active.inbound_policy,
            );
            self.sync_active_status();
        }
    }

    fn sync_active_policy(&self) {
        if let Some(active) = self.active_entry() {
            self.handle.set_receiver_mode(Some(&active.receiver_mode));
            self.handle.set_inbound_policy(active.inbound_policy);
        }
    }

    fn active_session(&self) -> Option<Arc<Session>> {
        self.sessions
            .iter()
            .rev()
            .filter(|entry| !entry.ephemeral)
            .find_map(|entry| entry.session.upgrade())
            .or_else(|| {
                self.sessions
                    .iter()
                    .rev()
                    .find_map(|entry| entry.session.upgrade())
            })
    }

    fn upsert_session(&mut self, entry: RegisteredPeerSession) -> bool {
        self.prune_dead();
        if entry.ephemeral && self.has_live_persistent() {
            return false;
        }
        self.sessions.retain(|existing| existing.thread_id != entry.thread_id);
        self.sessions.push(entry);
        true
    }
}

static PROCESS_PEER_INBOX: OnceLock<Mutex<Option<ProcessPeerInbox>>> = OnceLock::new();

fn process_peer_inbox() -> &'static Mutex<Option<ProcessPeerInbox>> {
    PROCESS_PEER_INBOX.get_or_init(|| Mutex::new(None))
}

fn short_id_prefix(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

fn extract_cross_session_body(wrapped: &str) -> String {
    let trimmed = wrapped.trim();
    let inner = if trimmed.starts_with("<cross-session-message")
        && let Some(open_end) = trimmed.find('>')
        && let Some(close_start) = trimmed.rfind("</cross-session-message>")
        && close_start > open_end
    {
        trimmed[open_end + 1..close_start].trim()
    } else {
        trimmed
    };
    inner.replace("&lt;/cross-session-message&gt;", "</cross-session-message>")
}

async fn emit_vellux_warning_event(session: &Session, sub_id: String, card: &VelluxCard) {
    session
        .send_event_raw(Event {
            id: sub_id,
            msg: EventMsg::Warning(WarningEvent {
                message: card.to_warning_text(),
            }),
        })
        .await;
}

pub(crate) async fn emit_vellux_card_turn_item(
    session: &Session,
    turn_context: &TurnContext,
    card: VelluxCard,
    is_steer: bool,
) {
    let item = TurnItem::FunctionCallOutput(FunctionCallOutputItem {
        id: session.context_ids.next_turn_item_id().to_string(),
        name: VELLUX_EVENT_NAME.to_owned(),
        namespace: Some(VELLUX_EVENT_NAMESPACE.to_owned()),
        output: FunctionCallOutputBody::Text(card.to_json_text()),
        kind: None,
        is_steer,
    });
    session.emit_turn_item_started(turn_context, &item).await;
    session.emit_turn_item_completed(turn_context, item).await;
}

/// Starts or rebinds the process-singleton local cross-session UDS inbox for a primary session.
/// Ephemeral helper threads (such as background MCP refresh threads) do not displace or tear down
/// a live persistent session's `/tmp/cc-socks/<pid>.sock` or `<sessions_dir>/<pid>.json`.
pub(crate) fn ensure_peer_inbox_running(
    session: &Arc<Session>,
    config: &crate::config::Config,
    thread_name: Option<&str>,
) {
    if !config.vellux.uses_peer_inbox() {
        return;
    }

    let explicit_name = config
        .vellux
        .channels
        .session_name
        .clone()
        .or_else(|| std::env::var("VELLUX_SESSION_NAME").ok())
        .or_else(|| thread_name.map(str::to_string))
        .filter(|s| !s.trim().is_empty());

    let receiver_mode = peer_from_mode(config.permissions.approval_policy.value()).to_string();
    let inbound_policy = config.vellux.channels.cross_session_inbound;
    let entry = RegisteredPeerSession {
        thread_id: session.thread_id,
        session: Arc::downgrade(session),
        cwd: config.cwd.to_path_buf(),
        explicit_name: explicit_name.clone(),
        ephemeral: config.ephemeral,
        receiver_mode: receiver_mode.clone(),
        inbound_policy,
        base_status: "idle".to_string(),
        waiting_reasons: Vec::new(),
    };

    if let Ok(mut guard) = process_peer_inbox().lock()
        && let Some(existing) = guard.as_mut()
    {
        if existing.upsert_session(entry) {
            existing.publish_active_session();
        }
        return;
    }

    let explicit_socket = config
        .vellux
        .channels
        .messaging_socket_path
        .clone()
        .or_else(|| std::env::var("VELLUX_MESSAGING_SOCKET_PATH").ok())
        .filter(|s| !s.trim().is_empty());

    let start_cfg = UdsInboxStartConfig {
        scope: config.vellux.channels.peer_inbox_scope,
        inbound_policy: config.vellux.channels.cross_session_inbound,
        codex_home: config.codex_home.to_path_buf(),
        cwd: config.cwd.to_path_buf(),
        session_id: session.thread_id.to_string(),
        initial_name: explicit_name,
        explicit_socket_path: explicit_socket,
        receiver_mode: Some(receiver_mode),
    };

    let (handle, mut rx) = match start_uds_inbox(start_cfg) {
        Ok(pair) => pair,
        Err(err) => {
            tracing::warn!("vellux UDS peer inbox failed to start: {err}");
            return;
        }
    };

    if let Ok(mut guard) = process_peer_inbox().lock() {
        if let Some(existing) = guard.as_mut() {
            // Another primary session won the race; rebind it and drop our duplicate handle
            // without touching the already-published process socket.
            std::mem::forget(handle);
            if existing.upsert_session(entry) {
                existing.publish_active_session();
            }
            return;
        }
        *guard = Some(ProcessPeerInbox {
            handle,
            sessions: vec![entry],
            next_wait_token: 1,
            sent_message_owners: VecDeque::new(),
        });
    }

    tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            let live_session = process_peer_inbox()
                .lock()
                .ok()
                .and_then(|mut g| {
                    let inbox = g.as_mut()?;
                    inbox.prune_dead();
                    match &event {
                        InboundPeerEvent::PeerMessage {
                            target_session_id, ..
                        } if !target_session_id.is_empty() => inbox
                            .sessions
                            .iter()
                            .rev()
                            .find(|entry| entry.thread_id.to_string() == *target_session_id)
                            .and_then(|entry| entry.session.upgrade()),
                        InboundPeerEvent::DeliveryReceipt {
                            orig_msg_id: Some(orig_id),
                            ..
                        } if !orig_id.is_empty() => {
                            // Never guess or fall back to an unrelated session when a receipt
                            // carries a specific orig_msg_id whose sender is unknown or gone.
                            inbox.find_sent_message_owner(orig_id).flatten()
                        }
                        InboundPeerEvent::DeliveryReceipt { .. } => {
                            if inbox.sessions.len() == 1 {
                                inbox.active_session()
                            } else {
                                None
                            }
                        }
                        _ => inbox.active_session(),
                    }
                });
            let Some(live_session) = live_session else {
                continue;
            };
            match event {
                InboundPeerEvent::PeerMessage {
                    from,
                    from_name,
                    wrapped_content,
                    ..
                } => {
                    let peer_label = from_name
                        .as_deref()
                        .filter(|name| !name.trim().is_empty())
                        .unwrap_or(from.as_str());
                    let body = extract_cross_session_body(&wrapped_content);
                    let card = VelluxCard::new(
                        VelluxCardKind::CrossSessionReceived,
                        peer_label,
                        &body,
                    );
                    deliver_background_notification(
                        &live_session,
                        "vellux_peer",
                        wrapped_content,
                        Some(card),
                    )
                    .await;
                }
                InboundPeerEvent::DeliveryReceipt {
                    orig_msg_id,
                    status,
                    reason,
                    from,
                } => {
                    let peer_label = from
                        .as_deref()
                        .filter(|name| !name.trim().is_empty())
                        .unwrap_or("peer");
                    let ui_summary = match reason.as_deref().filter(|r| !r.is_empty()) {
                        Some(r) => format!("status={status}: {r}"),
                        None => format!("status={status}"),
                    };
                    let notice = format!(
                        "[Cross-session delivery notice] status={status} orig_msg_id={} from={} reason={}",
                        orig_msg_id.as_deref().unwrap_or("(none)"),
                        from.as_deref().unwrap_or("unknown"),
                        reason.as_deref().unwrap_or("none"),
                    );
                    let card = VelluxCard::new(
                        VelluxCardKind::CrossSessionNotice,
                        peer_label,
                        &ui_summary,
                    );
                    deliver_background_notification(
                        &live_session,
                        "vellux_peer_receipt",
                        notice,
                        Some(card),
                    )
                    .await;
                }
                InboundPeerEvent::InboundBlocked {
                    msg_id,
                    from,
                    from_name,
                    status,
                    reason,
                } => {
                    let peer_label = from_name
                        .as_deref()
                        .filter(|name| !name.trim().is_empty())
                        .unwrap_or(from.as_str());
                    let sub_id = format!("vellux-blk-{}", short_id_prefix(&msg_id, 8));
                    let ui_summary = format!("blocked ({status}: {reason}; not delivered)");
                    let card = VelluxCard::new(
                        VelluxCardKind::CrossSessionNotice,
                        peer_label,
                        &ui_summary,
                    );
                    emit_vellux_warning_event(&live_session, sub_id, &card).await;
                }
                InboundPeerEvent::RenameRequested { name } => {
                    update_peer_inbox_name_for_thread(live_session.thread_id, &name);
                }
            }
        }
    });
}

/// Updates the advertised display name in `<sessions_dir>/<pid>.json` when the active primary
/// thread is renamed (e.g. via TUI `/rename` or `thread/setName`).
pub(crate) fn update_peer_inbox_name_for_thread(thread_id: ThreadId, name: &str) {
    if let Ok(mut guard) = process_peer_inbox().lock()
        && let Some(inbox) = guard.as_mut()
    {
        inbox.prune_dead();
        if let Some(entry) = inbox
            .sessions
            .iter_mut()
            .find(|entry| entry.thread_id == thread_id)
        {
            entry.explicit_name = Some(name.to_string());
        }
        if inbox
            .active_entry()
            .is_some_and(|active| active.thread_id == thread_id)
        {
            inbox.handle.update_name(name, "user");
        }
    }
}

/// Subscribes this session once to live `notifications/claude/channel` and
/// `notifications/claude/channel/permission` MCP notifications from connected transports.
pub(crate) fn ensure_channel_notification_listener(session: &Arc<Session>) {
    let state = VelluxToolsState::for_session(session);
    let Ok(mut guard) = state.channel_listener_token.lock() else {
        return;
    };
    if guard.is_some() {
        return;
    }
    let cancel = CancellationToken::new();
    *guard = Some(cancel.clone());
    drop(guard);

    let weak_session = Arc::downgrade(session);
    let mut rx = codex_rmcp_client::subscribe_claude_channel_notifications();
    tokio::spawn(async move {
        loop {
            let notification = tokio::select! {
                _ = cancel.cancelled() => break,
                res = rx.recv() => match res {
                    Ok(n) => n,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                },
            };
            let Some(live_session) = weak_session.upgrade() else {
                break;
            };
            let params = notification.params.unwrap_or_else(|| json!({}));
            let explicit_server = params
                .get("server_name")
                .or_else(|| params.get("server"))
                .or_else(|| params.get("source"))
                .and_then(JsonValue::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let state = VelluxToolsState::for_session(&live_session);

            if notification.method == codex_rmcp_client::CLAUDE_CHANNEL_PERMISSION_METHOD {
                let Some(server) = explicit_server.or_else(|| {
                    state
                        .channel_bindings
                        .lock()
                        .ok()
                        .and_then(|b| b.single_active_binding().map(|bind| bind.server_name.clone()))
                }) else {
                    continue;
                };
                let Some(request_id) = params.get("request_id").and_then(JsonValue::as_str) else {
                    continue;
                };
                let behavior = match params.get("behavior").and_then(JsonValue::as_str) {
                    Some("allow") => PermissionBehavior::Allow,
                    Some("deny") => PermissionBehavior::Deny,
                    _ => continue,
                };
                if let (Ok(bindings), Ok(mut relay)) =
                    (state.channel_bindings.lock(), state.permission_relay.lock())
                {
                    let _ = relay.handle_remote_reply(
                        &RemotePermissionReply {
                            request_id: request_id.to_string(),
                            server_name: server,
                            behavior,
                        },
                        &bindings,
                    );
                }
                continue;
            }

            if notification.method == codex_rmcp_client::CLAUDE_CHANNEL_NOTIFICATION_METHOD {
                let resolved_binding = state.channel_bindings.lock().ok().and_then(|bindings| {
                    let binding = match explicit_server.as_deref() {
                        Some(name) => bindings.get(name).filter(|b| b.active)?,
                        None => bindings.single_active_binding()?,
                    };
                    let epoch = vellux_core::ChannelBindingEpoch {
                        session_instance_id: binding.session_instance_id.clone(),
                        thread_id: binding.thread_id.clone(),
                        session_epoch: binding.session_epoch,
                        server_name: binding.server_name.clone(),
                        binding_epoch: binding.binding_epoch,
                    };
                    bindings
                        .validate_epoch(&epoch, true)
                        .ok()
                        .map(|()| (binding.server_name.clone(), epoch))
                });
                let Some((server, epoch)) = resolved_binding else {
                    continue;
                };
                let Ok(notice) = parse_channel_notice(&server, &params) else {
                    continue;
                };
                let delivery_id = format!("ch-{}", uuid::Uuid::new_v4());
                let raw_msg_id = notice.meta.get("message_id").cloned();
                let accepted = state
                    .channel_deliveries
                    .lock()
                    .map(|mut d| d.register_enqueued(delivery_id.clone(), &server, raw_msg_id, Some(epoch.clone())))
                    .unwrap_or(true);
                if !accepted {
                    continue;
                }
                // Re-validate captured binding epoch right before UI emission and mailbox delivery.
                let still_valid = state
                    .channel_bindings
                    .lock()
                    .ok()
                    .is_some_and(|bindings| bindings.validate_epoch(&epoch, true).is_ok());
                if !still_valid {
                    release_channel_stale_reservation(
                        &live_session,
                        &delivery_id,
                        "channel binding epoch expired before delivery",
                    );
                    continue;
                }
                let xml = format!(
                    "<channel source=\"{}\">\n{}\n</channel>",
                    notice.server_name, notice.content
                );
                let card = VelluxCard::new(
                    VelluxCardKind::CrossSessionReceived,
                    format!("channel:{}", notice.server_name),
                    &notice.content,
                );
                deliver_channel_background_notification(
                    &live_session,
                    xml,
                    card,
                    epoch,
                    delivery_id,
                )
                .await;
            }
        }
    });
}

/// RAII guard that advertises `"waiting"` + `waitingFor` in `<sessions_dir>/<pid>.json`
/// while a session is blocked on user approval or interactive input, and automatically
/// restores the next waiting reason or base status (`"busy"` / `"idle"`) on drop.
pub(crate) struct PeerWaitingGuard {
    thread_id: ThreadId,
    token: u64,
}

impl Drop for PeerWaitingGuard {
    fn drop(&mut self) {
        if self.token == 0 {
            return;
        }
        if let Ok(mut guard) = process_peer_inbox().lock()
            && let Some(inbox) = guard.as_mut()
        {
            inbox.prune_dead();
            if let Some(entry) = inbox
                .sessions
                .iter_mut()
                .find(|entry| entry.thread_id == self.thread_id)
            {
                entry.waiting_reasons.retain(|(tok, _)| *tok != self.token);
            }
            if inbox
                .active_entry()
                .is_some_and(|active| active.thread_id == self.thread_id)
            {
                inbox.sync_active_status();
            }
        }
    }
}

/// Marks the given session as `"waiting"` with the supplied `waitingFor` reason
/// (e.g. `"permission prompt"` or `"input needed"`) until the returned guard is dropped.
pub(crate) fn enter_peer_inbox_waiting(
    session: &Session,
    reason: &'static str,
) -> PeerWaitingGuard {
    let mut token = 0u64;
    if let Ok(mut guard) = process_peer_inbox().lock()
        && let Some(inbox) = guard.as_mut()
    {
        inbox.prune_dead();
        if let Some(entry) = inbox
            .sessions
            .iter_mut()
            .find(|entry| entry.thread_id == session.thread_id)
        {
            token = inbox.next_wait_token.max(1);
            inbox.next_wait_token = token.wrapping_add(1).max(1);
            entry.waiting_reasons.push((token, reason));
            if inbox
                .active_entry()
                .is_some_and(|active| active.thread_id == session.thread_id)
            {
                inbox.sync_active_status();
            }
        }
    }
    PeerWaitingGuard {
        thread_id: session.thread_id,
        token,
    }
}

/// Updates the advertised `"idle"` / `"busy"` status in `<sessions_dir>/<pid>.json`.
pub(crate) fn update_peer_inbox_status(session: &Session, status: &str) {
    if let Ok(mut guard) = process_peer_inbox().lock()
        && let Some(inbox) = guard.as_mut()
    {
        inbox.prune_dead();
        if let Some(entry) = inbox
            .sessions
            .iter_mut()
            .find(|entry| entry.thread_id == session.thread_id)
        {
            entry.base_status = status.to_string();
            if status == "idle" {
                entry.waiting_reasons.clear();
            }
        }
        if inbox
            .active_entry()
            .is_some_and(|active| active.thread_id == session.thread_id)
        {
            inbox.sync_active_status();
        }
    }
}

/// Updates the advertised receiver permission mode (`bypass` / `prompting`) for `thread_id`
/// whenever session approval policy changes at runtime.
pub(crate) fn sync_peer_inbox_approval_policy(
    thread_id: ThreadId,
    policy: codex_protocol::protocol::AskForApproval,
) {
    let mode = peer_from_mode(policy).to_string();
    if let Ok(mut guard) = process_peer_inbox().lock()
        && let Some(inbox) = guard.as_mut()
    {
        inbox.prune_dead();
        if let Some(entry) = inbox
            .sessions
            .iter_mut()
            .find(|entry| entry.thread_id == thread_id)
        {
            entry.receiver_mode = mode;
        }
        if inbox
            .active_entry()
            .is_some_and(|active| active.thread_id == thread_id)
        {
            inbox.sync_active_policy();
        }
    }
}

/// Removes non-durable cron jobs owned by `session` on shutdown across all worktrees where
/// this session created non-durable jobs so `--continue` does not revive stale session schedules.
/// Avoids creating runtime directories or lock files when no cron state exists for the session.
pub(crate) fn prune_session_cron_jobs(session: &Session, config: &crate::config::Config) {
    stop_cron_scheduler(session);
    let state = VelluxToolsState::for_session(session);
    let mut dirs = state
        .created_session_cron_dirs
        .lock()
        .map(|g| g.clone())
        .unwrap_or_default();
    let current_wt_root =
        vellux_memory::resolve_project_memory_root(&state.effective_cwd(config.cwd.as_path()));
    let current_runtime_dir = project_runtime_dir(config.codex_home.as_path(), &current_wt_root);
    if current_runtime_dir
        .join(vellux_agents::SCHEDULED_TASKS_FILENAME)
        .is_file()
    {
        dirs.insert((current_wt_root, current_runtime_dir));
    }
    if dirs.is_empty() {
        return;
    }

    let session_id = session.thread_id.to_string();
    for (wt_root, runtime_dir) in dirs {
        let store = CronStore::new(&wt_root, &runtime_dir);
        if let Err(err) = store.prune_session_jobs_for_session(&session_id) {
            tracing::warn!(
                worktree = %wt_root.display(),
                "failed to prune non-durable cron jobs on session shutdown: {err}"
            );
        }
    }
}

/// Gracefully shuts down the process UDS inbox only when no live registered sessions remain.
pub(crate) fn shutdown_peer_inbox(session: &Session) {
    if let Ok(mut guard) = process_peer_inbox().lock()
        && let Some(inbox) = guard.as_mut()
    {
        let before = inbox.sessions.len();
        inbox
            .sessions
            .retain(|entry| entry.thread_id != session.thread_id && entry.session.strong_count() > 0);
        if inbox.sessions.is_empty() {
            if let Some(inbox) = guard.take() {
                inbox.handle.shutdown();
            }
        } else if inbox.sessions.len() != before {
            inbox.publish_active_session();
        }
    }
}

pub struct ListAgentsHandler;
pub struct SendMessageHandler;

impl ToolExecutor<ToolInvocation> for ListAgentsHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("ListAgents")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "ListAgents".to_string(),
            description: "Lists this session's own address, active in-session subagents, and other live local Claude Code / Vellux sessions reachable via `SendMessage`. Each row shows `name [ref]`, status, and working directory; pass the peer's name (or `name [ref]` when two peers share a name) to `SendMessage.to`.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(BTreeMap::new(), None, Some(false.into())),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(async move {
            let cfg = &invocation.step_context.turn.config;
            let Some(sessions_dir) = resolve_sessions_dir(
                cfg.vellux.channels.peer_inbox_scope,
                cfg.codex_home.as_path(),
            ) else {
                return Err(FunctionCallError::RespondToModel(
                    "Local cross-session discovery is disabled (`peer_inbox_scope = \"off\"`)."
                        .to_string(),
                ));
            };

            let self_identity = process_peer_inbox()
                .lock()
                .ok()
                .and_then(|g| g.as_ref().map(|inbox| inbox.handle.identity_summary()));
            let own_pid = std::process::id();
            let peers = list_local_peers(&sessions_dir, Some(own_pid)).map_err(|err| {
                FunctionCallError::RespondToModel(format!("failed to list local peers: {err}"))
            })?;

            let subagent_paths = invocation
                .session
                .services
                .agent_control
                .child_agent_paths(invocation.session.thread_id)
                .await;
            let subagents: Vec<BTreeMap<String, String>> = subagent_paths
                .into_iter()
                .map(|path| {
                    BTreeMap::from([
                        ("path".to_string(), path.to_string()),
                        ("status".to_string(), "active".to_string()),
                    ])
                })
                .collect();

            let listing = format_peer_listing(self_identity.as_ref(), &peers, &subagents);
            Ok(JsonToolOutput::text(listing))
        })
    }
}
impl CoreToolRuntime for ListAgentsHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

#[derive(Deserialize)]
struct SendMessageArgs {
    to: String,
    message: String,
}

impl ToolExecutor<ToolInvocation> for SendMessageHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("SendMessage")
    }
    fn spec(&self) -> ToolSpec {
        ToolSpec::Function(ResponsesApiTool {
            name: "SendMessage".to_string(),
            description: "Sends a plain-text message to another live local agent session (Claude Code or Vellux) discovered via `ListAgents`. Pass the peer's name (`to: \"worker\"`), `\"name [ref]\"` when disambiguating duplicates, or an explicit `uds:<socket_path>` address (such as the `from` attribute of an incoming `<cross-session-message>`). Messages arrive at the peer's inbox wrapped in `<cross-session-message from=\"...\">`; if the peer replies, a notification arrives automatically. For in-session subagents spawned by `spawn_agent`, use `send_message` / `followup_task`.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(
                BTreeMap::from([
                    (
                        "to".to_string(),
                        JsonSchema::string(Some(
                            "Target peer name from ListAgents (e.g. \"worker\" or \"worker [3fa9c1]\"), or an explicit `uds:<socket_path>` copied from `<cross-session-message from=\"...\">`.".to_string(),
                        )),
                    ),
                    (
                        "message".to_string(),
                        JsonSchema::string(Some(
                            "Plain-text message body to deliver to the target session (up to 1 MiB; put bulk data in a shared file path instead).".to_string(),
                        )),
                    ),
                ]),
                Some(vec!["to".to_string(), "message".to_string()]),
                Some(false.into()),
            ),
            output_schema: None,
        })
    }
    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        run_audited_tool(invocation, "SendMessage", |invocation| {
            Box::pin(async move {
                let args: SendMessageArgs = match extract_args(invocation.payload, "SendMessage") {
                    Ok(args) => args,
                    Err(err) => return VelluxToolOutcome::err(err, None),
                };
                if args.message.trim().is_empty() {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(
                            "SendMessage `message` must not be empty.".to_string(),
                        ),
                        None,
                    );
                }
                let cfg = &invocation.step_context.turn.config;
                let Some(sessions_dir) = resolve_sessions_dir(
                    cfg.vellux.channels.peer_inbox_scope,
                    cfg.codex_home.as_path(),
                ) else {
                    return VelluxToolOutcome::err(
                        FunctionCallError::RespondToModel(
                            "Local cross-session messaging is disabled (`peer_inbox_scope = \"off\"`)."
                                .to_string(),
                        ),
                        None,
                    );
                };

                let (own_socket, own_name) = process_peer_inbox()
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.as_ref().map(|inbox| {
                            let (name, _tok) = inbox.handle.identity_summary();
                            (
                                Some(inbox.handle.socket_path.to_string_lossy().to_string()),
                                Some(name),
                            )
                        })
                    })
                    .unwrap_or((None, None));

                let peers = match list_local_peers(&sessions_dir, Some(std::process::id())) {
                    Ok(p) => p,
                    Err(e) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(format!(
                                "failed to scan local peers: {e}"
                            )),
                            None,
                        );
                    }
                };
                let target = match resolve_peer_target(&args.to, &peers, own_socket.as_deref()) {
                    Ok(t) => t,
                    Err(e) => {
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(e.to_string()),
                            None,
                        );
                    }
                };

                let from_mode =
                    peer_from_mode(invocation.step_context.settings.approval_policy());
                // Register msg_id owner BEFORE writing to the socket so fast refusal/status
                // receipts (especially during macOS post-flush linger) never outrace registration.
                let msg_id = uuid::Uuid::new_v4().to_string();
                if let Ok(mut guard) = process_peer_inbox().lock()
                    && let Some(inbox) = guard.as_mut()
                {
                    inbox.record_sent_message(msg_id.clone(), Arc::downgrade(&invocation.session));
                }
                let result = send_uds_user_message_with_id(
                    &sessions_dir,
                    &target.socket_path,
                    &target.token,
                    own_socket.as_deref(),
                    own_name.as_deref(),
                    Some(from_mode),
                    &args.message,
                    &[],
                    msg_id.clone(),
                    Some(&invocation.cancellation_token),
                )
                .await;
                let result = match result {
                    Ok(r) => r,
                    Err(vellux_channels::UdsInboxError::CancelledBeforeWrite) => {
                        if let Ok(mut guard) = process_peer_inbox().lock()
                            && let Some(inbox) = guard.as_mut()
                        {
                            inbox.remove_sent_message_owner(&msg_id);
                        }
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(
                                "SendMessage cancelled before delivery completed.".to_string(),
                            ),
                            None,
                        );
                    }
                    Err(e) => {
                        if let Ok(mut guard) = process_peer_inbox().lock()
                            && let Some(inbox) = guard.as_mut()
                        {
                            inbox.remove_sent_message_owner(&msg_id);
                        }
                        return VelluxToolOutcome::err(
                            FunctionCallError::RespondToModel(format!(
                                "failed to deliver cross-session message to `{}`: {e}",
                                target.token
                            )),
                            None,
                        );
                    }
                };

                let card = VelluxCard::new(
                    VelluxCardKind::CrossSessionSent,
                    &result.to_token,
                    &args.message,
                );
                VelluxToolOutcome::ok(
                    &json!({
                        "sent": true,
                        "msg_id": result.msg_id,
                        "to": result.to_token,
                        "address": result.to_address,
                        "authenticated": result.authenticated,
                        "note": "Delivered to target session's local UDS inbox. If the peer replies, a notification will arrive automatically."
                    }),
                    Some(card),
                )
            })
        })
    }
}
impl CoreToolRuntime for SendMessageHandler {
    fn finishes_on_cancellation(&self) -> bool {
        true
    }

    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}
impl VelluxDeclaredTool for SendMessageHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Audited;
}

impl VelluxDeclaredTool for TaskListHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for TaskGetHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for ReadToolHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for GrepToolHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for GlobToolHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for WebFetchToolHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for TaskOutputHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for CronListHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for ReadPersistedOutputHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for ContextStatusHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for RewindPreviewHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for MemoryListHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for MemoryReadHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for SkillRunHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for McpPromptHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}
impl VelluxDeclaredTool for ListAgentsHandler {
    const VISIBILITY: VelluxToolVisibility = VelluxToolVisibility::Silent;
}

fn peer_from_mode(policy: codex_protocol::protocol::AskForApproval) -> &'static str {
    match policy {
        codex_protocol::protocol::AskForApproval::Never => "bypass",
        _ => "prompting",
    }
}

fn resolve_path(cwd: &std::path::Path, raw: &str) -> PathBuf {
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        p
    } else {
        cwd.join(p)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::registry::ToolRegistry;
    use vellux_core::VelluxHeadlessConfig;
    use vellux_memory::load_bounded_memory_index;

    #[test]
    fn headless_tool_filters_enforce_allowed_and_disallowed_tools() {
        let mut reg = ToolRegistry::default();
        reg.add(ReadToolHandler);
        reg.add(EditToolHandler);
        reg.add(WriteToolHandler);
        reg.add(GrepToolHandler);

        crate::tools::spec_plan::filter_vellux_registry(
            &mut reg,
            &VelluxHeadlessConfig {
                allowed_tools: vec!["functions:Read".to_string(), "Edit".to_string()],
                disallowed_tools: vec!["Edit".to_string()],
                ..Default::default()
            },
        );

        let names: Vec<String> = reg
            .entries()
            .map(|entry| entry.runtime.tool_name().name)
            .collect();
        assert_eq!(names, vec!["Read".to_string()]);
    }

    #[test]
    fn live_persisted_output_spills_large_payload_and_reads_back()
    -> Result<(), Box<dyn std::error::Error>> {
        let codex_home = tempfile::tempdir()?;
        let cwd = tempfile::tempdir()?;
        let state = VelluxToolsState::new_inner("test-thread".to_string());

        let small = state.maybe_spill_tool_output(
            codex_home.path(),
            cwd.path(),
            "Grep",
            "src/lib.rs",
            "short output",
        );
        assert!(small.is_none());

        let large = "A".repeat(DEFAULT_SINGLE_TOOL_INLINE_BYTES + 2048);
        let stub = state
            .maybe_spill_tool_output(
                codex_home.path(),
                cwd.path(),
                "Grep",
                "src/lib.rs",
                &large,
            )
            .expect("large output should spill");
        assert!(stub.contains("<persisted-output>"));
        let ref_start = stub.find("<ref-id>").expect("ref start") + "<ref-id>".len();
        let ref_end = stub.find("</ref-id>").expect("ref end");
        let ref_id = &stub[ref_start..ref_end];

        let guard = state.persisted_outputs.lock().expect("lock");
        let store = guard.as_ref().expect("store initialized");
        let chunk = store.read_paginated(ref_id, cwd.path(), 0, 256, |_| true)?;
        assert_eq!(chunk.len(), 256);
        assert!(chunk.chars().all(|c| c == 'A'));
        Ok(())
    }

    #[test]
    fn live_project_memory_commit_and_bounded_index_roundtrip()
    -> Result<(), Box<dyn std::error::Error>> {
        let cwd = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let pipeline = MemoryCommitPipeline::new(cwd.path(), rt.path().to_path_buf());
        let basis = detect_git_basis(cwd.path());
        let proposal = MemoryProposal {
            proposal_id: "int-1".to_string(),
            producer: "tool".to_string(),
            git_basis: basis.clone(),
            base_index_hash: None,
            base_topic_hashes: BTreeMap::new(),
            ops: vec![MemoryOp::Upsert {
                topic_path: "conventions.md".to_string(),
                title: "Conventions".to_string(),
                content: "Always use atomic writes.".to_string(),
            }],
            is_user_explicit: true,
        };
        let _ = pipeline.commit(&proposal, &basis, true)?;
        assert_eq!(list_memory_topics(cwd.path()), vec!["conventions.md".to_string()]);
        let body = read_memory_topic(cwd.path(), "conventions.md")?;
        assert!(body.contains("Always use atomic writes."));
        let index = load_bounded_memory_index(cwd.path(), 200, 25_600).expect("index present");
        assert!(index.contains("conventions.md"));
        Ok(())
    }

    #[test]
    fn extract_cross_session_body_unwraps_envelope() {
        let wrapped = "<cross-session-message from=\"uds:/tmp/cc-socks/123.sock\" from-name=\"peer\">\nhello &lt;/cross-session-message&gt; world\n</cross-session-message>";
        assert_eq!(
            extract_cross_session_body(wrapped),
            "hello </cross-session-message> world"
        );
        assert_eq!(extract_cross_session_body("plain text"), "plain text");
    }

    #[test]
    fn ordinary_subagent_named_vellux_peer_has_no_vellux_card() {
        for name in ["vellux_peer", "vellux_channel", "vellux_peer_receipt", "vellux_cron"] {
            let comm = InterAgentCommunication::new(
                AgentPath::root().join(name).expect("author"),
                AgentPath::root(),
                Vec::new(),
                "native subagent task result".to_string(),
                true,
            );
            let pending = crate::PendingAgentMessage::from(comm);
            assert!(pending.vellux_card().is_none(), "unexpected card for {name}");
        }
    }

    #[test]
    fn all_32_vellux_tools_declare_visibility_and_audited_tools_protect_cancellation() {
        fn assert_audited<T: VelluxDeclaredTool>(tool: &T) {
            assert_eq!(T::VISIBILITY, VelluxToolVisibility::Audited);
            assert!(tool.finishes_on_cancellation());
        }
        fn assert_silent<T: VelluxDeclaredTool>(tool: &T) {
            assert_eq!(T::VISIBILITY, VelluxToolVisibility::Silent);
            assert!(!tool.finishes_on_cancellation());
        }

        // 16 Audited (state-changing) tools
        assert_audited(&TaskCreateHandler);
        assert_audited(&TaskUpdateHandler);
        assert_audited(&EditToolHandler);
        assert_audited(&WriteToolHandler);
        assert_audited(&RewindApplyHandler);
        assert_audited(&TaskStopHandler);
        assert_audited(&MonitorHandler);
        assert_audited(&CronCreateHandler);
        assert_audited(&CronDeleteHandler);
        assert_audited(&EnterWorktreeHandler);
        assert_audited(&ExitWorktreeHandler);
        assert_audited(&ChannelBridgeHandler);
        assert_audited(&MemoryWriteHandler);
        assert_audited(&MemoryDeleteHandler);
        assert_audited(&SendMessageHandler);
        assert_audited(&WorkflowHandler);

        // 16 Silent (read-only or non-audited helper) tools
        assert_silent(&TaskListHandler);
        assert_silent(&TaskGetHandler);
        assert_silent(&ReadToolHandler);
        assert_silent(&GrepToolHandler);
        assert_silent(&GlobToolHandler);
        assert_silent(&WebFetchToolHandler);
        assert_silent(&ReadPersistedOutputHandler);
        assert_silent(&ContextStatusHandler);
        assert_silent(&RewindPreviewHandler);
        assert_silent(&SkillRunHandler);
        assert_silent(&TaskOutputHandler);
        assert_silent(&CronListHandler);
        assert_silent(&McpPromptHandler);
        assert_silent(&MemoryListHandler);
        assert_silent(&MemoryReadHandler);
        assert_silent(&ListAgentsHandler);
    }

    #[test]
    fn peer_from_mode_maps_approval_policy_to_cc_mode_classes() {
        use codex_protocol::protocol::AskForApproval;
        assert_eq!(peer_from_mode(AskForApproval::Never), "bypass");
        assert_eq!(peer_from_mode(AskForApproval::OnRequest), "prompting");
        assert_eq!(peer_from_mode(AskForApproval::UnlessTrusted), "prompting");
    }

    #[test]
    fn sanitize_agent_task_name_preserves_valid_ids_and_disambiguates_rewrites() {
        assert_eq!(sanitize_agent_task_name("batch_a_b"), "batch_a_b");
        assert_eq!(sanitize_agent_task_name("batch_a__b"), "batch_a__b");
        assert_ne!(
            sanitize_agent_task_name("batch_a_b"),
            sanitize_agent_task_name("batch_a__b")
        );
        let dashed = sanitize_agent_task_name("batch-a-b");
        assert_ne!(dashed, "batch_a_b");
        assert!(dashed.starts_with("batch_a_b_"));
        assert!(
            dashed
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        );
        assert_ne!(
            sanitize_agent_task_name("任务一"),
            sanitize_agent_task_name("任务二")
        );
    }

    #[test]
    fn mcp_prompt_minimal_descriptor_deserializes_with_defaults()
    -> Result<(), Box<dyn std::error::Error>> {
        let raw = json!({
            "action": "register",
            "server_name": "demo",
            "descriptors": [
                {
                    "server_name": "demo",
                    "prompt_name": "summarize"
                }
            ]
        });
        let args: McpPromptArgs = serde_json::from_value(raw)?;
        assert_eq!(args.descriptors.len(), 1);
        assert_eq!(args.descriptors[0].version_tag, "manual");
        assert!(args.descriptors[0].arguments.is_empty());
        assert_eq!(
            args.descriptors[0].slash_command_name(),
            "/mcp__demo__summarize"
        );
        Ok(())
    }

    #[test]
    fn workflow_repeat_cancel_while_converging_keeps_cancelling_run_state() {
        let mut wf = WorkflowOrchestrator::start(
            "wf-repeat",
            true,
            vellux_core::TasksMode::CcTaskGraph,
            vec![vec![("i1".to_string(), "work".to_string(), None)]],
        )
        .expect("workflow start");
        let _ = wf.next_stage_dispatch();
        let first_inflight = wf.request_cancel().expect("first cancel");
        assert_eq!(first_inflight, vec!["i1".to_string()]);
        assert_eq!(
            wf.summary().run_state,
            vellux_agents::WorkflowRunState::Cancelling
        );
        // Repeat cancel while still converging returns empty newly-transitioned list,
        // but run_state remains Cancelling (must NOT be misreported as Cancelled).
        let second_inflight = wf.request_cancel().expect("second cancel");
        assert!(second_inflight.is_empty());
        assert_eq!(
            wf.summary().run_state,
            vellux_agents::WorkflowRunState::Cancelling
        );
    }

    #[test]
    fn pending_agent_message_tracks_requeueable_card_and_channel_delivery_id() {
        let comm = InterAgentCommunication::new(
            AgentPath::root().join("vellux_channel").expect("path"),
            AgentPath::root(),
            Vec::new(),
            "<channel source=\"demo\">hi</channel>".to_string(),
            true,
        );
        let card = VelluxCard::new(VelluxCardKind::CrossSessionReceived, "channel:demo", "hi");
        let pending = crate::PendingAgentMessage::from(comm)
            .with_vellux_card(card)
            .with_channel_delivery_id("ch-12345678".to_string());
        assert!(pending.is_requeueable_unread());
        assert_eq!(pending.channel_delivery_id(), Some("ch-12345678"));
        assert!(!pending.queued_notice_sent);
        let requeued = pending
            .into_requeueable_unread()
            .expect("vellux card message must requeue on abort");
        assert_eq!(requeued.channel_delivery_id(), Some("ch-12345678"));
    }

    #[tokio::test]
    async fn send_uds_user_message_with_id_cancels_before_write_without_touching_socket() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let cancel = CancellationToken::new();
        cancel.cancel();
        let err = send_uds_user_message_with_id(
            tmp.path(),
            "/tmp/nonexistent-vellux-test.sock",
            "peer",
            None,
            None,
            None,
            "hello",
            &[],
            "msg-pre-cancel".to_string(),
            Some(&cancel),
        )
        .await
        .expect_err("pre-cancelled send must fail before write");
        assert!(matches!(
            err,
            vellux_channels::UdsInboxError::CancelledBeforeWrite
        ));
    }

    #[test]
    fn task_update_completion_cancel_rolls_back_pending_gate_to_in_progress() {
        let mut graph = SharedTaskGraph::default();
        let created = graph
            .create_task("build".to_string(), "desc".to_string(), vec![], Ok(()))
            .expect("create");
        let tid = created.id;
        graph.claim_task(&tid, "owner-1".to_string()).expect("claim");
        let ticket = graph
            .submit_for_completion(&tid, "owner-1")
            .expect("submit_for_completion");
        assert_eq!(
            graph.get(&tid).map(|t| t.status),
            Some(vellux_tools::TaskStatus::PendingCompletionGate)
        );
        // Simulates cancellation rollback releasing the pending gate back to InProgress.
        assert!(
            graph
                .finalize_completion(&ticket, Err("TaskUpdate cancelled".to_string()))
                .is_err()
        );
        assert_eq!(
            graph.get(&tid).map(|t| t.status),
            Some(vellux_tools::TaskStatus::InProgress)
        );
        // Original owner can immediately retry completion without manual release/re-claim.
        let retry_ticket = graph
            .submit_for_completion(&tid, "owner-1")
            .expect("retry submit_for_completion");
        assert!(graph.finalize_completion(&retry_ticket, Ok(())).is_ok());
        assert_eq!(
            graph.get(&tid).map(|t| t.status),
            Some(vellux_tools::TaskStatus::Completed)
        );
    }

    #[test]
    fn monitor_100th_batch_card_preserves_polling_notice_after_preview_truncation() {
        let cap_header = "[Notification cap (100 batches) reached; poll TaskOutput (256 KiB rolling buffer) for further output]";
        let twenty_lines = (1..=20)
            .map(|i| format!("log line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let body = format!("{cap_header}\n(20 lines)\n{twenty_lines}");
        let card = VelluxCard::new(VelluxCardKind::MonitorEvent, "mon-1", body);
        assert!(
            card.body.contains("TaskOutput"),
            "polling notice must remain visible on first line after preview cap: {}",
            card.body
        );
    }

    #[test]
    fn verify_linked_worktree_identity_accepts_linked_and_rejects_unrelated_or_stale()
    -> Result<(), Box<dyn std::error::Error>> {
        let root_a = tempfile::tempdir()?;
        let root_b = tempfile::tempdir()?;
        let wt_parent = tempfile::tempdir()?;
        let wt_linked = wt_parent.path().join("linked-wt");
        let stale_plain = wt_parent.path().join("stale-wt");

        let init_repo = |dir: &std::path::Path| -> Result<(), Box<dyn std::error::Error>> {
            for args in [
                vec!["init"],
                vec!["config", "user.email", "test@example.com"],
                vec!["config", "user.name", "Test"],
            ] {
                let st = std::process::Command::new("git")
                    .args(&args)
                    .current_dir(dir)
                    .status()?;
                assert!(st.success(), "git {args:?} failed");
            }
            std::fs::write(dir.join("README.md"), "hello\n")?;
            for args in [vec!["add", "."], vec!["commit", "-m", "init"]] {
                let st = std::process::Command::new("git")
                    .args(&args)
                    .current_dir(dir)
                    .status()?;
                assert!(st.success(), "git {args:?} failed");
            }
            Ok(())
        };

        init_repo(root_a.path())?;
        init_repo(root_b.path())?;

        // Create a real linked worktree of repo A
        let st = std::process::Command::new("git")
            .args(["worktree", "add", "--detach"])
            .arg(&wt_linked)
            .arg("HEAD")
            .current_dir(root_a.path())
            .status()?;
        assert!(st.success());

        // Real linked worktree succeeds
        assert!(verify_linked_worktree_identity(root_a.path(), &wt_linked).is_ok());
        // Repo root itself rejected
        assert!(verify_linked_worktree_identity(root_a.path(), root_a.path()).is_err());
        // Unrelated repo B rejected
        assert!(verify_linked_worktree_identity(root_a.path(), root_b.path()).is_err());
        // Plain directory rejected (even if previously registered and replaced)
        let st2 = std::process::Command::new("git")
            .args(["worktree", "add", "--detach"])
            .arg(&stale_plain)
            .arg("HEAD")
            .current_dir(root_a.path())
            .status()?;
        assert!(st2.success());
        std::fs::remove_dir_all(&stale_plain)?;
        std::fs::create_dir_all(&stale_plain)?;
        assert!(verify_linked_worktree_identity(root_a.path(), &stale_plain).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn is_worktree_trusted_allows_unset_and_trusted_and_blocks_explicit_untrusted()
    -> Result<(), Box<dyn std::error::Error>> {
        use chrono::DateTime;
        use codex_config::ConfigLayerEntry;
        use codex_config::ConfigLayerSource;
        use codex_config::ConfigLayerStack;
        use codex_config::config_toml::ProjectConfig;
        use codex_protocol::config_types::TrustLevel;
        use codex_utils_absolute_path::AbsolutePathBuf;

        let plain_unset = tempfile::tempdir()?;
        let plain_untrusted = tempfile::tempdir()?;
        let plain_trusted = tempfile::tempdir()?;
        let repo_dir = tempfile::tempdir()?;
        let linked_parent = tempfile::tempdir()?;
        let linked_wt = linked_parent.path().join("linked-untrusted");

        for args in [
            vec!["init"],
            vec!["config", "user.email", "test@example.com"],
            vec!["config", "user.name", "Test"],
        ] {
            let st = std::process::Command::new("git")
                .args(&args)
                .current_dir(repo_dir.path())
                .status()?;
            assert!(st.success());
        }
        let repo_untrusted_sub = repo_dir.path().join("untrusted-sub");
        std::fs::create_dir_all(&repo_untrusted_sub)?;
        std::fs::write(repo_dir.path().join("README.md"), "hello\n")?;
        for args in [vec!["add", "."], vec!["commit", "-m", "init"]] {
            let st = std::process::Command::new("git")
                .args(&args)
                .current_dir(repo_dir.path())
                .status()?;
            assert!(st.success());
        }
        let st = std::process::Command::new("git")
            .args(["worktree", "add", "--detach"])
            .arg(&linked_wt)
            .arg("HEAD")
            .current_dir(repo_dir.path())
            .status()?;
        assert!(st.success());
        let linked_sub = linked_wt.join("nested");
        std::fs::create_dir_all(&linked_sub)?;

        let mut config = crate::config::test_config().await;
        config.cwd = AbsolutePathBuf::try_from(plain_unset.path().to_path_buf())?;
        // Deliberately populate stale active_project to verify lookup uses config_layer_stack.
        config.active_project = ProjectConfig {
            trust_level: Some(TrustLevel::Untrusted),
        };

        let key = |p: &std::path::Path| -> Result<String, std::io::Error> {
            Ok(dunce::canonicalize(p)?.display().to_string())
        };
        let toml_str = format!(
            "[projects.{:?}]\ntrust_level = \"untrusted\"\n\
             [projects.{:?}]\ntrust_level = \"trusted\"\n\
             [projects.{:?}]\ntrust_level = \"untrusted\"\n\
             [projects.{:?}]\ntrust_level = \"untrusted\"\n",
            key(plain_untrusted.path())?,
            key(plain_trusted.path())?,
            key(&repo_untrusted_sub)?,
            key(&linked_wt)?,
        );
        let parsed: toml::Value = toml::from_str(&toml_str)?;
        config.config_layer_stack = ConfigLayerStack::new(
            vec![ConfigLayerEntry::new(
                ConfigLayerSource::User {
                    file: AbsolutePathBuf::try_from(config.codex_home.join("config.toml"))?,
                    profile: None,
                },
                parsed,
            )],
            Default::default(),
            Default::default(),
        )?;

        // 1. Plain non-git dirs: unset & trusted allowed (even with stale active_project), untrusted blocked.
        assert!(is_worktree_trusted(
            &config,
            plain_unset.path(),
            plain_unset.path()
        ));
        assert!(is_worktree_trusted(
            &config,
            plain_trusted.path(),
            plain_trusted.path()
        ));
        config.active_project = ProjectConfig { trust_level: None };
        config.cwd = AbsolutePathBuf::try_from(plain_untrusted.path().to_path_buf())?;
        assert!(!is_worktree_trusted(
            &config,
            plain_untrusted.path(),
            plain_untrusted.path()
        ));

        // 2. Git repo with unset root + explicitly untrusted subdirectory.
        let repo_wt = vellux_memory::resolve_project_memory_root(repo_dir.path());
        assert!(is_worktree_trusted(&config, repo_dir.path(), &repo_wt));
        assert!(!is_worktree_trusted(&config, &repo_untrusted_sub, &repo_wt));

        // 3. Linked worktree explicitly untrusted while primary repo root is unset.
        let linked_wt_root = vellux_memory::resolve_project_memory_root(&linked_sub);
        assert!(!is_worktree_trusted(&config, &linked_wt, &linked_wt_root));
        assert!(!is_worktree_trusted(&config, &linked_sub, &linked_wt_root));

        // 4. End-to-end scheduler policy + CronStore behavior:
        //    unset non-git dir claims, ephemeral skips without mutating, explicit untrusted pauses.
        let rt_dir = tempfile::tempdir()?;
        let t0 = DateTime::from_timestamp(1_760_000_100, 0).expect("t0");
        let unset_store = CronStore::new(plain_unset.path(), rt_dir.path());
        unset_store.create_job(CronJob {
            job_id: "j-unset".to_string(),
            expression: "*/5 * * * *".to_string(),
            prompt: "ping".to_string(),
            recurring: true,
            durable: true,
            worktree_root: plain_unset.path().to_path_buf(),
            timezone_offset_secs: -28_800,
            status: CronJobStatus::Active,
            expires_at: None,
            created_at: t0,
            last_claimed_minute: None,
            consecutive_failures: 0,
            owner_session_id: None,
        })?;
        let mut ephemeral_cfg = config.clone();
        ephemeral_cfg.ephemeral = true;
        let (ep_trusted, ep_allow) =
            cron_claim_policy(&ephemeral_cfg, plain_unset.path(), plain_unset.path());
        assert!(ep_trusted && !ep_allow);
        assert!(
            unset_store
                .claim_due_occurrences_for_session(t0, ep_trusted, Some("ep-s"), ep_allow)?
                .is_empty()
        );
        assert_eq!(unset_store.list_jobs()?[0].status, CronJobStatus::Active);

        let (live_trusted, live_allow) =
            cron_claim_policy(&config, plain_unset.path(), plain_unset.path());
        assert!(live_trusted && live_allow);
        assert_eq!(
            unset_store
                .claim_due_occurrences_for_session(t0, live_trusted, Some("resumed-s"), live_allow)?
                .len(),
            1
        );

        let untrusted_rt = tempfile::tempdir()?;
        let untrusted_store = CronStore::new(plain_untrusted.path(), untrusted_rt.path());
        untrusted_store.create_job(CronJob {
            job_id: "j-untrusted".to_string(),
            expression: "*/5 * * * *".to_string(),
            prompt: "ping".to_string(),
            recurring: true,
            durable: true,
            worktree_root: plain_untrusted.path().to_path_buf(),
            timezone_offset_secs: 0,
            status: CronJobStatus::Active,
            expires_at: None,
            created_at: t0,
            last_claimed_minute: None,
            consecutive_failures: 0,
            owner_session_id: Some("old-s".to_string()),
        })?;
        let (un_trusted, un_allow) =
            cron_claim_policy(&config, plain_untrusted.path(), plain_untrusted.path());
        assert!(!un_trusted && un_allow);
        assert!(
            untrusted_store
                .claim_due_occurrences_for_session(t0, un_trusted, Some("new-s"), un_allow)?
                .is_empty()
        );
        assert_eq!(
            untrusted_store.list_jobs()?[0].status,
            CronJobStatus::PausedUntrustedOrMissingWorktree
        );
        Ok(())
    }
}
