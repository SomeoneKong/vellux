use std::collections::BTreeMap;
use std::collections::BTreeSet;

use chrono::DateTime;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use vellux_core::InputProvenance;
use vellux_core::derive_delivery_id;

/// All five background execution sources managed by the unified async task bus.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BackgroundTaskKind {
    Subagent,
    Shell,
    Monitor,
    Cron,
    Workflow,
}

/// Lifecycle state of an execution task (distinct from business tasks and notifications).
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskLifecycleState {
    Running,
    WaitingForBackgroundWork,
    Blocked,
    Stopping,
    Completed,
    Failed,
    Cancelled,
    TimedOut,
    StopOutcomeUncertain,
}

impl TaskLifecycleState {
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed
                | Self::Failed
                | Self::Cancelled
                | Self::TimedOut
                | Self::StopOutcomeUncertain
        )
    }

    #[must_use]
    pub fn as_notification_status(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::WaitingForBackgroundWork => "waiting",
            Self::Blocked => "blocked",
            Self::Stopping => "stopping",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "killed",
            Self::TimedOut => "failed",
            Self::StopOutcomeUncertain => "uncertain",
        }
    }
}

/// Structured parent <-> subagent control messages carried over the native message transport.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentControlMessage {
    AgentMessage {
        text: String,
    },
    ShutdownRequest {
        request_id: String,
        reason: String,
    },
    ShutdownResponse {
        request_id: String,
        approved: bool,
        reason: Option<String>,
    },
    AgentIdle {
        agent_id: String,
        summary: Option<String>,
    },
    AgentBlocked {
        agent_id: String,
        reason: String,
    },
    AgentResumed {
        agent_id: String,
    },
}

/// Tracks active control request IDs so stale/expired responses are safely ignored.
#[derive(Debug, Default, Clone)]
pub struct ControlRequestTracker {
    pending_shutdown_ids: BTreeSet<String>,
}

impl ControlRequestTracker {
    pub fn issue_shutdown(&mut self, request_id: impl Into<String>) {
        self.pending_shutdown_ids.insert(request_id.into());
    }

    /// Returns `true` if `request_id` was active (consumes it); `false` if stale/expired.
    pub fn accept_shutdown_response(&mut self, request_id: &str) -> bool {
        self.pending_shutdown_ids.remove(request_id)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskNotificationUsage {
    pub subagent_tokens: Option<u64>,
    pub tool_uses: Option<u64>,
    pub duration_ms: Option<u64>,
}

/// Structured `<task-notification>` event supporting both intermediate and terminal notifications.
/// Each event has a deterministic `delivery_id` derived from `(parent_thread_id, task_id, attempt_id, event_seq)`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct TaskNotification {
    pub delivery_id: String,
    pub task_id: String,
    pub execution_attempt_id: String,
    pub event_seq: u64,
    pub kind: BackgroundTaskKind,
    pub state: TaskLifecycleState,
    pub is_terminal: bool,
    pub provenance: InputProvenance,
    pub summary: String,
    pub result: Option<String>,
    pub usage: Option<TaskNotificationUsage>,
    pub created_at: DateTime<Utc>,
}

impl TaskNotification {
    /// Renders the canonical `<task-notification>` XML envelope for root session consumption.
    #[must_use]
    pub fn render_xml(&self) -> String {
        let mut out = format!(
            "<task-notification>\n  <task-id>{}</task-id>\n  <delivery-id>{}</delivery-id>\n  <status>{}</status>\n  <summary>{}</summary>\n",
            escape_xml(&self.task_id),
            escape_xml(&self.delivery_id),
            self.state.as_notification_status(),
            escape_xml(&self.summary),
        );
        if let Some(ref result) = self.result {
            out.push_str(&format!("  <result>{}</result>\n", escape_xml(result)));
        }
        if let Some(ref usage) = self.usage {
            out.push_str("  <usage>\n");
            if let Some(t) = usage.subagent_tokens {
                out.push_str(&format!("    <subagent_tokens>{t}</subagent_tokens>\n"));
            }
            if let Some(u) = usage.tool_uses {
                out.push_str(&format!("    <tool_uses>{u}</tool_uses>\n"));
            }
            if let Some(d) = usage.duration_ms {
                out.push_str(&format!("    <duration_ms>{d}</duration_ms>\n"));
            }
            out.push_str("  </usage>\n");
        }
        out.push_str("</task-notification>");
        out
    }
}

fn escape_xml(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Snapshot of one managed background task in the unified registry.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ManagedBackgroundTask {
    pub task_id: String,
    pub execution_attempt_id: String,
    pub parent_thread_id: String,
    pub kind: BackgroundTaskKind,
    pub description: String,
    pub state: TaskLifecycleState,
    pub next_event_seq: u64,
    pub output_buffer: String,
    #[serde(default)]
    pub output_base_offset: usize,
    pub output_truncated: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskOutputChunk {
    pub task_id: String,
    pub state: TaskLifecycleState,
    pub start_offset: usize,
    pub next_offset: usize,
    pub content: String,
    pub output_truncated: bool,
    pub has_more: bool,
}

const MAX_TASK_BUFFER_BYTES: usize = 256 * 1024;

/// Unified registry for background subagents, shells, monitors, cron jobs, and workflows.
/// Supports explicit cursor-based `TaskOutput` reads (safe across retries and multiple readers),
/// intermediate + terminal `<task-notification>` emission, and terminal-state protection.
#[derive(Debug, Default, Clone)]
pub struct UnifiedTaskRegistry {
    tasks: BTreeMap<String, ManagedBackgroundTask>,
}

impl UnifiedTaskRegistry {
    pub fn register(
        &mut self,
        task_id: impl Into<String>,
        execution_attempt_id: impl Into<String>,
        parent_thread_id: impl Into<String>,
        kind: BackgroundTaskKind,
        description: impl Into<String>,
    ) -> &ManagedBackgroundTask {
        let task_id = task_id.into();
        let now = Utc::now();
        self.tasks.insert(
            task_id.clone(),
            ManagedBackgroundTask {
                task_id: task_id.clone(),
                execution_attempt_id: execution_attempt_id.into(),
                parent_thread_id: parent_thread_id.into(),
                kind,
                description: description.into(),
                state: TaskLifecycleState::Running,
                next_event_seq: 1,
                output_buffer: String::new(),
                output_base_offset: 0,
                output_truncated: false,
                created_at: now,
                updated_at: now,
            },
        );
        self.tasks
            .get(&task_id)
            .unwrap_or_else(|| unreachable!("just inserted"))
    }

    pub fn append_output(&mut self, task_id: &str, chunk: &str) -> bool {
        let Some(task) = self.tasks.get_mut(task_id) else {
            return false;
        };
        if task.output_buffer.len().saturating_add(chunk.len()) > MAX_TASK_BUFFER_BYTES {
            let keep = MAX_TASK_BUFFER_BYTES.saturating_sub(chunk.len());
            if keep == 0 {
                let prev_len = task.output_buffer.len();
                task.output_buffer.clear();
                let start = chunk.floor_char_boundary(chunk.len().saturating_sub(MAX_TASK_BUFFER_BYTES));
                task.output_base_offset = task
                    .output_base_offset
                    .saturating_add(prev_len)
                    .saturating_add(start);
                task.output_buffer.push_str(&chunk[start..]);
            } else {
                let drop_at = task
                    .output_buffer
                    .ceil_char_boundary(task.output_buffer.len().saturating_sub(keep));
                task.output_buffer.drain(..drop_at);
                task.output_base_offset = task.output_base_offset.saturating_add(drop_at);
                task.output_buffer.push_str(chunk);
            }
            task.output_truncated = true;
        } else {
            task.output_buffer.push_str(chunk);
        }
        task.updated_at = Utc::now();
        true
    }

    /// Reads output starting from caller-supplied absolute byte cursor (idempotent on retry
    /// and continues advancing even after the 256 KiB rolling buffer wraps).
    #[must_use]
    pub fn read_output(&self, task_id: &str, start_offset: usize) -> Option<TaskOutputChunk> {
        self.read_output_bounded(task_id, start_offset, usize::MAX)
    }

    /// Reads at most `max_bytes` starting from `start_offset` (on valid UTF-8 boundaries) so
    /// incremental tool reads stay below downstream model history truncation budgets and
    /// `next_offset` advances only by the bytes actually returned.
    #[must_use]
    pub fn read_output_bounded(
        &self,
        task_id: &str,
        start_offset: usize,
        max_bytes: usize,
    ) -> Option<TaskOutputChunk> {
        let task = self.tasks.get(task_id)?;
        let buf = task.output_buffer.as_str();
        let rel = start_offset
            .saturating_sub(task.output_base_offset)
            .min(buf.len());
        let safe_rel = buf.floor_char_boundary(rel);
        let max_end = safe_rel.saturating_add(max_bytes).min(buf.len());
        let mut safe_end = buf.floor_char_boundary(max_end);
        // Always advance at least one char when a non-empty buffer remains and max_bytes > 0.
        if safe_end == safe_rel && safe_rel < buf.len() && max_bytes > 0 {
            safe_end = buf.ceil_char_boundary(safe_rel + 1);
        }
        let content = buf[safe_rel..safe_end].to_string();
        Some(TaskOutputChunk {
            task_id: task.task_id.clone(),
            state: task.state,
            start_offset: task.output_base_offset.saturating_add(safe_rel),
            next_offset: task.output_base_offset.saturating_add(safe_end),
            content,
            output_truncated: task.output_truncated,
            has_more: safe_end < buf.len(),
        })
    }

    /// Transitions a non-terminal task to `Stopping`. Returns `false` if already terminal.
    pub fn request_stop(&mut self, task_id: &str) -> bool {
        let Some(task) = self.tasks.get_mut(task_id) else {
            return false;
        };
        if task.state.is_terminal() {
            return false;
        }
        task.state = TaskLifecycleState::Stopping;
        task.updated_at = Utc::now();
        true
    }

    /// Emits an intermediate or terminal `<task-notification>`.
    /// Late intermediate notifications cannot resurrect an already-terminal task.
    pub fn emit_notification(
        &mut self,
        task_id: &str,
        new_state: TaskLifecycleState,
        summary: impl Into<String>,
        result: Option<String>,
        usage: Option<TaskNotificationUsage>,
    ) -> Option<TaskNotification> {
        let task = self.tasks.get_mut(task_id)?;
        if task.state.is_terminal()
            || (task.state == TaskLifecycleState::Stopping
                && new_state == TaskLifecycleState::Running)
        {
            // Terminal tasks cannot resurrect, and stopping tasks cannot regress back to Running.
            return None;
        }
        let seq = task.next_event_seq;
        task.next_event_seq += 1;
        task.state = new_state;
        task.updated_at = Utc::now();

        let delivery_id = derive_delivery_id(
            &task.parent_thread_id,
            &task.task_id,
            &task.execution_attempt_id,
            seq,
        );
        let provenance = match task.kind {
            BackgroundTaskKind::Subagent => InputProvenance::SubagentReport {
                agent_id: task.task_id.clone(),
            },
            BackgroundTaskKind::Shell => InputProvenance::BackgroundShell {
                task_id: task.task_id.clone(),
            },
            BackgroundTaskKind::Monitor => InputProvenance::MonitorEvent {
                monitor_id: task.task_id.clone(),
            },
            BackgroundTaskKind::Cron => InputProvenance::CronSchedule {
                job_id: task.task_id.clone(),
            },
            BackgroundTaskKind::Workflow => InputProvenance::WorkflowEvent {
                workflow_id: task.task_id.clone(),
            },
        };
        Some(TaskNotification {
            delivery_id,
            task_id: task.task_id.clone(),
            execution_attempt_id: task.execution_attempt_id.clone(),
            event_seq: seq,
            kind: task.kind,
            state: new_state,
            is_terminal: new_state.is_terminal(),
            provenance,
            summary: summary.into(),
            result,
            usage,
            created_at: Utc::now(),
        })
    }

    #[must_use]
    pub fn list(&self) -> Vec<&ManagedBackgroundTask> {
        self.tasks.values().collect()
    }

    #[must_use]
    pub fn get(&self, task_id: &str) -> Option<&ManagedBackgroundTask> {
        self.tasks.get(task_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intermediate_and_terminal_notifications_have_distinct_ids_and_terminal_is_final() {
        let mut reg = UnifiedTaskRegistry::default();
        reg.register(
            "agent-1",
            "attempt-1",
            "parent-1",
            BackgroundTaskKind::Subagent,
            "run test suite",
        );
        reg.append_output("agent-1", "line1\nline2\n");

        let chunk = reg.read_output("agent-1", 0).expect("chunk");
        assert_eq!(chunk.content, "line1\nline2\n");
        let retry_chunk = reg.read_output("agent-1", 0).expect("retry chunk");
        assert_eq!(retry_chunk.content, chunk.content);

        let n1 = reg
            .emit_notification(
                "agent-1",
                TaskLifecycleState::WaitingForBackgroundWork,
                "waiting for cargo test",
                None,
                None,
            )
            .expect("intermediate notification");
        assert!(!n1.is_terminal);
        assert_eq!(n1.event_seq, 1);

        let n2 = reg
            .emit_notification(
                "agent-1",
                TaskLifecycleState::Completed,
                "tests green",
                Some("all 42 passed".to_string()),
                Some(TaskNotificationUsage {
                    subagent_tokens: Some(1200),
                    tool_uses: Some(3),
                    duration_ms: Some(4500),
                }),
            )
            .expect("terminal notification");
        assert!(n2.is_terminal);
        assert_ne!(n1.delivery_id, n2.delivery_id);
        assert!(n2.render_xml().contains("<task-notification>"));
        assert!(n2.render_xml().contains("<status>completed</status>"));

        // Late intermediate notification cannot regress terminal task
        assert!(
            reg.emit_notification(
                "agent-1",
                TaskLifecycleState::Blocked,
                "late blocked",
                None,
                None,
            )
            .is_none()
        );
    }

    #[test]
    fn rolling_buffer_uses_absolute_offsets_so_incremental_polling_never_stalls() {
        let mut reg = UnifiedTaskRegistry::default();
        reg.register("mon-roll", "att-1", "root", BackgroundTaskKind::Monitor, "logs");
        let fill = "a".repeat(MAX_TASK_BUFFER_BYTES);
        assert!(reg.append_output("mon-roll", &fill));
        let c1 = reg.read_output("mon-roll", 0).expect("initial read");
        assert_eq!(c1.next_offset, MAX_TASK_BUFFER_BYTES);

        // Append more bytes past the 256 KiB cap; polling with previous next_offset must return them.
        assert!(reg.append_output("mon-roll", "NEW_LINE_1\n"));
        let c2 = reg
            .read_output("mon-roll", c1.next_offset)
            .expect("post-wrap read");
        assert!(c2.output_truncated);
        assert_eq!(c2.content, "NEW_LINE_1\n");
        assert_eq!(c2.next_offset, MAX_TASK_BUFFER_BYTES + "NEW_LINE_1\n".len());

        // A stale cursor behind the retained window clamps to the current buffer start.
        let c3 = reg.read_output("mon-roll", 0).expect("stale cursor read");
        assert!(c3.start_offset > 0);
        assert!(c3.content.ends_with("NEW_LINE_1\n"));
        assert!(!c3.has_more);

        // Bounded paging over a 96 KiB payload reconstructs the full log without skipping middle data.
        reg.register("mon-paged", "att-2", "root", BackgroundTaskKind::Monitor, "paged");
        let mut payload = "x".repeat(48 * 1024);
        payload.push_str("MIDDLE_ALERT_MARKER");
        payload.push_str(&"y".repeat(48 * 1024));
        assert!(reg.append_output("mon-paged", &payload));
        let mut assembled = String::new();
        let mut cursor = 0;
        loop {
            let page = reg
                .read_output_bounded("mon-paged", cursor, 32 * 1024)
                .expect("page");
            assert!(page.content.len() <= 32 * 1024);
            assembled.push_str(&page.content);
            cursor = page.next_offset;
            if !page.has_more {
                break;
            }
        }
        assert_eq!(assembled, payload);
        assert!(assembled.contains("MIDDLE_ALERT_MARKER"));
    }

    #[test]
    fn stopping_task_cannot_regress_to_running_but_can_finish_terminal() {
        let mut reg = UnifiedTaskRegistry::default();
        reg.register(
            "mon-1",
            "att-1",
            "root",
            BackgroundTaskKind::Monitor,
            "watch",
        );
        assert!(reg.request_stop("mon-1"));
        assert!(
            reg.emit_notification(
                "mon-1",
                TaskLifecycleState::Running,
                "late batch",
                Some("line 1".to_string()),
                None,
            )
            .is_none()
        );
        assert_eq!(
            reg.get("mon-1").map(|t| t.state),
            Some(TaskLifecycleState::Stopping)
        );
        let term = reg
            .emit_notification(
                "mon-1",
                TaskLifecycleState::Cancelled,
                "Monitor exited (Cancelled)",
                Some("line 1".to_string()),
                None,
            )
            .expect("terminal notification after stopping");
        assert!(term.is_terminal);
        assert_eq!(term.state, TaskLifecycleState::Cancelled);
        assert_eq!(
            reg.get("mon-1").map(|t| t.state),
            Some(TaskLifecycleState::Cancelled)
        );
    }

    #[test]
    fn stale_shutdown_response_is_rejected() {
        let mut tracker = ControlRequestTracker::default();
        tracker.issue_shutdown("req-1");
        assert!(tracker.accept_shutdown_response("req-1"));
        assert!(!tracker.accept_shutdown_response("req-1"));
        assert!(!tracker.accept_shutdown_response("req-unknown"));
    }
}
