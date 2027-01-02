//! Projects a turn's items without copying payloads excluded by the requested view.

use super::v2::ThreadItemPayload;
use super::v2::TurnItemsView;
use codex_protocol::models::FunctionCallOutputBody;
use std::borrow::Borrow;

impl TurnItemsView {
    /// Copies only the items included in this view, preserving summary selection order.
    pub fn project_items<T: Borrow<ThreadItemPayload> + Clone>(self, items: &[T]) -> Vec<T> {
        match self {
            Self::NotLoaded => Vec::new(),
            Self::Full => items.to_vec(),
            Self::Summary => {
                let opening = items
                    .iter()
                    .find(|item| {
                        !matches!(
                            (*item).borrow(),
                            ThreadItemPayload::ContextCompaction { .. }
                        )
                    })
                    .filter(|item| Self::is_delivered_prompt((*item).borrow()))
                    .or_else(|| {
                        items.iter().find(|item| {
                            matches!((*item).borrow(), ThreadItemPayload::UserMessage { .. })
                        })
                    });
                let final_agent_message = items.iter().rev().find(|item| {
                    matches!((*item).borrow(), ThreadItemPayload::AgentMessage { .. })
                });
                match (opening, final_agent_message) {
                    (Some(prompt), Some(agent_message))
                        if prompt.borrow().id() != agent_message.borrow().id() =>
                    {
                        vec![prompt.clone(), agent_message.clone()]
                    }
                    (Some(prompt), _) => vec![prompt.clone()],
                    (None, Some(agent_message)) => vec![agent_message.clone()],
                    (None, None) => Vec::new(),
                }
            }
        }
    }

    /// A delegated or scheduled prompt can open a turn after any leading compaction.
    pub fn is_delivered_prompt(item: &ThreadItemPayload) -> bool {
        let ThreadItemPayload::FunctionCallOutput {
            is_steer: false,
            kind,
            namespace,
            name,
            output: FunctionCallOutputBody::Text(text),
            ..
        } = item
        else {
            return false;
        };
        if let Some(kind) = kind {
            return kind.is_prompt() && !text.trim().is_empty();
        }
        // Fall back to envelope detection for older senders and saved items.
        let Some(namespace) = namespace else {
            return false;
        };
        let has_field = |open: &str, close: &str| {
            text.split_once(open)
                .is_some_and(|(_, rest)| rest.contains(close))
        };
        match (namespace.as_str(), name.as_str()) {
            ("codex_app" | "codex_tui", "create_thread" | "send_message_to_thread")
            | ("codex_app", "handoff_thread")
            | ("cloud_threads", "send_message") => {
                let text = text.trim();
                text.starts_with("<codex_delegation>")
                    && has_field("<source_thread_id>", "</source_thread_id>")
                    && has_field("<input>", "</input>")
                    && text.ends_with("</codex_delegation>")
            }
            // Core records the scheduled input itself here, never a tool receipt.
            ("agent", "automation_run") => !text.trim().is_empty(),
            ("codex_app", "automation_update") => {
                let trimmed = text.trim();
                (text.starts_with("Automation: ") && text.contains("\nAutomation ID: "))
                    || (trimmed.starts_with("<heartbeat>")
                        && has_field("<current_time_iso>", "</current_time_iso>")
                        && has_field("<instructions>", "</instructions>")
                        && trimmed.ends_with("</heartbeat>"))
            }
            ("vellux", "vellux_event") => codex_protocol::vellux_card::VelluxCard::parse_output(
                *kind,
                Some(namespace.as_str()),
                name,
                &FunctionCallOutputBody::Text(text.clone()),
            )
            .is_some_and(|card| card.is_opening_prompt()),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codex_protocol::vellux_card::VELLUX_EVENT_NAME;
    use codex_protocol::vellux_card::VELLUX_EVENT_NAMESPACE;
    use codex_protocol::vellux_card::VelluxCard;
    use codex_protocol::vellux_card::VelluxCardKind;

    fn vellux_item(id: &str, card: VelluxCard, is_steer: bool) -> ThreadItemPayload {
        ThreadItemPayload::FunctionCallOutput {
            id: id.to_string(),
            namespace: Some(VELLUX_EVENT_NAMESPACE.to_string()),
            name: VELLUX_EVENT_NAME.to_string(),
            kind: None,
            is_steer,
            output: FunctionCallOutputBody::Text(card.to_json_text()),
        }
    }

    #[test]
    fn summary_view_includes_opening_vellux_cards_and_excludes_actions_or_steers() {
        let inbound = vellux_item(
            "in-1",
            VelluxCard::new(VelluxCardKind::CrossSessionReceived, "backend", "ping"),
            false,
        );
        let cron = vellux_item(
            "cron-1",
            VelluxCard::new(VelluxCardKind::CronTriggered, "cron-1", "check build"),
            false,
        );
        let monitor = vellux_item(
            "mon-1",
            VelluxCard::new(VelluxCardKind::MonitorEvent, "mon-1", "ready"),
            false,
        );
        let hook = vellux_item(
            "hook-1",
            VelluxCard::new(VelluxCardKind::HookRewake, "asyncRewake", "done"),
            false,
        );
        let notice = vellux_item(
            "n-1",
            VelluxCard::new(VelluxCardKind::CrossSessionNotice, "backend", "status=held"),
            false,
        );
        let outbound = vellux_item(
            "out-1",
            VelluxCard::new(VelluxCardKind::CrossSessionSent, "backend", "pong"),
            false,
        );
        let tool = vellux_item(
            "tool-1",
            VelluxCard::new(VelluxCardKind::ToolActivity, "Worktree · entered /tmp/wt", ""),
            false,
        );
        let steered = vellux_item(
            "in-2",
            VelluxCard::new(VelluxCardKind::CrossSessionReceived, "backend", "follow-up"),
            true,
        );
        let malformed = ThreadItemPayload::FunctionCallOutput {
            id: "bad-1".to_string(),
            namespace: Some(VELLUX_EVENT_NAMESPACE.to_string()),
            name: VELLUX_EVENT_NAME.to_string(),
            kind: None,
            is_steer: false,
            output: FunctionCallOutputBody::Text("not valid json".to_string()),
        };

        assert!(TurnItemsView::is_delivered_prompt(&inbound));
        assert!(TurnItemsView::is_delivered_prompt(&cron));
        assert!(TurnItemsView::is_delivered_prompt(&monitor));
        assert!(TurnItemsView::is_delivered_prompt(&hook));
        assert!(TurnItemsView::is_delivered_prompt(&notice));
        assert!(!TurnItemsView::is_delivered_prompt(&outbound));
        assert!(!TurnItemsView::is_delivered_prompt(&tool));
        assert!(!TurnItemsView::is_delivered_prompt(&steered));
        assert!(!TurnItemsView::is_delivered_prompt(&malformed));

        let projected = TurnItemsView::Summary.project_items(&[inbound.clone(), outbound, tool]);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].id(), inbound.id());
    }
}
