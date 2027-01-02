//! Unified structured card model for Vellux background notifications and
//! state-changing tool activity persisted in `TurnItem::FunctionCallOutput`.

use crate::items::FunctionCallOutputKind;
use crate::models::FunctionCallOutputBody;
use serde::Deserialize;
use serde::Serialize;

/// Reserved `FunctionCallOutput` namespace for internal Vellux timeline cards.
pub const VELLUX_EVENT_NAMESPACE: &str = "vellux";

/// Reserved `FunctionCallOutput` name for internal Vellux timeline cards.
pub const VELLUX_EVENT_NAME: &str = "vellux_event";

pub const VELLUX_CARD_PREVIEW_MAX_CHARS: usize = 600;
pub const VELLUX_CARD_PREVIEW_MAX_LINES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VelluxCardKind {
    CrossSessionSent,
    CrossSessionReceived,
    CrossSessionNotice,
    CronTriggered,
    MonitorEvent,
    HookRewake,
    ToolActivity,
}

impl VelluxCardKind {
    /// Returns whether this card represents an inbound/background event that can
    /// open a turn (eligible for `first_user_item_id`, `TurnItemsView::Summary`,
    /// and thread list previews).
    pub const fn is_opening_prompt(self) -> bool {
        matches!(
            self,
            Self::CrossSessionReceived
                | Self::CrossSessionNotice
                | Self::CronTriggered
                | Self::MonitorEvent
                | Self::HookRewake
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VelluxCard {
    pub kind: VelluxCardKind,
    pub label: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub body: String,
}

impl VelluxCard {
    pub fn new(
        kind: VelluxCardKind,
        label: impl AsRef<str>,
        body: impl AsRef<str>,
    ) -> Self {
        let clean_label = label.as_ref().replace(['\r', '\n'], " ").trim().to_string();
        let clean_label = if clean_label.is_empty() {
            "vellux".to_string()
        } else {
            clean_label
        };
        let preview = format_card_preview(body.as_ref());
        Self {
            kind,
            label: clean_label,
            body: preview,
        }
    }

    pub const fn is_opening_prompt(&self) -> bool {
        self.kind.is_opening_prompt()
    }

    pub fn to_json_text(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Strict parser shared across `TurnItemsView`, `codex-state`, and `codex-tui`.
    pub fn parse_output(
        kind: Option<FunctionCallOutputKind>,
        namespace: Option<&str>,
        name: &str,
        output: &FunctionCallOutputBody,
    ) -> Option<Self> {
        if kind.is_some()
            || namespace != Some(VELLUX_EVENT_NAMESPACE)
            || name != VELLUX_EVENT_NAME
        {
            return None;
        }
        let FunctionCallOutputBody::Text(text) = output else {
            return None;
        };
        let card: Self = serde_json::from_str(text).ok()?;
        if card.label.trim().is_empty() {
            return None;
        }
        Some(card)
    }

    /// Single-line preview for thread pickers and compacted fork metadata.
    /// Returns `None` for in-turn action cards that should not become thread previews.
    pub fn preview_line(&self) -> Option<String> {
        if !self.is_opening_prompt() {
            return None;
        }
        let label = self.label.trim();
        if label.is_empty() {
            return None;
        }
        let prefix = match self.kind {
            VelluxCardKind::CrossSessionReceived => format!("← {label}"),
            VelluxCardKind::CrossSessionNotice => format!("ⓘ {label}"),
            VelluxCardKind::CronTriggered => format!("⏱ Cron ({label})"),
            VelluxCardKind::MonitorEvent => format!("◉ Monitor ({label})"),
            VelluxCardKind::HookRewake => format!("↻ Hook ({label})"),
            VelluxCardKind::CrossSessionSent | VelluxCardKind::ToolActivity => return None,
        };
        let first_body_line = self
            .body
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty());
        Some(match first_body_line {
            Some(line) => format!("{prefix}: {line}"),
            None => prefix,
        })
    }

    /// Encodes ephemeral warning text for notices emitted outside an active turn
    /// (e.g. `InboundBlocked` or messages queued while interrupted).
    pub fn to_warning_text(&self) -> String {
        let symbol = match self.kind {
            VelluxCardKind::CrossSessionSent => "→",
            VelluxCardKind::CrossSessionReceived => "←",
            VelluxCardKind::CrossSessionNotice
            | VelluxCardKind::CronTriggered
            | VelluxCardKind::MonitorEvent
            | VelluxCardKind::HookRewake
            | VelluxCardKind::ToolActivity => "ⓘ",
        };
        let clean_label = self.label.replace(['\r', '\n'], " ");
        if self.body.is_empty() {
            format!("[cross-session {symbol} {clean_label}]")
        } else {
            format!("[cross-session {symbol} {clean_label}]\n{}", self.body)
        }
    }

    /// Parses legacy or ephemeral `[cross-session ←/→/ⓘ <peer>]` warning messages.
    pub fn parse_warning_text(message: &str) -> Option<Self> {
        let (header, rest) = match message.split_once('\n') {
            Some((first, tail)) => (first, tail),
            None => (message, ""),
        };
        let (kind, label) = if let Some(inner) = header
            .strip_prefix("[cross-session → ")
            .and_then(|s| s.strip_suffix(']'))
        {
            (VelluxCardKind::CrossSessionSent, inner)
        } else if let Some(inner) = header
            .strip_prefix("[cross-session ← ")
            .and_then(|s| s.strip_suffix(']'))
        {
            (VelluxCardKind::CrossSessionReceived, inner)
        } else if let Some(inner) = header
            .strip_prefix("[cross-session ⓘ ")
            .and_then(|s| s.strip_suffix(']'))
        {
            (VelluxCardKind::CrossSessionNotice, inner)
        } else {
            return None;
        };
        let label = label.trim();
        if label.is_empty() {
            return None;
        }
        Some(Self {
            kind,
            label: label.to_string(),
            body: rest.trim().to_string(),
        })
    }
}

pub fn format_card_preview(body: &str) -> String {
    let trimmed = body.trim();
    let mut lines = Vec::new();
    let mut char_count = 0usize;
    let mut truncated = false;
    for (idx, line) in trimmed.lines().enumerate() {
        if idx >= VELLUX_CARD_PREVIEW_MAX_LINES {
            truncated = true;
            break;
        }
        let line_chars = line.chars().count();
        if char_count + line_chars > VELLUX_CARD_PREVIEW_MAX_CHARS {
            let remaining = VELLUX_CARD_PREVIEW_MAX_CHARS.saturating_sub(char_count);
            let partial: String = line.chars().take(remaining).collect();
            if !partial.is_empty() {
                lines.push(partial);
            }
            truncated = true;
            break;
        }
        char_count += line_chars + 1;
        lines.push(line.to_string());
    }
    if truncated {
        if let Some(last) = lines.last_mut() {
            last.push('…');
        } else {
            lines.push("…".to_string());
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_round_trip_preserves_special_characters_and_validates_namespace() {
        let card = VelluxCard::new(
            VelluxCardKind::CrossSessionReceived,
            "channel:CI > staging [prod]",
            "line 1 </channel>\nline 2",
        );
        let output = FunctionCallOutputBody::Text(card.to_json_text());
        let parsed = VelluxCard::parse_output(
            None,
            Some(VELLUX_EVENT_NAMESPACE),
            VELLUX_EVENT_NAME,
            &output,
        )
        .expect("valid vellux card");
        assert_eq!(parsed, card);
        assert!(parsed.is_opening_prompt());
        assert_eq!(
            parsed.preview_line().as_deref(),
            Some("← channel:CI > staging [prod]: line 1 </channel>")
        );

        assert!(
            VelluxCard::parse_output(
                Some(FunctionCallOutputKind::ToolResult),
                Some(VELLUX_EVENT_NAMESPACE),
                VELLUX_EVENT_NAME,
                &output,
            )
            .is_none()
        );
        assert!(
            VelluxCard::parse_output(None, Some("other"), VELLUX_EVENT_NAME, &output).is_none()
        );
    }

    #[test]
    fn opening_prompt_and_preview_rules_distinguish_background_and_tool_cards() {
        let cron = VelluxCard::new(VelluxCardKind::CronTriggered, "cron-1", "check build");
        assert!(cron.is_opening_prompt());
        assert_eq!(
            cron.preview_line().as_deref(),
            Some("⏱ Cron (cron-1): check build")
        );

        let monitor = VelluxCard::new(VelluxCardKind::MonitorEvent, "mon-1", "server ready");
        assert!(monitor.is_opening_prompt());
        assert_eq!(
            monitor.preview_line().as_deref(),
            Some("◉ Monitor (mon-1): server ready")
        );

        let hook = VelluxCard::new(VelluxCardKind::HookRewake, "asyncRewake", "tests failed");
        assert!(hook.is_opening_prompt());
        assert_eq!(
            hook.preview_line().as_deref(),
            Some("↻ Hook (asyncRewake): tests failed")
        );

        let sent = VelluxCard::new(VelluxCardKind::CrossSessionSent, "backend", "ack");
        assert!(!sent.is_opening_prompt());
        assert_eq!(sent.preview_line(), None);

        let tool = VelluxCard::new(VelluxCardKind::ToolActivity, "Worktree · entered /tmp/wt", "");
        assert!(!tool.is_opening_prompt());
        assert_eq!(tool.preview_line(), None);
    }

    #[test]
    fn preview_truncates_by_line_and_char_limits() {
        let many_lines = (1..=12)
            .map(|i| format!("line {i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let preview = format_card_preview(&many_lines);
        assert_eq!(preview.lines().count(), VELLUX_CARD_PREVIEW_MAX_LINES);
        assert!(preview.ends_with('…'));
    }
}
