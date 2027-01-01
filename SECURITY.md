<!-- Modified by Vellux (https://github.com/SomeoneKong/vellux) -->
# Security Policy

Thank you for helping keep Vellux secure.

## Reporting a Vulnerability

Please distinguish between vulnerabilities introduced by **Vellux** and vulnerabilities in upstream **OpenAI Codex**:

- **Vellux-specific issues** (anything under `codex-rs/vellux/` or Vellux runtime integrations such as local peer inbox, MCP channel handling, rules/memory, headless controls, or provider compression):
  - Please report privately via [GitHub Security Advisories](https://github.com/SomeoneKong/vellux/security/advisories/new).
  - Do not open public issues for unpatched security vulnerabilities.
- **Upstream OpenAI Codex issues** (core Codex runtime, OS sandboxes, or OpenAI backend endpoints):
  - Please report through OpenAI's [Bugcrowd program](https://bugcrowd.com/engagements/openai).

## Security Boundaries in Vellux

- **Provenance separation**: Upstream queue wakeups carry the `NonUserAutomated` history origin, while Vellux background/peer/channel/cron/monitor notifications are delivered through the inter-agent mailbox as `ResponseItem::AgentMessage` rather than `TurnItem::UserMessage`. Neither path can act as user authorization evidence.
- **Local peer inbox**: Restricted to same-user local Unix domain sockets (Linux/macOS) or named pipes with Win32 PID verification (Windows), per-session auth tokens, hop-loop limits, safe socket-path validation (refuses overwriting non-socket files or active listeners, and never `chmod`s existing user-supplied parent directories), and configurable inbound policies (`[vellux.channels].cross_session_inbound`).
- **Remote permission relay**: Disabled by default (`allow_permission_requests = false`). Full interactive remote permission request forwarding is not enabled in v1.0.0; only library scaffolding and an explicit allowlist check exist.
- **WebFetch**: Blocks non-HTTP(S) schemes, loopback, RFC 1918 private networks, link-local / cloud metadata addresses, and IPv6-mapped private targets.
- **Self-update safety**: `vellux update` and TUI auto-update actions are disabled so Vellux never invokes upstream package managers (`brew`, `npm`, etc.) against OpenAI Codex.
- **Upstream Codex security**: For sandboxing, approval policies, and network controls inherited from upstream Codex, see [Agent approvals & security](https://developers.openai.com/codex/agent-approvals-security).
