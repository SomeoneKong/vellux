# Vellux Architecture & Design

Vellux extends upstream `openai/codex` (`0.179.0`, commit `254fb6369c`) through seven dedicated crates under `codex-rs/vellux/` plus targeted integration points in `codex-core`, `codex-exec`, `codex-tui`, `codex-cli`, `codex-http-client`, `codex-models-manager`, and `codex-model-provider-info`.

## Three Independent Extension Pillars

1. **Claude Code-Compatible Harness (aligned with Claude Code `v2.1.353`)**:
   - Controlled as a group via `[vellux].cc_harness` and individually via orthogonal switches (`workspace_tools`, `automation_tools`, `hooks`, `memory_mode`, `tasks_mode`, `agents_mode`, `instruction_files`, `enable_code_mode`, `channels.enable_mcp_channels`).
   - Developer prompt instructions in `vellux_instructions.rs` are dynamically pruned to emit only sections for currently active subsystems.
2. **Local Cross-Session Peer Messaging** (independent of the CC harness):
   - Local peer discovery and message passing (`ListAgents` / `SendMessage`) over Unix Domain Sockets (Linux/macOS) or Named Pipes with Win32 PID verification (Windows), interoperable with Claude Code and [`agy-link`](https://github.com/SomeoneKong/agy-link).
   - Real-time `idle` / `busy` / `waiting` (+ `waitingFor`) status broadcasting and dedicated TUI message cards.
3. **Gateway & Network Enhancements** (independent of the CC harness):
   - Per-provider uplink `zstd` request compression (`[model_providers.<id>].enable_request_compression`, with a 64 MiB uncompressed payload safety threshold `MAX_ZSTD_REQUEST_BODY_BYTES`).
   - Conditional `/v1/models` `ETag` / `If-None-Match` (`304 Not Modified`) caching and fallback on auth-change refresh timeout/failure.
   - Dual SemVer (`1.0.0+codex.0.179.0`) and configurable upstream-compatible client version reporting.
   - Opt-in TUI usage-limit warning suppression (`[vellux].suppress_usage_limit_warnings`).

## Crate Layout

| Crate | Responsibility |
| --- | --- |
| `vellux-core` | `[vellux]` configuration schema & orthogonal capability gates, dual SemVer & upstream client-version resolution, `InputProvenance`, `RootTurnAdmissionController` policy primitive, 31-event hooks schema matrix, headless budget ledger, and recovery store. |
| `vellux-channels` | MCP channel notifications (`notifications/claude/channel`), dual-epoch server binding validation (`ChannelBindingTable`), delivery lifecycle tracking, permission relay scaffolding, MCP prompt registry & `--strict-mcp-config` resolution, and local cross-session peer inbox. |
| `vellux-rules` | Unified instruction discovery across `CLAUDE.md`, `.claude/rules/` (unconditional rules in runtime; conditional `paths:` matching primitive retained in library), and `AGENTS.md`, `@import` cycle-safe expansion, skill resolution, and context window budgeting. |
| `vellux-memory` | Project-local git-committable `<project_root>/.memory/` Markdown store, Git worktree root resolution (`resolve_project_memory_root`), lock management, atomic commit protocol, save-hold semantics, and content safety guards. |
| `vellux-agents` | Parent/subagent interaction & `<task-notification>` bus, dynamic permission propagation gates, single-level worktree scoping & cleanup guards, session-isolated & durable exclusive-claim cron scheduling, and deterministic workflow aggregation. |
| `vellux-tools` | Shared cross-turn task dependency graph (`TaskCreate`/`TaskUpdate`/`TaskList`/`TaskGet`), file-state staleness tracking, paginated read/edit/grep/glob helpers, SSRF-hardened `WebFetch`, symlink cascade checks, and batch context governance. |
| `vellux-cli` | Fast-path `--version` / `--vellux-info` handlers and subcommand/boundary-aware Claude Code-compatible CLI argument translation. |

## Core Runtime Invariants (v1.0.0)

1. **Two-Level Kill Switches**:
   - `[vellux].enabled = false` disables all `[vellux]` runtime extensions (CC harness, peer messaging, headless budget/filters/append prompt, extra MCP overrides, and config-level `upstream_client_version` override). Provider-level network features (`enable_request_compression`, `/v1/models` `ETag` caching), `VELLUX_CLIENT_VERSION`, CLI arg preprocessing, and disabled self-update operate independently.
   - `[vellux].cc_harness = false` disables all CC harness subsystems while keeping local cross-session peer messaging and gateway/network enhancements active.
2. **Non-User Provenance Isolation**: Queue wakeups are tagged with the `NonUserAutomated` history origin, while Vellux peer/channel/cron/monitor notifications enter via the inter-agent mailbox as `ResponseItem::AgentMessage` (excluded from `TurnItem::UserMessage` user-authorization candidates). Runtime scheduling flows through the upstream session mailbox; `RootTurnAdmissionController` is maintained in `vellux-core` as a reusable policy primitive.
3. **Active Channel Binding Validation**: Both `ChannelBridge` (`ingest_notice`) and the live MCP `notifications/claude/channel` listener validate an active `ChannelBinding` epoch for the originating server (supporting explicit `server_name`/`server`/`source` or falling back to a uniquely active binding on the session for minimal `{ "content": "..." }` notices) and re-validate the captured epoch before delivery. In v1.0.0, the live listener supports `StreamableHttp` MCP servers in single-session CLI mode.
4. **Project-Root `.memory/` Consistency**: All memory consumers (`ext/memories`, `MemoryList`/`MemoryRead`/`MemoryWrite`/`MemoryDelete`, and `app-server` thread memory reads) resolve `<project_root>/.memory/` via `vellux_memory::resolve_project_memory_root`, ensuring subdirectories of the same Git worktree share one memory store.
5. **Cron Isolation & Auto-Resume**: Non-durable cron jobs (`durable = false`) record `owner_session_id`, cannot be listed, deleted, or claimed by other sessions, and are pruned on session shutdown; active durable jobs (`durable = true`) automatically resume polling on trusted, non-ephemeral primary sessions and track worktree switches dynamically.
6. **Hooks Matrix vs. Runtime Dispatch**: `vellux-core` defines a 31-event hook schema matrix; v1.0.0 wires runtime dispatch for **18 Vellux lifecycle events** (11 session/tool-wrapper events: `SessionStart`, `SessionEnd`, `PreToolUse`, `PostToolUse`, `PostToolUseFailure`, `Stop`, `StopFailure`, `Interrupt`, `PermissionRequest`, `Elicitation`, `Notification`; plus 7 tool-internal events: `TaskCreated`, `TaskCompleted`, `FileChanged`, `WorktreeCreate`, `WorktreeRemove`, `CwdChanged`, `PreSkillShellCommand`) alongside upstream native Codex hooks, loaded from `<codex_home>/hooks.json`, `<cwd>/.codex/hooks.json`, and `<cwd>/.claude/settings.json`. Setting `[vellux].hooks = false` suppresses all Vellux hook dispatch at the shared entry point.
7. **Dual Versioning & Single-Scope Process Boundaries**: Vellux tracks `VELLUX_VERSION` (`1.0.0`) independently from `CODEX_COMPAT_VERSION` (`0.179.0`). `upstream_client_version` and the local peer inbox socket directory apply process-wide (CLI single-session safe; multi-thread `app-server` processes share the first active session's inbox scope). In v1.0.0, `Read` supports text files and `.ipynb` notebooks (not PDFs), `RewindPreview`/`RewindApply` cover per-turn `Edit`/`Write` checkpoints, and `Workflow` does not support per-item `isolated_worktree` (use `EnterWorktree` for single-level git worktree isolation).
