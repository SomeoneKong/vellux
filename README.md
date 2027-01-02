<!-- Modified by Vellux (https://github.com/SomeoneKong/vellux) -->
# Vellux

[English](README.md) | [简体中文](README.zh-CN.md)

**Vellux** is a local AI coding agent CLI built on top of [OpenAI Codex (`codex-rs`)](https://github.com/openai/codex). Its extensions are organized into **three independent, modular pillars** that can be enabled or disabled separately:

1. **Claude Code-Compatible Harness (aligned with Claude Code `v2.1.353`)** — Project-local `.memory/`, multi-source rule discovery, shared dependency task graph, 32 modular tools, lifecycle hooks, workflows, and MCP channel bridge — all toggleable in one line via `[vellux].cc_harness = false` or per subsystem (headless CLI flags and `--mcp-config` live at the `[vellux]` top level).
2. **Local Cross-Session Peer Messaging** — Local cross-session discovery and messaging (`ListAgents` / `SendMessage`) interoperable with Claude Code and [`agy-link`](https://github.com/SomeoneKong/agy-link), plus real-time `idle`/`busy`/`waiting` status broadcasting.
3. **Gateway & Network Enhancements** — Per-provider uplink `zstd` request compression, resilient `/v1/models` `ETag` / `304` caching, configurable upstream-compatible client version reporting, and optional TUI usage-limit warning suppression.

> **Upstream baseline**: `vellux 1.0.1+codex.0.179.0` (derived from `openai/codex` commit `254fb6369c`).
> **Master switches**: Set `[vellux] cc_harness = false` to run **Codex + peer messaging + gateway enhancements**, or `[vellux] enabled = false` to disable all `[vellux]` runtime extensions (harness, peer inbox, headless controls, and extra MCP overrides; provider-level network options, `VELLUX_CLIENT_VERSION`, CLI arg preprocessing, and disabled self-update operate independently).

---

## Feature Overview

### 1. Claude Code-Compatible Harness *(aligned with Claude Code `v2.1.353`)*

Disable the entire CC harness layer with `[vellux].cc_harness = false`, or toggle subsystems individually:

| Subsystem | Config Switch | Capabilities / Tools |
| --- | --- | --- |
| **Workspace & Context Tools** | `workspace_tools` (`true`) | `Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch` (SSRF-hardened), `SkillRun`, `RewindPreview`, `RewindApply`, `ContextStatus`, `ReadPersistedOutput`, and automatic large tool-output disk spilling |
| **Background Automation & Worktrees** | `automation_tools` (`true`) | `Monitor`, `TaskOutput`, `TaskStop`, `CronCreate` / `CronList` / `CronDelete` (session-scoped + durable worktree jobs with auto-resume), `EnterWorktree`, `ExitWorktree` |
| **Shared Task Dependency Graph** | `tasks_mode` (`"cc_task_graph"`) | `TaskCreate`, `TaskUpdate`, `TaskList`, `TaskGet` (switch to `"codex_plan"` to restore upstream `update_plan`) |
| **Project-Local `.memory/`** | `memory_mode` (`"cc_project"`) | Git-committable `<project_root>/.memory/` store with `MemoryList`, `MemoryRead`, `MemoryWrite`, `MemoryDelete` (switch to `"codex_native"` for upstream `~/.codex/memories/`) |
| **Multi-Source Rules & Instructions** | `instruction_files` (`"claude-md-or-agents-md"`) | Unconditional discovery across `CLAUDE.md`, `.claude/rules/`, and `AGENTS.md` with `@import` expansion and deduplication (switch to `"agents-md"` for upstream `AGENTS.md` only) |
| **Lifecycle Hooks** | `hooks` (`true`) | Dispatches 18 runtime lifecycle events (11 session/tool-wrapper events + 7 tool-internal events, within a 31-event schema matrix) alongside native Codex hooks; loads `<codex_home>/hooks.json`, `<cwd>/.codex/hooks.json`, and `<cwd>/.claude/settings.json` |
| **Multi-Stage Workflows** | `enable_code_mode` (`true`) | `Workflow` tool for multi-stage and `/batch` subagent pipelines |
| **Subagent Protocol** | `agents_mode` (`"cc_protocol"`) | Parent/subagent `<task-notification>` completion protocol (switch to `"codex_native"` for upstream behavior) |
| **MCP Channel Bridge** | `channels.enable_mcp_channels` (`true`) | `ChannelBridge`, `McpPrompt`, and MCP `notifications/claude/channel` listener with active-binding validation |

Additional compatibility conveniences:
- **Slash command aliases**: `/context` (alias for `/status`) and `/tasks` (alias for `/ps`).
- **Headless CLI flags**: `-p`/`--print`, `--output-format` (`text` | `json` | `stream-json`), `--json-schema`, `--continue`, `--no-session-persistence`, `--max-turns`, `--max-budget-usd`, `--max-tokens`, `--fallback-model`, `--allowedTools`, `--disallowedTools`, `--tools`, `--append-system-prompt`, `--system-prompt-file`, `--mcp-config`, `--strict-mcp-config`, `--name`/`-n`, and `--messaging-socket-path`.

### 2. Local Cross-Session Peer Messaging *(independent of CC harness)*

- **Cross-platform local transport** — Unix domain sockets on Linux/macOS and Windows Named Pipes (with Win32 PID liveness verification), sharing `~/.claude/sessions/` (overridable via `CLAUDE_CONFIG_DIR`) in `claude_compatible` mode for out-of-the-box interoperability with Claude Code and [`agy-link`](https://github.com/SomeoneKong/agy-link).
- **Live session & blocking-state broadcast** — Publishes `idle`, `busy`, and `waiting` (with `waitingFor` reason during blocking approval/input prompts), syncs `-n`/`--name` and `/rename`, isolates ephemeral/helper sessions, and renders cross-session messages as dedicated cards in the TUI.
- **Configurable scope & inbound policy** — Independently controlled via `[vellux.channels].peer_inbox_scope` (`"claude_compatible"` | `"vellux_only"` | `"off"`) and `cross_session_inbound` (`"auto"` | `"accept"` | `"hold"` | `"refuse"`). Set `peer_inbox_scope = "off"` to disable all local socket/pipe listeners.

### 3. Gateway & Network Enhancements *(independent of CC harness)*

- **Per-provider uplink `zstd` compression** — Set `[model_providers.<id>].enable_request_compression = true` (default `false`) to compress JSON POST bodies on `/v1/responses` and standalone `/v1/search` with `Content-Encoding: zstd` for third-party / OpenAI-compatible gateways. Built-in 64 MiB uncompressed cap skips compression on oversized payloads so gateways never truncate requests.
- **Resilient `/v1/models` `ETag` / `304 Not Modified` cache** — Sends `If-None-Match` on catalog refresh, reuses cached models on `304`, and falls back to the cached catalog if an auth-change refresh fails or times out.
- **Dual SemVer & upstream client version** — Source builds report `0.179.0` instead of `0.0.0`, with strict precedence: `VELLUX_CLIENT_VERSION` env var > `[vellux].upstream_client_version` > package version > built-in `0.179.0`.
- **Optional usage-limit warning suppression** — Set `[vellux].suppress_usage_limit_warnings = true` (default `false`) to hide upstream 5h/weekly rate-limit, monthly spend, and model-switch notices in the TUI.

---

## Quickstart

### Download Prebuilt Release Archives

Download the archive for your platform from [GitHub Releases](https://github.com/SomeoneKong/vellux/releases):

- **Linux x86_64**: `vellux-v<version>-codex.<codex_version>-x86_64-unknown-linux-gnu.tar.gz`
- **macOS arm64 (Apple Silicon)**: `vellux-v<version>-codex.<codex_version>-aarch64-apple-darwin.tar.gz`
- **Windows x86_64**: `vellux-v<version>-codex.<codex_version>-x86_64-pc-windows-msvc.zip`

Verify checksums against `SHA256SUMS.txt` and extract the **entire archive directory** (keeping helper binaries alongside `vellux`, such as `codex-code-mode-host`, `codex-resources/bwrap` on Linux, and `codex-windows-sandbox-setup.exe` / `codex-command-runner.exe` on Windows), then add that directory to your `PATH`.

> **Note**: `vellux update` is intentionally disabled so Vellux never triggers upstream package-manager updates against OpenAI Codex. Upgrade by downloading a newer GitHub Release.

### Build from Source

Requires the Rust toolchain pinned in [`codex-rs/rust-toolchain.toml`](codex-rs/rust-toolchain.toml) (`rustup` installs it automatically).

On Ubuntu/Debian Linux, install native build dependencies first:

```bash
sudo apt-get update
sudo apt-get install -y build-essential pkg-config libssl-dev libcap-dev libasound2-dev libdbus-1-dev
```

Build `vellux` and its runtime helper binaries:

```bash
git clone https://github.com/SomeoneKong/vellux.git
cd vellux/codex-rs

# Linux (build bundled bwrap first so CODEX_BWRAP_SHA256 is embedded, or rely on system bubblewrap >= 0.9)
cargo build --release --locked -p codex-bwrap --bin bwrap
strip --strip-debug --strip-unneeded target/release/bwrap
export CODEX_BWRAP_SHA256="$(sha256sum target/release/bwrap | awk '{print $1}')"
cargo build --release --locked -p codex-cli --bin vellux -p codex-code-mode-host --bin codex-code-mode-host

# macOS
cargo build --release --locked -p codex-cli --bin vellux -p codex-code-mode-host --bin codex-code-mode-host

# Windows (PowerShell)
cargo build --release --locked -p codex-cli --bin vellux -p codex-code-mode-host --bin codex-code-mode-host -p codex-windows-sandbox --bin codex-windows-sandbox-setup --bin codex-command-runner
```

Place `codex-code-mode-host` (and on Windows, `codex-windows-sandbox-setup.exe` and `codex-command-runner.exe`) next to `vellux`, and on Linux place `bwrap` in `codex-resources/bwrap` beside `vellux` (or ensure a supported system `bubblewrap` is installed on `PATH`).

### Verify Installation

```bash
vellux --version
vellux --vellux-info
```

### Usage Examples

```bash
# Interactive TUI session with a friendly name for local peer discovery
vellux --name backend

# Pure Codex + cross-session messaging + gateway enhancements (CC harness disabled)
vellux -c vellux.cc_harness=false

# Headless structured JSON run with turn and budget caps
vellux -p --output-format json --max-turns 8 --max-budget-usd 1.50 "Summarize failing tests"

# Disable all [vellux] runtime extensions for one invocation
vellux -c vellux.enabled=false
```

---

## Configuration

Vellux configuration lives in `~/.codex/config.toml`:

```toml
# 1. Top-level Vellux & CC harness switches
[vellux]
enabled = true                               # false = disable all [vellux] runtime extensions (harness + peer inbox + headless/MCP overrides)
cc_harness = true                            # false = disable all CC harness features, keep peer messaging + gateway enhancements

# Fine-grained CC harness toggles (all optional, default shown)
workspace_tools = true
automation_tools = true
hooks = true
memory_mode = "cc_project"                   # "cc_project" | "codex_native"
agents_mode = "cc_protocol"                  # "cc_protocol" | "codex_native"
tasks_mode = "cc_task_graph"                 # "cc_task_graph" | "codex_plan"
instruction_files = "claude-md-or-agents-md" # "claude-md-or-agents-md" | "claude-md-and-agents-md" | "claude-md" | "agents-md" | "managed-only"
enable_code_mode = true                      # Enables Workflow orchestration tool

# Optional gateway / UI utilities
suppress_usage_limit_warnings = false        # true = hide upstream TUI rate/spend/switch notices
# upstream_client_version = "0.179.0"        # Optional process-wide override (or VELLUX_CLIENT_VERSION env var)

# 2. Local cross-session peer messaging & MCP channels
[vellux.channels]
peer_inbox_scope = "claude_compatible"       # "claude_compatible" | "vellux_only" | "off"
cross_session_inbound = "auto"               # "auto" | "accept" | "hold" | "refuse"
enable_mcp_channels = true                   # Part of CC harness; independent of peer_inbox_scope
allow_unattributed_queue_wakeup = true

# 3. Optional per-provider gateway compression (independent of [vellux].cc_harness)
[model_providers.my_gateway]
name = "My Gateway"
base_url = "https://gateway.example.com/v1"
wire_api = "responses"
enable_request_compression = true            # Enable uplink zstd compression (64 MiB safety cap)
```

See [docs/vellux/CONFIGURATION.md](docs/vellux/CONFIGURATION.md) for the complete configuration and CLI flag reference.

## Documentation

- [Architecture & Design](docs/vellux/DESIGN.md)
- [Configuration & CLI Reference](docs/vellux/CONFIGURATION.md)
- [Upstream Rebase Guide](docs/vellux/REBASE.md)
- [Security Policy](SECURITY.md)
- [Third-Party Notices](THIRD_PARTY_NOTICES.md)

## Upstream Attribution & License

Vellux is licensed under the [Apache License 2.0](LICENSE) and preserves upstream and third-party attributions in [NOTICE](NOTICE) and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

Vellux is an independent derivative project built on [OpenAI Codex](https://github.com/openai/codex) and is not affiliated with or endorsed by OpenAI or Anthropic.
