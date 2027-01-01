# Vellux Configuration & CLI Reference

Vellux settings live in `~/.codex/config.toml` (or `$CODEX_HOME/config.toml`) under `[vellux]` (plus optional provider-level network options under `[model_providers.<id>]`). Every field has a default value and may also be overridden per invocation with `-c <key>=<value>`.

## `[vellux]` Top-Level Options

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `enabled` | bool | `true` | Global switch for all `[vellux]` runtime extensions (disables CC harness, local peer messaging, headless controls, extra MCP overrides, and config-level `upstream_client_version`). Provider-level network options (`enable_request_compression`, ETag caching), `VELLUX_CLIENT_VERSION`, CLI arg preprocessing, and disabled self-update remain independent. |
| `cc_harness` | bool | `true` | Master switch for the Claude Code-compatible harness (aligned with Claude Code `v2.1.353`). Setting `false` disables all CC harness subsystems while keeping local peer messaging (`peer_inbox_scope`) and gateway enhancements active. |
| `workspace_tools` | bool | `true` | Enables `Read`, `Edit`, `Write`, `Grep`, `Glob`, `WebFetch`, `SkillRun`, `RewindPreview`, `RewindApply`, `ContextStatus`, `ReadPersistedOutput`, and large tool-output disk spilling. |
| `automation_tools` | bool | `true` | Enables `Monitor`, `TaskOutput`, `TaskStop`, `CronCreate`, `CronList`, `CronDelete`, `EnterWorktree`, and `ExitWorktree` (plus durable cron auto-resume on startup). |
| `hooks` | bool | `true` | Enables Vellux lifecycle hook dispatch (`<codex_home>/hooks.json`, `<cwd>/.codex/hooks.json`, `<cwd>/.claude/settings.json`). |
| `memory_mode` | enum | `"cc_project"` | `"cc_project"` uses git-committable `<project_root>/.memory/` (resolved to the Git worktree root); `"codex_native"` uses upstream `~/.codex/memories/`. |
| `agents_mode` | enum | `"cc_protocol"` | `"cc_protocol"` enables CC-style parent/subagent `<task-notification>` protocol; `"codex_native"` uses upstream behavior. |
| `tasks_mode` | enum | `"cc_task_graph"` | `"cc_task_graph"` enables shared dependency tasks (`TaskCreate`/`TaskUpdate`/`TaskList`/`TaskGet`); `"codex_plan"` restores upstream `update_plan`. |
| `instruction_files` | enum | `"claude-md-or-agents-md"` | Unconditional instruction discovery precedence: `"claude-md-or-agents-md"`, `"claude-md-and-agents-md"`, `"claude-md"`, `"agents-md"` (upstream `AGENTS.md` only), or `"managed-only"`. |
| `enable_code_mode` | bool | `true` | Enables the Vellux multi-stage `Workflow` orchestration tool (upstream V8 Code Mode runtime is controlled by model capability and upstream features). |
| `enable_local_models` | bool | `true` | *Reserved in v1.0.0* (not yet wired; upstream local OSS providers remain controlled by native Codex configuration). |
| `upstream_client_version` | string? | `null` | Process-wide override for the Codex-compatible client version reported to upstream APIs (CLI single-session safe; not isolated per thread in multi-thread `app-server`). Precedence: `VELLUX_CLIENT_VERSION` env var > `upstream_client_version` > compile-time package version > built-in `0.179.0`. |
| `suppress_usage_limit_warnings` | bool | `false` | Independent of `cc_harness`. When `true` (and `enabled = true`), suppresses upstream TUI rate-limit warnings, monthly spend notices, footer usage notices, and rate-limit model-switch nudges. |

## `[vellux.channels]`

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `peer_inbox_scope` | enum | `"claude_compatible"` | Independent of `cc_harness`. `"claude_compatible"` shares `~/.claude/sessions/` (overridable via `CLAUDE_CONFIG_DIR`); `"vellux_only"` isolates under `<codex_home>/vellux-sessions/`; `"off"` disables local peer inbox & `ListAgents`/`SendMessage`. In v1.0.0, a process-singleton inbox uses the first active session's scope and socket directory. |
| `cross_session_inbound` | enum | `"auto"` | Inbound local peer policy: `"auto"` (auto-accepts when sender/receiver permission modes match; refuses mismatched/unknown mode with a `refused` receipt and local TUI notice), `"accept"` (accepts all verified same-user peers), `"hold"` (declines automatic delivery, notifies local TUI, and returns a `refused` receipt with `reason = "policy_hold"`), or `"refuse"`. |
| `enable_mcp_channels` | bool | `true` | Part of CC harness. Enables `ChannelBridge`, `McpPrompt`, and the live `notifications/claude/channel` listener (v1.0.0 supports `StreamableHttp` MCP servers in single-session CLI mode). |
| `allow_unattributed_queue_wakeup` | bool | `true` | Allows unattributed upstream queue items to auto-wake an idle session (still tagged `NonUserAutomated`, never user authorization). |
| `allow_permission_requests` | bool | `false` | *Reserved in v1.0.0* (full interactive remote permission request forwarding over MCP channels is not enabled in v1.0.0). |
| `allowed_permission_servers` | string[] | `[]` | Explicit allowlist of MCP server names for permission relay validation. |
| `messaging_socket_path` | string? | `null` | Explicit local Unix socket / Windows named pipe path override (also `--messaging-socket-path` or `VELLUX_MESSAGING_SOCKET_PATH`). Refuses overwriting non-socket files or active listeners and does not `chmod` existing user-supplied parent directories. |
| `session_name` | string? | `null` | Initial display name for cross-session discovery (also `--name` / `-n` or `VELLUX_SESSION_NAME`). |

## `[vellux.memory]`

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `max_index_lines` | usize | `200` | Maximum lines loaded from `<project_root>/.memory/MEMORY.md`. |
| `max_index_bytes` | usize | `25600` | Maximum bytes loaded from `<project_root>/.memory/MEMORY.md`. |
| `prefetch_timeout_ms` | u64 | `3000` | *Reserved in v1.0.0* (not yet wired). |
| `max_prefetch_topics` | usize | `5` | *Reserved in v1.0.0* (not yet wired). |
| `max_prefetch_topic_bytes` | usize | `4096` | *Reserved in v1.0.0* (not yet wired). |
| `max_session_memory_bytes` | usize | `61440` | *Reserved in v1.0.0* (not yet wired). |
| `consolidation_min_hours` | u64 | `24` | *Reserved in v1.0.0* (not yet wired). |
| `consolidation_min_sessions` | usize | `5` | *Reserved in v1.0.0* (not yet wired). |

## `[vellux.headless]` & `[vellux.mcp]`

- `[vellux.headless]` (applied only in headless `exec` sessions when `vellux.enabled = true`):
  - `max_turns` (`u32?`, must be `>= 1`) — Counts all turns including goal continuation and fallback turns.
  - `max_budget_usd` (`string?`, e.g. `"2.50"`) — Validated strictly before dispatching the first turn (invalid, zero, negative, or non-finite values fail fast). Enforces best-effort interruption based on incremental invocation token deltas and conservative OpenAI model-family prefix estimates (`gpt-5*`, `gpt-4.1*`, `gpt-4o*`, `o3*`, `o4-mini*`, `codex-*`); unrecognized model names fail fast (custom aliases sharing those prefixes use the matching family estimate).
  - `max_tokens` (`u64?`, must be `>= 1`) — Enforces incremental invocation token cap (best-effort delta accounting on resumed/forked threads).
  - `fallback_models` (`string[]`) — Ordered fallback model list (pricing is re-resolved on switch; preserves `output_schema`).
  - `allowed_tools` / `disallowed_tools` / `tools` (`string[]`) — Tool filters applied in headless `exec` sessions. `allowed_tools` and `tools` filter callable business tools (matching `name`, `functions:name`, `ns:name`, `ns.name`, or `ns__name`) and hosted model tools (e.g. `web_search`) while preserving required Code Mode / tool-search wrappers when active; `disallowed_tools` also explicitly blocks `tool_search`, `exec`, or `wait` (disabling `exec` or `wait` falls back to `Direct` mode in mixed Code Mode, or returns an invalid-request error when `CodeModeOnly` is active).
  - `append_system_prompt` (`string?`) — Appended to existing `developer_instructions` across `exec` start, resume, and fork threads.
- `[vellux.mcp]` (applied when `vellux.enabled = true`):
  - `strict_config` (`bool`, default `false`) — Filters user/project entries from `mcp_servers` down to organization-managed servers plus `extra_config` (platform/plugin extensions remain governed by their own enable switches).
  - `extra_config` (`string?`) — JSON file path or inline JSON object (`{"mcpServers": {...}}` or direct map); parsed and cached during config load so invalid files, JSON, or server entries fail fast with an error.

## Provider Network Enhancements (`[model_providers.<id>]`)

These optional settings live on the network/provider layer and operate independently of `[vellux].cc_harness`:

| Key | Type | Default | Description |
| --- | --- | --- | --- |
| `enable_request_compression` | bool | `false` | Compresses eligible JSON POST bodies (`/v1/responses` and standalone `/v1/search`) with `Content-Encoding: zstd` for this provider. Payloads larger than 64 MiB (`MAX_ZSTD_REQUEST_BODY_BYTES`) are sent uncompressed automatically. |

`/v1/models` `ETag` / `304 Not Modified` caching and auth-refresh fallback are enabled automatically for all providers.

## CLI Flag Translation (`vellux-cli`)

`vellux` supports upstream Codex subcommands and flags (native subcommands like `mcp`, `login`, `sandbox`, `doctor`, `app-server`, etc., and anything after `--`, are passed through untouched). Note that top-level `-p` is reserved for headless `--print` mode — use `--profile <name>` for Codex profiles (or `vellux exec -p <profile>` after explicit `exec`).

| Flag | Behavior |
| --- | --- |
| `--version`, `-V` | Fast-path (does not load `config.toml`): prints `vellux <VELLUX_VERSION>+codex.<CODEX_COMPAT_VERSION>` (with `(upstream-override ...)` if `VELLUX_CLIENT_VERSION` is set) and exits. |
| `--vellux-info` | Fast-path (does not load `config.toml`): prints compiled defaults and any `VELLUX_CLIENT_VERSION` environment override. |
| `-p`, `--print` | Translates into headless `exec` mode. |
| `--output-format <text\|json\|stream-json>` | Configures headless output format (requires `-p`/`--print` or `exec`). |
| `--json-schema <path\|inline-json>` | Passes an output JSON schema file or temporary file created from inline JSON object (requires `-p`/`--print` or `exec`). |
| `--continue` | Resumes the latest session (`resume --last`, or `exec resume --last` with `-p`/`exec`). Cannot be combined with `--no-session-persistence`. |
| `--no-session-persistence` | Runs headless session ephemerally (`--ephemeral`; requires `-p`/`--print` or `exec`). |
| `--max-turns <N>` | Sets `vellux.headless.max_turns`. |
| `--max-budget-usd <amount>` | Sets `vellux.headless.max_budget_usd`. |
| `--max-tokens <N>` | Sets `vellux.headless.max_tokens`. |
| `--fallback-model <csv>` | Sets `vellux.headless.fallback_models`. |
| `--allowedTools <csv>` / `--disallowedTools <csv>` / `--tools <csv>` | Sets corresponding `vellux.headless.*` tool filters (applied to headless `exec` sessions). |
| `--append-system-prompt <text>` | Appends `<text>` to `developer_instructions` via `vellux.headless.append_system_prompt`. |
| `--system-prompt-file <path>` | Replaces base model instructions via `model_instructions_file`. |
| `--mcp-config <path\|json>` / `--strict-mcp-config` | Configures extra MCP servers and strict mode (always preserving organization-managed policy servers). |
| `--name <name>`, `-n <name>` | Sets the session display name for both Codex and local peer discovery (omits local `vellux.channels.session_name` injection when `--remote` or `--cloud` is set). |
| `--messaging-socket-path <path>` | Overrides the local peer inbox socket / named pipe path. |
