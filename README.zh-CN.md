# Vellux

[English](README.md) | [简体中文](README.zh-CN.md)

**Vellux** 是基于 [OpenAI Codex（`codex-rs`）](https://github.com/openai/codex) 构建的本地 AI 编程代理 CLI。相对上游的扩展按低耦合边界划分为**三块独立能力**，可自由组合或单独关闭：

1. **CC Harness 兼容层（对标 Claude Code `v2.1.353`）** — 项目级 `.memory/`、多源规则发现、跨轮次任务依赖图、32 个扩展工具、生命周期 Hooks、多阶段 Workflow 与 MCP 频道桥接；支持通过 `[vellux].cc_harness = false` 一键关闭，也可按子系统细粒度开关（无头 CLI 参数与 `--mcp-config` 位于 `[vellux]` 顶层）。
2. **本地跨会话通讯** — 本机多会话发现与消息收发（`ListAgents` / `SendMessage`），开箱兼容 Claude Code 与 [`agy-link`](https://github.com/SomeoneKong/agy-link)，并提供 `idle`/`busy`/`waiting` 实时状态广播。
3. **网关与网络增强** — 第三方 Provider 上行 `zstd` 压缩、`/v1/models` `ETag` / `304` 缓存与降级回退、可配置上游兼容客户端版本，以及可选 TUI 配额/消费提示屏蔽。

> **上游基线**：`vellux 1.0.1+codex.0.179.0`（基于 `openai/codex` 提交 `254fb6369c`）。
> **快捷开关**：设置 `[vellux] cc_harness = false` 即可只使用 **Codex 原生能力 + 跨会话通讯 + 网关增强**；设置 `[vellux] enabled = false` 则关闭全部 `[vellux]` 运行时扩展（Harness、跨会话通讯、无头控制与额外 MCP 覆盖；Provider 级网络增强、`VELLUX_CLIENT_VERSION`、CLI 参数预处理与自更新禁用独立生效）。

---

## 核心能力一览

### 1. CC Harness 兼容层 *（对标 Claude Code `v2.1.353`）*

可通过 `[vellux].cc_harness = false` 一键关闭整个兼容层，也可逐项细粒度控制：

| 子系统 | 配置开关（默认值） | 包含能力 / 工具 |
| --- | --- | --- |
| **工作区与上下文工具** | `workspace_tools` (`true`) | `Read`、`Edit`、`Write`、`Grep`、`Glob`、`WebFetch`（防 SSRF）、`SkillRun`、`RewindPreview`、`RewindApply`、`ContextStatus`、`ReadPersistedOutput` 及大输出自动落盘 |
| **后台自动化与 Worktree** | `automation_tools` (`true`) | `Monitor`、`TaskOutput`、`TaskStop`、`CronCreate`/`CronList`/`CronDelete`（会话级隔离 + 持久工作树任务重启自动恢复）、`EnterWorktree`、`ExitWorktree` |
| **共享任务依赖图** | `tasks_mode` (`"cc_task_graph"`) | `TaskCreate`、`TaskUpdate`、`TaskList`、`TaskGet`（切回 `"codex_plan"` 恢复上游 `update_plan`） |
| **项目级 `.memory/` 记忆** | `memory_mode` (`"cc_project"`) | 可随仓库提交的 `<project_root>/.memory/` 与 `MemoryList`/`MemoryRead`/`MemoryWrite`/`MemoryDelete`（切回 `"codex_native"` 使用上游 `~/.codex/memories/`） |
| **多源规则与指令发现** | `instruction_files` (`"claude-md-or-agents-md"`) | 统一加载 `CLAUDE.md`、`.claude/rules/`（无条件规则）与 `AGENTS.md`，支持 `@import` 展开与去重（设为 `"agents-md"` 仅走上游 `AGENTS.md`） |
| **生命周期 Hooks** | `hooks` (`true`) | 在 31 类事件 schema 矩阵中派发 18 类运行时生命周期事件（11 类通用生命周期/工具包装事件 + 7 类工具内部事件，与上游原生 Hooks 去重）；自动加载 `<codex_home>/hooks.json`、`<cwd>/.codex/hooks.json` 与 `<cwd>/.claude/settings.json` |
| **多阶段 Workflow** | `enable_code_mode` (`true`) | `Workflow` 多阶段与 `/batch` 子代理编排工具 |
| **子代理通知协议** | `agents_mode` (`"cc_protocol"`) | 父子代理 `<task-notification>` 通知协议（切回 `"codex_native"` 恢复上游行为） |
| **MCP 频道桥接** | `channels.enable_mcp_channels` (`true`) | `ChannelBridge`、`McpPrompt` 与带活跃绑定校验的 `notifications/claude/channel` 监听 |

其他兼容体验：
- **斜杠命令别名**：`/context`（映射 `/status`）、`/tasks`（映射 `/ps`）。
- **无头自动化 CLI 参数**：`-p`/`--print`、`--output-format`（`text` | `json` | `stream-json`）、`--json-schema`、`--continue`、`--no-session-persistence`、`--max-turns`、`--max-budget-usd`、`--max-tokens`、`--fallback-model`、`--allowedTools`、`--disallowedTools`、`--tools`、`--append-system-prompt`、`--system-prompt-file`、`--mcp-config`、`--strict-mcp-config`、`--name`/`-n` 与 `--messaging-socket-path`。

### 2. 本地跨会话通讯 *（独立于 CC Harness）*

- **跨平台本地传输** — Linux/macOS 使用 Unix Domain Socket、Windows 使用 Named Pipe（含 Win32 PID 存活校验），默认 `claude_compatible` 模式下共享 `~/.claude/sessions/`（支持 `CLAUDE_CONFIG_DIR` 覆盖），开箱与 Claude Code 和 [`agy-link`](https://github.com/SomeoneKong/agy-link) 互通。
- **实时状态与阻塞原因广播** — 自动维护 `idle`、`busy` 与 `waiting`（审批/提问弹窗期间附带 `waitingFor` 原因），同步 `-n`/`--name` 与 `/rename`，自动隔离临时/辅助会话，并在 TUI 中以跨会话消息卡片渲染。
- **独立开关与入站策略** — 由 `[vellux.channels].peer_inbox_scope`（`"claude_compatible"` | `"vellux_only"` | `"off"`）与 `cross_session_inbound`（`"auto"` | `"accept"` | `"hold"` | `"refuse"`）控制；设为 `peer_inbox_scope = "off"` 即可彻底关闭本地监听。

### 3. 网关与网络增强 *（独立于 CC Harness）*

- **按 Provider 开启上行 `zstd` 压缩** — 在 `[model_providers.<id>]` 中设置 `enable_request_compression = true`（默认 `false`），可对第三方/自定义 OpenAI 兼容网关的 `/v1/responses` 与独立 `/v1/search` JSON POST 请求启用 `Content-Encoding: zstd`；内置 64 MiB 未压缩上限保护，超限自动跳过压缩以避免网关解压截断。
- **高可用 `/v1/models` `ETag` / `304 Not Modified` 缓存** — 刷新模型目录时自动发送 `If-None-Match`，命中 `304` 直接复用本地缓存；切换认证后刷新超时或失败时自动回退已缓存目录。
- **双轨 SemVer 与上游兼容客户端版本** — 源码编译不再上报 `0.0.0`，按 `VELLUX_CLIENT_VERSION` 环境变量 > `[vellux].upstream_client_version` > 编译期包版本 > 内置基线 `0.179.0` 解析。
- **可选屏蔽 TUI 配额/消费提示** — 设置 `[vellux].suppress_usage_limit_warnings = true`（默认 `false`）可隐藏上游 5h/周配额、月消费及切换模型提示（适合接入第三方网关场景）。

---

## 快速开始

### 下载预编译发布包

前往 [GitHub Releases](https://github.com/SomeoneKong/vellux/releases) 下载对应平台压缩包：

- **Linux x86_64**：`vellux-v<version>-codex.<codex_version>-x86_64-unknown-linux-gnu.tar.gz`
- **macOS arm64（Apple Silicon）**：`vellux-v<version>-codex.<codex_version>-aarch64-apple-darwin.tar.gz`
- **Windows x86_64**：`vellux-v<version>-codex.<codex_version>-x86_64-pc-windows-msvc.zip`

使用 `SHA256SUMS.txt` 校验后，请解压**整个目录**（保留与 `vellux` 同目录的运行时辅助程序：全平台 `codex-code-mode-host`、Linux `codex-resources/bwrap`、Windows `codex-windows-sandbox-setup.exe` 与 `codex-command-runner.exe`），并将该目录加入 `PATH`。

> **提示**：Vellux 已刻意关闭 `vellux update` 与 TUI 自动升级，避免调用上游包管理器误覆盖 OpenAI Codex。升级请直接下载新版 GitHub Release。

### 从源码编译

需要 [`codex-rs/rust-toolchain.toml`](codex-rs/rust-toolchain.toml) 中指定的 Rust 工具链（安装 `rustup` 后会自动拉取）。

Ubuntu/Debian Linux 需先安装本机编译依赖：

```bash
sudo apt-get update
sudo apt-get install -y build-essential pkg-config libssl-dev libcap-dev libasound2-dev libdbus-1-dev
```

编译 `vellux` 与运行时辅助程序：

```bash
git clone https://github.com/SomeoneKong/vellux.git
cd vellux/codex-rs

# Linux（先编译内置 bwrap 以嵌入 CODEX_BWRAP_SHA256，或依赖系统已安装的 bubblewrap >= 0.9）
cargo build --release --locked -p codex-bwrap --bin bwrap
strip --strip-debug --strip-unneeded target/release/bwrap
export CODEX_BWRAP_SHA256="$(sha256sum target/release/bwrap | awk '{print $1}')"
cargo build --release --locked -p codex-cli --bin vellux -p codex-code-mode-host --bin codex-code-mode-host

# macOS
cargo build --release --locked -p codex-cli --bin vellux -p codex-code-mode-host --bin codex-code-mode-host

# Windows (PowerShell)
cargo build --release --locked -p codex-cli --bin vellux -p codex-code-mode-host --bin codex-code-mode-host -p codex-windows-sandbox --bin codex-windows-sandbox-setup --bin codex-command-runner
```

将 `codex-code-mode-host`（Windows 另含 `codex-windows-sandbox-setup.exe` 与 `codex-command-runner.exe`）与 `vellux` 放在同一目录，Linux 将 `bwrap` 放入同级 `codex-resources/bwrap`（或确保 `PATH` 上有受支持的系统 `bubblewrap`）。

### 验证安装

```bash
vellux --version
vellux --vellux-info
```

### 常用示例

```bash
# 启动带会话名的交互式 TUI，便于本机跨会话发现与通信
vellux --name backend

# 纯 Codex + 跨会话通讯 + 网关增强（关闭全部 CC Harness 迁移层）
vellux -c vellux.cc_harness=false

# 无头结构化 JSON 执行，并限制最大轮次与预算
vellux -p --output-format json --max-turns 8 --max-budget-usd 1.50 "总结失败的测试"

# 单次运行关闭全部 [vellux] 运行时扩展
vellux -c vellux.enabled=false
```

---

## 配置说明

Vellux 配置位于 `~/.codex/config.toml`：

```toml
# 1. Vellux 顶层与 CC Harness 开关
[vellux]
enabled = true                               # false = 关闭全部 [vellux] 运行时扩展（Harness、跨会话通讯、无头控制与额外 MCP 覆盖）
cc_harness = true                            # false = 关闭全部 CC harness，保留跨会话通讯与网关增强

# CC Harness 细粒度子系统开关（全部可选，下为默认值）
workspace_tools = true
automation_tools = true
hooks = true
memory_mode = "cc_project"                   # "cc_project" | "codex_native"
agents_mode = "cc_protocol"                  # "cc_protocol" | "codex_native"
tasks_mode = "cc_task_graph"                 # "cc_task_graph" | "codex_plan"
instruction_files = "claude-md-or-agents-md" # "claude-md-or-agents-md" | "claude-md-and-agents-md" | "claude-md" | "agents-md" | "managed-only"
enable_code_mode = true                      # 控制 Workflow 多阶段编排工具

# 可选网关 / UI 辅助选项
suppress_usage_limit_warnings = false        # true = 隐藏上游 TUI 配额/消费/切换模型提示
# upstream_client_version = "0.179.0"        # 可选进程级覆盖上报版本（亦支持 VELLUX_CLIENT_VERSION 环境变量）

# 2. 本地跨会话通讯与 MCP 频道
[vellux.channels]
peer_inbox_scope = "claude_compatible"       # "claude_compatible" | "vellux_only" | "off"
cross_session_inbound = "auto"               # "auto" | "accept" | "hold" | "refuse"
enable_mcp_channels = true                   # 属 CC harness，独立于 peer_inbox_scope
allow_unattributed_queue_wakeup = true

# 3. 可选按 Provider 开启网关上行压缩（独立于 [vellux].cc_harness）
[model_providers.my_gateway]
name = "My Gateway"
base_url = "https://gateway.example.com/v1"
wire_api = "responses"
enable_request_compression = true            # 对该网关启用上行 zstd 压缩（内置 64 MiB 安全上限）
```

完整配置项与 CLI 参数参考请参阅 [docs/vellux/CONFIGURATION.md](docs/vellux/CONFIGURATION.md)。

## 文档

- [架构与设计说明](docs/vellux/DESIGN.md)
- [配置项与 CLI 参数参考](docs/vellux/CONFIGURATION.md)
- [上游 Codex 变基维护指南](docs/vellux/REBASE.md)
- [安全策略](SECURITY.md)
- [第三方许可声明](THIRD_PARTY_NOTICES.md)

## 上游致谢与开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源，并在 [NOTICE](NOTICE) 与 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) 中完整保留上游及第三方归属与许可声明。

Vellux 是基于 [OpenAI Codex](https://github.com/openai/codex) 的独立衍生项目，与 OpenAI 或 Anthropic 无隶属或官方背书关系。
