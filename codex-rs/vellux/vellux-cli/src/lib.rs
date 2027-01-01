use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::Path;

use tempfile::NamedTempFile;
use vellux_core::HeadlessBudgetConfig;
use vellux_core::HeadlessBudgetLedger;
use vellux_core::HeadlessTerminalStatus;
use vellux_core::VelluxHookEvent;

pub use vellux_core::VELLUX_SEMVER;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OutputFormat {
    Text,
    Json,
    StreamJson,
}

#[derive(Debug)]
pub struct TranslatedInvocation {
    pub argv: Vec<OsString>,
    /// Kept alive for the lifetime of the invocation when `--json-schema` is inline JSON.
    _temp_schema_file: Option<NamedTempFile>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CliError {
    pub status: HeadlessTerminalStatus,
    pub message: String,
}

impl CliError {
    fn usage(message: impl Into<String>) -> Self {
        Self {
            status: HeadlessTerminalStatus::ErrorDuringExecution,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for CliError {}

fn toml_string_array(csv: &str) -> String {
    let items: Vec<String> = csv
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| serde_json::to_string(s).unwrap_or_else(|_| format!("\"{s}\"")))
        .collect();
    format!("[{}]", items.join(", "))
}

fn next_flag_value(args: &[String], idx: &mut usize, flag: &str) -> Result<String, CliError> {
    *idx += 1;
    args.get(*idx)
        .cloned()
        .ok_or_else(|| CliError::usage(format!("flag `{flag}` requires a value")))
}

/// Fast-path handler for `--version`, `-V`, and `--vellux-info` before runtime startup.
/// Returns `true` if handled and the process should exit cleanly with code 0.
pub fn maybe_handle_info_flags<I, S>(raw_args: I) -> bool
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let args: Vec<String> = raw_args
        .into_iter()
        .skip(1)
        .map(|s| s.into().to_string_lossy().into_owned())
        .collect();

    if args.len() == 1 && matches!(args[0].as_str(), "--version" | "-V") {
        println!("{}", vellux_core::format_vellux_version_banner());
        return true;
    }
    if args.len() == 1 && args[0] == "--vellux-info" {
        let cfg = vellux_core::VelluxConfig::default();
        println!(
            "{} | default_upstream_client_version={} | cc_harness={} | memory_mode={:?} | agents_mode={:?} | tasks_mode={:?} | peer_inbox_scope={:?} | hooks_schema_events={} | allow_unattributed_queue_wakeup={} (compiled defaults + VELLUX_CLIENT_VERSION env; does not load config.toml)",
            vellux_core::format_vellux_version_banner(),
            vellux_core::effective_upstream_client_version("0.0.0"),
            cfg.cc_harness,
            cfg.memory_mode,
            cfg.agents_mode,
            cfg.tasks_mode,
            cfg.channels.peer_inbox_scope,
            VelluxHookEvent::ALL_31_EVENTS.len(),
            cfg.channels.allow_unattributed_queue_wakeup
        );
        return true;
    }
    false
}

const NATIVE_PASSTHROUGH_SUBCOMMANDS: &[&str] = &[
    "agents",
    "archive",
    "delete",
    "unarchive",
    "plugin",
    "remote-control",
    "exec-server",
    "mcp",
    "mcp-server",
    "login",
    "logout",
    "completion",
    "debug",
    "sandbox",
    "features",
    "cloud",
    "cloud-tasks",
    "app-server",
    "doctor",
    "update",
    "apply",
    "resume",
    "fork",
    "responses-api-proxy",
    "stdio-to-uds",
    "app",
    "execpolicy",
    "review",
    "queue",
    "tcp-tunnel",
    "git-credential",
    "migrate-rollouts",
    "migrate-nfs-db",
];

fn takes_root_flag_value(flag: &str) -> bool {
    matches!(
        flag,
        "-c" | "--config"
            | "-m"
            | "--model"
            | "--profile"
            | "-s"
            | "--sandbox"
            | "-a"
            | "--ask-for-approval"
            | "-C"
            | "--cd"
            | "-i"
            | "--image"
            | "--add-dir"
            | "--local-provider"
            | "--remote"
            | "--remote-auth-token-env"
            | "--env"
            | "--thread-source"
            | "--output-schema"
            | "-o"
            | "--output-last-message"
            | "--color"
            | "--enable"
            | "--disable"
    )
}

fn takes_vellux_flag_value(flag: &str) -> bool {
    matches!(
        flag,
        "--output-format"
            | "--json-schema"
            | "--max-turns"
            | "--max-budget-usd"
            | "--max-tokens"
            | "--fallback-model"
            | "--allowedTools"
            | "--disallowedTools"
            | "--tools"
            | "--append-system-prompt"
            | "--system-prompt-file"
            | "--mcp-config"
            | "--name"
            | "-n"
            | "--messaging-socket-path"
    )
}

/// Translates Claude Code-style CLI flags in `raw_args` (including `argv[0]`) into unified
/// single-binary arguments ready for `codex-cli` clap parsing.
pub fn preprocess_argv<I, S>(raw_args: I) -> Result<TranslatedInvocation, CliError>
where
    I: IntoIterator<Item = S>,
    S: Into<OsString>,
{
    let mut iter = raw_args.into_iter().map(Into::into);
    let program = iter
        .next()
        .unwrap_or_else(|| OsString::from("vellux"));
    let raw_tail: Vec<OsString> = iter.collect();

    // Split at the first `--` so anything after `--` is preserved verbatim as raw OsString.
    let split_pos = raw_tail.iter().position(|a| a == "--");
    let (scan_raw, trailing_raw) = match split_pos {
        Some(pos) => (&raw_tail[..pos], &raw_tail[pos..]),
        None => (raw_tail.as_slice(), &[][..]),
    };

    // Detect the first positional subcommand (skipping flag values) so native subcommands
    // like `mcp add demo -- ...` are never scanned or rewritten by Vellux headless flags.
    // Once `-p`/`--print` is seen before any subcommand, subsequent positionals are prompt text.
    let mut first_positional: Option<(usize, &str)> = None;
    let mut idx = 0;
    while idx < scan_raw.len() {
        if let Some(arg) = scan_raw[idx].to_str() {
            if matches!(arg, "-p" | "--print") {
                break;
            }
            if arg.starts_with('-') {
                if takes_root_flag_value(arg) || takes_vellux_flag_value(arg) {
                    idx += 2;
                    continue;
                }
                idx += 1;
                continue;
            }
            first_positional = Some((idx, arg));
            break;
        }
        idx += 1;
    }

    if let Some((_, subcmd)) = first_positional
        && NATIVE_PASSTHROUGH_SUBCOMMANDS.contains(&subcmd)
    {
        let mut argv = Vec::with_capacity(1 + raw_tail.len());
        argv.push(program);
        argv.extend(raw_tail);
        return Ok(TranslatedInvocation {
            argv,
            _temp_schema_file: None,
        });
    }

    let args: Vec<String> = scan_raw
        .iter()
        .map(|s| s.to_string_lossy().into_owned())
        .collect();

    let (translated, temp_schema_file) = translate_args(&args, first_positional)?;
    let mut argv = Vec::with_capacity(1 + translated.len() + trailing_raw.len());
    argv.push(program);
    argv.extend(translated.into_iter().map(OsString::from));
    argv.extend(trailing_raw.iter().cloned());

    Ok(TranslatedInvocation {
        argv,
        _temp_schema_file: temp_schema_file,
    })
}

fn translate_args(
    args: &[String],
    first_positional: Option<(usize, &str)>,
) -> Result<(Vec<String>, Option<NamedTempFile>), CliError> {
    let mut headless_print = false;
    let mut output_format: Option<OutputFormat> = None;
    let mut json_schema: Option<String> = None;
    let mut continue_session = false;
    let mut no_session_persistence = false;
    let mut budget = HeadlessBudgetConfig::default();
    let mut fallback_models: Vec<String> = Vec::new();
    let mut allowed_tools: Option<String> = None;
    let mut disallowed_tools: Option<String> = None;
    let mut tools_filter: Option<String> = None;
    let mut append_system_prompt: Option<String> = None;
    let mut system_prompt_file: Option<String> = None;
    let mut mcp_config: Option<String> = None;
    let mut strict_mcp_config = false;
    let mut session_name: Option<String> = None;
    let mut messaging_socket_path: Option<String> = None;
    let mut has_remote_flag = false;
    let mut has_cloud_flag = false;
    let mut has_help_or_version = false;
    let mut passthrough: Vec<String> = Vec::new();
    let mut exec_passthrough_idx: Option<usize> = None;

    let explicit_exec_src_idx = match first_positional {
        Some((pos, "exec" | "e")) => Some(pos),
        _ => None,
    };
    let has_explicit_exec_subcommand = explicit_exec_src_idx.is_some();

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-h" | "--help" | "-V" | "--version" => {
                has_help_or_version = true;
                passthrough.push(args[i].clone());
            }
            "--remote" => {
                has_remote_flag = true;
                passthrough.push(args[i].clone());
                if let Some(val) = args.get(i + 1) {
                    i += 1;
                    passthrough.push(val.clone());
                }
            }
            _ if arg.starts_with("--remote=") => {
                has_remote_flag = true;
                passthrough.push(args[i].clone());
            }
            "--cloud" => {
                has_cloud_flag = true;
                passthrough.push(args[i].clone());
            }
            "-p" | "--print" if !has_explicit_exec_subcommand => {
                headless_print = true;
            }
            "--output-format" => {
                let val = next_flag_value(args, &mut i, "--output-format")?;
                output_format = Some(match val.as_str() {
                    "text" => OutputFormat::Text,
                    "json" => OutputFormat::Json,
                    "stream-json" => OutputFormat::StreamJson,
                    other => {
                        return Err(CliError::usage(format!(
                            "unsupported --output-format `{other}` (expected text, json, or stream-json)"
                        )));
                    }
                });
            }
            "--json-schema" => {
                json_schema = Some(next_flag_value(args, &mut i, "--json-schema")?);
            }
            "--continue" => {
                continue_session = true;
            }
            "--no-session-persistence" => {
                no_session_persistence = true;
            }
            "--max-turns" => {
                let raw = next_flag_value(args, &mut i, "--max-turns")?;
                let parsed: u32 = raw.parse().map_err(|_| {
                    CliError::usage(format!(
                        "invalid --max-turns `{raw}` (expected positive integer)"
                    ))
                })?;
                if parsed == 0 {
                    return Err(CliError::usage("--max-turns must be >= 1"));
                }
                budget.max_turns = Some(parsed);
            }
            "--max-budget-usd" => {
                let raw = next_flag_value(args, &mut i, "--max-budget-usd")?;
                let parsed: f64 = raw.parse().map_err(|_| {
                    CliError::usage(format!(
                        "invalid --max-budget-usd `{raw}` (expected positive number)"
                    ))
                })?;
                if !parsed.is_finite() || parsed <= 0.0 {
                    return Err(CliError::usage(
                        "--max-budget-usd must be a finite positive number",
                    ));
                }
                budget.max_budget_usd = Some(parsed);
            }
            "--max-tokens" => {
                let raw = next_flag_value(args, &mut i, "--max-tokens")?;
                let parsed: u64 = raw.parse().map_err(|_| {
                    CliError::usage(format!(
                        "invalid --max-tokens `{raw}` (expected positive integer)"
                    ))
                })?;
                if parsed == 0 {
                    return Err(CliError::usage("--max-tokens must be >= 1"));
                }
                budget.max_tokens = Some(parsed);
            }
            "--fallback-model" => {
                let raw = next_flag_value(args, &mut i, "--fallback-model")?;
                for model in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    fallback_models.push(model.to_string());
                }
            }
            "--allowedTools" => {
                allowed_tools = Some(next_flag_value(args, &mut i, "--allowedTools")?);
            }
            "--disallowedTools" => {
                disallowed_tools = Some(next_flag_value(args, &mut i, "--disallowedTools")?);
            }
            "--tools" => {
                tools_filter = Some(next_flag_value(args, &mut i, "--tools")?);
            }
            "--append-system-prompt" => {
                append_system_prompt =
                    Some(next_flag_value(args, &mut i, "--append-system-prompt")?);
            }
            "--system-prompt-file" => {
                system_prompt_file = Some(next_flag_value(args, &mut i, "--system-prompt-file")?);
            }
            "--mcp-config" => {
                mcp_config = Some(next_flag_value(args, &mut i, "--mcp-config")?);
            }
            "--strict-mcp-config" => {
                strict_mcp_config = true;
            }
            "--name" | "-n" => {
                let val = next_flag_value(args, &mut i, arg)?;
                session_name = Some(val.clone());
                passthrough.push(arg.to_string());
                passthrough.push(val);
            }
            _ if arg.starts_with("--name=") => {
                if let Some(val) = arg.strip_prefix("--name=") {
                    session_name = Some(val.to_string());
                }
                passthrough.push(args[i].clone());
            }
            _ => {
                if takes_root_flag_value(arg) {
                    passthrough.push(args[i].clone());
                    if let Some(val) = args.get(i + 1) {
                        i += 1;
                        passthrough.push(val.clone());
                    }
                } else if arg == "--messaging-socket-path" {
                    let raw = next_flag_value(args, &mut i, "--messaging-socket-path")?;
                    if raw.trim().is_empty() {
                        return Err(CliError::usage(
                            "--messaging-socket-path requires a non-empty absolute socket path",
                        ));
                    }
                    messaging_socket_path = Some(raw);
                } else {
                    if explicit_exec_src_idx == Some(i) {
                        exec_passthrough_idx = Some(passthrough.len());
                    }
                    passthrough.push(args[i].clone());
                }
            }
        }
        i += 1;
    }

    HeadlessBudgetLedger::validate_session_flags(continue_session, no_session_persistence)
        .map_err(|e| CliError::usage(e.to_string()))?;

    let is_headless_exec = headless_print || has_explicit_exec_subcommand;
    if !is_headless_exec {
        if no_session_persistence {
            return Err(CliError::usage(
                "--no-session-persistence requires `-p`/`--print` or `exec`",
            ));
        }
        if output_format.is_some() {
            return Err(CliError::usage(
                "--output-format requires `-p`/`--print` or `exec`",
            ));
        }
        if json_schema.is_some() {
            return Err(CliError::usage(
                "--json-schema requires `-p`/`--print` or `exec`",
            ));
        }
    }

    let mut out_args: Vec<String> = Vec::new();
    let mut temp_schema_file: Option<NamedTempFile> = None;

    let mut exec_option_flags: Vec<String> = Vec::new();
    if is_headless_exec {
        if no_session_persistence {
            exec_option_flags.push("--ephemeral".to_string());
        }
        if matches!(
            output_format,
            Some(OutputFormat::Json | OutputFormat::StreamJson)
        ) {
            exec_option_flags.push("--json".to_string());
        }
        if let Some(schema_arg) = json_schema {
            let path = Path::new(&schema_arg);
            if path.is_file() {
                exec_option_flags.push("--output-schema".to_string());
                exec_option_flags.push(schema_arg);
            } else {
                let parsed: serde_json::Value = serde_json::from_str(&schema_arg).map_err(|e| {
                    CliError::usage(format!(
                        "--json-schema must be an existing file path or valid JSON object: {e}"
                    ))
                })?;
                if !parsed.is_object() {
                    return Err(CliError::usage(
                        "--json-schema inline JSON must be a JSON object",
                    ));
                }
                if !has_help_or_version {
                    let mut tmp = NamedTempFile::new().map_err(|e| {
                        CliError::usage(format!("failed to create temporary schema file: {e}"))
                    })?;
                    tmp.write_all(schema_arg.as_bytes()).map_err(|e| {
                        CliError::usage(format!("failed to write temporary schema file: {e}"))
                    })?;
                    let tmp_path = tmp.path().to_string_lossy().to_string();
                    exec_option_flags.push("--output-schema".to_string());
                    exec_option_flags.push(tmp_path);
                    temp_schema_file = Some(tmp);
                }
            }
        }
    }

    if headless_print {
        out_args.push("exec".to_string());
        out_args.extend(exec_option_flags);
        if continue_session {
            // Place exec-level options before `resume --last`, and prompt/trailing args after.
            let mut exec_flags = Vec::new();
            let mut rest = Vec::new();
            let mut k = 0;
            while k < passthrough.len() {
                let a = passthrough[k].as_str();
                if a.starts_with('-') {
                    exec_flags.push(passthrough[k].clone());
                    if (takes_root_flag_value(a) || matches!(a, "-p" | "--name" | "-n"))
                        && let Some(val) = passthrough.get(k + 1)
                    {
                        k += 1;
                        exec_flags.push(val.clone());
                    }
                    k += 1;
                    continue;
                }
                rest.extend(passthrough[k..].iter().cloned());
                break;
            }
            out_args.extend(exec_flags);
            out_args.push("resume".to_string());
            out_args.push("--last".to_string());
            passthrough = rest;
        }
    } else if has_explicit_exec_subcommand {
        if let Some(exec_pos) = exec_passthrough_idx {
            let insert_at = exec_pos + 1;
            passthrough.splice(insert_at..insert_at, exec_option_flags.iter().cloned());
            if continue_session {
                // Advance past exec-level flags after `exec` so non-global options like
                // `--profile` remain at the `exec` command level before `resume --last`.
                let mut scan = insert_at + exec_option_flags.len();
                while scan < passthrough.len() {
                    let a = passthrough[scan].as_str();
                    if a.starts_with('-') {
                        if takes_root_flag_value(a) || matches!(a, "-p" | "--name" | "-n") {
                            scan = (scan + 2).min(passthrough.len());
                        } else {
                            scan += 1;
                        }
                    } else {
                        break;
                    }
                }
                passthrough.splice(scan..scan, ["resume".to_string(), "--last".to_string()]);
            }
        }
    } else if continue_session {
        out_args.push("resume".to_string());
        out_args.push("--last".to_string());
    }

    if let Some(max_turns) = budget.max_turns {
        out_args.push("-c".to_string());
        out_args.push(format!("vellux.headless.max_turns={max_turns}"));
    }
    if let Some(max_budget_usd) = budget.max_budget_usd {
        out_args.push("-c".to_string());
        out_args.push(format!("vellux.headless.max_budget_usd=\"{max_budget_usd}\""));
    }
    if let Some(max_tokens) = budget.max_tokens {
        out_args.push("-c".to_string());
        out_args.push(format!("vellux.headless.max_tokens={max_tokens}"));
    }
    if !fallback_models.is_empty() {
        out_args.push("-c".to_string());
        out_args.push(format!(
            "vellux.headless.fallback_models={}",
            toml_string_array(&fallback_models.join(","))
        ));
    }
    if let Some(allowed) = allowed_tools {
        out_args.push("-c".to_string());
        out_args.push(format!(
            "vellux.headless.allowed_tools={}",
            toml_string_array(&allowed)
        ));
    }
    if let Some(disallowed) = disallowed_tools {
        out_args.push("-c".to_string());
        out_args.push(format!(
            "vellux.headless.disallowed_tools={}",
            toml_string_array(&disallowed)
        ));
    }
    if let Some(tools) = tools_filter {
        out_args.push("-c".to_string());
        out_args.push(format!(
            "vellux.headless.tools={}",
            toml_string_array(&tools)
        ));
    }
    if let Some(prompt_text) = append_system_prompt {
        let encoded = serde_json::to_string(&prompt_text).unwrap_or_else(|_| "\"\"".to_string());
        out_args.push("-c".to_string());
        out_args.push(format!("vellux.headless.append_system_prompt={encoded}"));
    }
    if let Some(file_path) = system_prompt_file {
        if !Path::new(&file_path).is_file() {
            return Err(CliError::usage(format!(
                "--system-prompt-file `{file_path}` does not exist"
            )));
        }
        let encoded = serde_json::to_string(&file_path).unwrap_or_else(|_| "\"\"".to_string());
        out_args.push("-c".to_string());
        out_args.push(format!("model_instructions_file={encoded}"));
    }
    if let Some(mcp_arg) = mcp_config {
        let path = Path::new(&mcp_arg);
        if path.is_file() {
            let raw = fs::read_to_string(path).map_err(|e| {
                CliError::usage(format!("failed to read --mcp-config `{mcp_arg}`: {e}"))
            })?;
            serde_json::from_str::<serde_json::Value>(&raw).map_err(|e| {
                CliError::usage(format!("invalid JSON in --mcp-config `{mcp_arg}`: {e}"))
            })?;
        } else {
            serde_json::from_str::<serde_json::Value>(&mcp_arg).map_err(|e| {
                CliError::usage(format!(
                    "--mcp-config must be a readable JSON file or inline JSON: {e}"
                ))
            })?;
        }
        let encoded = serde_json::to_string(&mcp_arg).unwrap_or_else(|_| "\"\"".to_string());
        out_args.push("-c".to_string());
        out_args.push(format!("vellux.mcp.extra_config={encoded}"));
    }
    if strict_mcp_config {
        out_args.push("-c".to_string());
        out_args.push("vellux.mcp.strict_config=true".to_string());
    }
    if let Some(name) = session_name
        && !name.trim().is_empty()
        && !has_remote_flag
        && !has_cloud_flag
    {
        let encoded = serde_json::to_string(&name).unwrap_or_else(|_| "\"\"".to_string());
        out_args.push("-c".to_string());
        out_args.push(format!("vellux.channels.session_name={encoded}"));
    }
    if let Some(sock) = messaging_socket_path {
        let encoded = serde_json::to_string(&sock).unwrap_or_else(|_| "\"\"".to_string());
        out_args.push("-c".to_string());
        out_args.push(format!("vellux.channels.messaging_socket_path={encoded}"));
    }

    out_args.extend(passthrough);

    Ok((out_args, temp_schema_file))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_vec(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn translates_headless_print_flags_and_inline_json_schema()
    -> Result<(), Box<dyn std::error::Error>> {
        let args = to_vec(&[
            "-p",
            "--output-format",
            "stream-json",
            "--json-schema",
            r#"{"type":"object","properties":{"ok":{"type":"boolean"}}}"#,
            "--no-session-persistence",
            "--max-turns",
            "5",
            "--max-budget-usd",
            "1.5",
            "--fallback-model",
            "gpt-5-mini,gpt-5",
            "--allowedTools",
            "Read,Grep",
            "--strict-mcp-config",
            "--name",
            "worker-a",
            "summarize repo",
        ]);
        let (out, _tmp) = translate_args(&args, None).expect("translation succeeds");
        assert_eq!(out[0], "exec");
        assert!(out.contains(&"--ephemeral".to_string()));
        assert!(out.contains(&"--json".to_string()));
        assert!(out.contains(&"vellux.headless.max_turns=5".to_string()));
        assert!(out.contains(&"vellux.headless.max_budget_usd=\"1.5\"".to_string()));
        assert!(out.contains(&"vellux.headless.fallback_models=[\"gpt-5-mini\", \"gpt-5\"]".to_string()));
        assert!(out.contains(&"vellux.headless.allowed_tools=[\"Read\", \"Grep\"]".to_string()));
        assert!(out.contains(&"vellux.mcp.strict_config=true".to_string()));
        assert!(out.contains(&"vellux.channels.session_name=\"worker-a\"".to_string()));
        assert_eq!(out.last().map(String::as_str), Some("summarize repo"));
        Ok(())
    }

    #[test]
    fn rejects_conflicting_continue_and_no_session_persistence() {
        let args = to_vec(&["-p", "--continue", "--no-session-persistence", "hello"]);
        let err = translate_args(&args, None).expect_err("must reject conflicting flags");
        assert!(err.message.contains("--continue"));
    }

    #[test]
    fn preserves_interactive_passthrough_flags() {
        let args = to_vec(&["--profile", "vellux", "--model", "gpt-5", "fix tests"]);
        let (out, _tmp) = translate_args(&args, Some((4, "fix tests"))).expect("translation succeeds");
        assert_eq!(out, args);
    }

    #[test]
    fn explicit_exec_translates_ephemeral_json_schema_and_continue() {
        let res = preprocess_argv([
            "vellux",
            "exec",
            "--no-session-persistence",
            "--output-format",
            "json",
            "--json-schema",
            r#"{"type":"object"}"#,
            "hello",
        ])
        .expect("exec translation succeeds");
        assert!(res.argv.contains(&OsString::from("exec")));
        assert!(res.argv.contains(&OsString::from("--ephemeral")));
        assert!(res.argv.contains(&OsString::from("--json")));
        assert!(res.argv.contains(&OsString::from("--output-schema")));
        assert_eq!(res.argv.last(), Some(&OsString::from("hello")));

        let cont = preprocess_argv(["vellux", "exec", "--profile", "work", "--continue", "next"])
            .expect("ok");
        assert!(cont.argv.windows(6).any(|w| {
            w[0] == "exec"
                && w[1] == "--profile"
                && w[2] == "work"
                && w[3] == "resume"
                && w[4] == "--last"
                && w[5] == "next"
        }));

        let short_profile = preprocess_argv([
            "vellux",
            "--profile",
            "e",
            "exec",
            "--output-format",
            "json",
            "hello",
        ])
        .expect("profile named e");
        assert!(short_profile.argv.windows(4).any(|w| {
            w[0] == "--profile" && w[1] == "e" && w[2] == "exec" && w[3] == "--json"
        }));

        let oss_print = preprocess_argv(["vellux", "--oss", "-p", "hello"]).expect("oss print");
        assert_eq!(oss_print.argv[1], "exec");
        assert!(oss_print.argv.contains(&OsString::from("--oss")));
        assert_eq!(oss_print.argv.last(), Some(&OsString::from("hello")));
    }

    #[test]
    fn native_subcommands_and_double_dash_args_pass_through_untouched() {
        let mcp = preprocess_argv([
            "vellux",
            "mcp",
            "add",
            "demo",
            "--",
            "server",
            "--max-tokens",
            "500",
        ])
        .expect("mcp passthrough");
        assert_eq!(
            mcp.argv,
            vec![
                OsString::from("vellux"),
                OsString::from("mcp"),
                OsString::from("add"),
                OsString::from("demo"),
                OsString::from("--"),
                OsString::from("server"),
                OsString::from("--max-tokens"),
                OsString::from("500"),
            ]
        );

        let prompt_exec = preprocess_argv(["vellux", "-p", "exec"]).expect("prompt exec");
        assert_eq!(prompt_exec.argv[1], "exec");
        assert_eq!(prompt_exec.argv[2], "exec");

        let remote = preprocess_argv([
            "vellux",
            "exec",
            "--remote",
            "ws://127.0.0.1:8080",
            "--name",
            "demo",
            "hi",
        ])
        .expect("remote exec");
        assert!(!remote.argv.iter().any(|a| a.to_string_lossy().contains("vellux.channels.session_name")));
    }

    #[test]
    fn rejects_orphan_headless_only_flags_and_skips_schema_tempfile_on_help() {
        let err = preprocess_argv(["vellux", "--no-session-persistence", "hello"])
            .expect_err("must reject without -p/exec");
        assert!(err.message.contains("--no-session-persistence"));

        let help = preprocess_argv([
            "vellux",
            "-p",
            "--json-schema",
            r#"{"type":"object"}"#,
            "--help",
        ])
        .expect("help ok");
        assert!(help._temp_schema_file.is_none());
    }

    #[test]
    fn preprocess_argv_preserves_program_name() {
        let res = preprocess_argv(["vellux", "--name", "demo", "hi"]).expect("ok");
        assert_eq!(res.argv[0], "vellux");
        assert!(res.argv.contains(&OsString::from("vellux.channels.session_name=\"demo\"")));
        assert!(res.argv.windows(2).any(|w| w[0] == "--name" && w[1] == "demo"));
    }

    #[test]
    fn preprocess_argv_preserves_name_equals_and_short_flag() {
        let res = preprocess_argv(["vellux", "--profile", "vellux", "--name=alpha"]).expect("ok");
        assert!(res.argv.contains(&OsString::from("vellux.channels.session_name=\"alpha\"")));
        assert!(res.argv.contains(&OsString::from("--name=alpha")));

        let short = preprocess_argv(["vellux", "-n", "beta"]).expect("ok");
        assert!(short.argv.contains(&OsString::from("vellux.channels.session_name=\"beta\"")));
        assert!(short.argv.windows(2).any(|w| w[0] == "-n" && w[1] == "beta"));
    }

    #[test]
    fn preprocess_argv_passes_blank_name_for_downstream_validation() {
        let res = preprocess_argv(["vellux", "--name", "   "]).expect("ok");
        assert!(!res.argv.iter().any(|a| a.to_string_lossy().contains("vellux.channels.session_name")));
        assert!(res.argv.windows(2).any(|w| w[0] == "--name" && w[1] == "   "));
    }
}
