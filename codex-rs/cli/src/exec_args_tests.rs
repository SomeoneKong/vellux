// Modified by Vellux (https://github.com/SomeoneKong/vellux)
//! Snapshot coverage for the public exec command's argument help.

use super::MultitoolCli;
use super::Subcommand;
use clap::CommandFactory;
use clap::Parser;
use pretty_assertions::assert_eq;

#[test]
fn exec_help_documents_cyber_access_program() {
    let help = MultitoolCli::command()
        .term_width(80)
        .try_get_matches_from(["codex", "exec", "--help"])
        .expect_err("help should short-circuit");
    assert_eq!(help.kind(), clap::error::ErrorKind::DisplayHelp);
    let remote_help = help
        .to_string()
        .lines()
        .skip_while(|line| !line.contains("--remote <ADDR>"))
        .take_while(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    insta::assert_snapshot!(remote_help.trim(), @r"
    --remote <ADDR>
              Connect to an existing app server. New turns inherit the thread's
              model and effort. Use --model and --effort to update those defaults. A
              prompt joining an active goal turn uses that turn's settings
    ");
    let program_help = help
        .to_string()
        .lines()
        .skip_while(|line| !line.contains("--cyber-access-program"))
        .take_while(|line| !line.is_empty())
        .map(str::trim_end)
        .collect::<Vec<_>>()
        .join("\n");
    insta::assert_snapshot!(program_help.trim(), @r"
    --cyber-access-program <PROGRAM>
              Request an experimental Cyber access program for this turn (OpenAI
              provider only). Omit to use server defaults. Not supported with
              review; fork requires a prompt

              [possible values: standard, daybreak_blue, daybreak_red]
    ");
}

#[test]
fn parses_name_flag_for_interactive_and_exec() {
    let tui_long = MultitoolCli::try_parse_from(["vellux", "--name", "alpha", "hello"])
        .expect("interactive --name should parse");
    assert_eq!(tui_long.interactive.name.as_deref(), Some("alpha"));
    assert_eq!(tui_long.interactive.prompt.as_deref(), Some("hello"));

    let tui_short = MultitoolCli::try_parse_from(["vellux", "-n", "alpha-short"])
        .expect("interactive -n should parse");
    assert_eq!(tui_short.interactive.name.as_deref(), Some("alpha-short"));

    let exec_after = MultitoolCli::try_parse_from(["vellux", "exec", "--name", "beta", "hi"])
        .expect("exec --name should parse");
    match exec_after.subcommand {
        Some(Subcommand::Exec(exec_cli)) => {
            assert_eq!(exec_cli.shared.name.as_deref(), Some("beta"));
        }
        other => panic!("expected exec subcommand, got {other:?}"),
    }

    let exec_root = MultitoolCli::try_parse_from(["vellux", "-n", "gamma", "exec", "hi"])
        .expect("root -n before exec should parse");
    assert_eq!(exec_root.interactive.name.as_deref(), Some("gamma"));
}
