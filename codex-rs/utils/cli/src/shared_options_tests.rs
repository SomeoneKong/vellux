// Modified by Vellux (https://github.com/SomeoneKong/vellux)
//! Tests shared command-line option inheritance.

use super::SharedCliOptions;

#[test]
fn inherits_worktree_from_root_without_clearing_subcommand_choice() {
    let mut options = SharedCliOptions::default();
    let root = SharedCliOptions {
        worktree: true,
        ..Default::default()
    };
    options.inherit_exec_root_options(&root);
    assert!(options.worktree);

    options.inherit_exec_root_options(&SharedCliOptions::default());
    assert!(options.worktree);
}

#[test]
fn applies_worktree_subcommand_override_without_clearing_root_choice() {
    let mut options = SharedCliOptions::default();
    options.apply_subcommand_overrides(SharedCliOptions {
        worktree: true,
        ..Default::default()
    });
    assert!(options.worktree);

    options.apply_subcommand_overrides(SharedCliOptions::default());
    assert!(options.worktree);
}

#[test]
fn inherits_and_overrides_session_name() {
    let mut options = SharedCliOptions::default();
    let root = SharedCliOptions {
        name: Some("root-session".to_string()),
        ..Default::default()
    };
    options.inherit_exec_root_options(&root);
    assert_eq!(options.name.as_deref(), Some("root-session"));

    options.apply_subcommand_overrides(SharedCliOptions {
        name: Some("subcommand-session".to_string()),
        ..Default::default()
    });
    assert_eq!(options.name.as_deref(), Some("subcommand-session"));

    options.apply_subcommand_overrides(SharedCliOptions::default());
    assert_eq!(options.name.as_deref(), Some("subcommand-session"));
}
