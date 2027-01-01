# Rebasing Vellux onto Upstream `openai/codex`

Vellux preserves upstream `openai/codex` commit history prior to the current baseline (`254fb6369c`) and keeps its own commits compact and cleanly separated on top.

## Setup Upstream Remote

```bash
git remote add upstream https://github.com/openai/codex.git
git fetch upstream main
```

## Rebase Procedure

1. Create a working branch from `main` and rebase onto the target upstream release tag or commit:

   ```bash
   git checkout -b rebase/codex-<new-version>
   git rebase <upstream-commit-or-tag>
   ```

2. Resolve conflicts (most Vellux logic is isolated inside `codex-rs/vellux/`, so conflicts are typically limited to integration hooks in `codex-rs/core`, `codex-rs/exec`, `codex-rs/tui`, and `codex-rs/cli`). Preserve Apache-2.0 file-level modification notices (`// Modified by Vellux` / `# Modified by Vellux`) on modified upstream source files.
3. Update `CODEX_COMPAT_VERSION` and `VELLUX_SEMVER` (and bump `VELLUX_VERSION` for the next release) in [`codex-rs/vellux/vellux-core/src/version.rs`](../../codex-rs/vellux/vellux-core/src/version.rs), regenerate `codex-rs/core/config.schema.json` if config types changed (`cd codex-rs && cargo run --locked -p codex-config-schema --bin codex-write-config-schema`), and update baseline notes in `README.md` / `README.zh-CN.md`.
4. Verify locally before merging:

   ```bash
   cd codex-rs
   cargo clippy --locked -p vellux-core -p vellux-channels -p vellux-rules -p vellux-memory -p vellux-agents -p vellux-tools -p vellux-cli --all-targets -- -D warnings
   cargo test --locked -p vellux-core -p vellux-channels -p vellux-rules -p vellux-memory -p vellux-agents -p vellux-tools -p vellux-cli
   cargo test --locked -p codex-core --lib config_schema_matches_fixture
   cargo check --locked -p codex-tui -p codex-cli --bin vellux -p codex-code-mode-host --bin codex-code-mode-host
   ```

5. Ensure `.github/workflows/` continues to contain only Vellux workflows (drop any newly added upstream OpenAI-internal workflows if brought in by rebase).
