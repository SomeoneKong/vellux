use vellux_core::VelluxConfig;

/// Complete set of memory business operations governed by `memory_mode` (V2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryOperation {
    Read,
    Write,
    Generate,
    Inject,
    AuxReadScope,
    Status,
    Reset,
    Clean,
    Migrate,
    TuiManage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemoryRouteDecision {
    /// Handled by Vellux project-local `<project_root>/.memory/` engine.
    ProjectLocal,
    /// Handled by upstream `~/.codex/memories/` pipeline.
    CodexNative,
    /// Explicitly rejected in `cc_project` mode so legacy global memories and `.memory/` are never destroyed.
    UnsupportedInProjectMode { message: &'static str },
}

/// Routes every memory business operation according to `[vellux].memory_mode`.
/// Switching between `cc_project` and `codex_native` never corrupts or deletes the other store.
#[must_use]
pub fn route_memory_operation(cfg: &VelluxConfig, op: MemoryOperation) -> MemoryRouteDecision {
    if !cfg.uses_project_memory() {
        return MemoryRouteDecision::CodexNative;
    }

    match op {
        MemoryOperation::Reset | MemoryOperation::Clean => {
            MemoryRouteDecision::UnsupportedInProjectMode {
                message: "Global memory reset/clean is disabled while `vellux.memory_mode = \"cc_project\"` to protect both legacy `~/.codex/memories/` and project `.memory/`. Edit `.memory/` directly or switch `memory_mode = \"codex_native\"`.",
            }
        }
        _ => MemoryRouteDecision::ProjectLocal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vellux_core::MemoryMode;

    #[test]
    fn switching_memory_mode_routes_all_operations_cleanly() {
        let cc_cfg = VelluxConfig::default();
        assert_eq!(
            route_memory_operation(&cc_cfg, MemoryOperation::Read),
            MemoryRouteDecision::ProjectLocal
        );
        let no_harness = VelluxConfig {
            cc_harness: false,
            ..Default::default()
        };
        assert_eq!(
            route_memory_operation(&no_harness, MemoryOperation::Generate),
            MemoryRouteDecision::CodexNative
        );
        assert_eq!(
            route_memory_operation(&no_harness, MemoryOperation::Clean),
            MemoryRouteDecision::CodexNative
        );
        assert!(matches!(
            route_memory_operation(&cc_cfg, MemoryOperation::Clean),
            MemoryRouteDecision::UnsupportedInProjectMode { .. }
        ));
        assert!(matches!(
            route_memory_operation(&cc_cfg, MemoryOperation::Reset),
            MemoryRouteDecision::UnsupportedInProjectMode { .. }
        ));

        let native_cfg = VelluxConfig {
            memory_mode: MemoryMode::CodexNative,
            ..Default::default()
        };
        assert_eq!(
            route_memory_operation(&native_cfg, MemoryOperation::Read),
            MemoryRouteDecision::CodexNative
        );
        assert_eq!(
            route_memory_operation(&native_cfg, MemoryOperation::Clean),
            MemoryRouteDecision::CodexNative
        );
    }
}
