use serde::Deserialize;
use serde::Serialize;

/// Unified four-way completion contract across coupled subsystems
/// (O2 -> O3, O3 -> O4, O8 -> O4, Queue -> O5, Subagent -> Parent).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum CrossStageOutcome<T, P> {
    /// All intended effects succeeded with verified final state.
    Completed(T),
    /// No side effect was applied (rejected, conflicted, or cancelled before effect).
    NotApplied { reason: String },
    /// Some effects succeeded and some failed; callers must preserve applied artifacts
    /// and pass recovery responsibility forward rather than discarding.
    PartiallyApplied { summary: P, recovery_ref: String },
    /// Actual side effect could not be confirmed; recovery ownership is handed off.
    OutcomeUncertain {
        recovery_ref: String,
        detail: String,
    },
}

impl<T, P> CrossStageOutcome<T, P> {
    #[must_use]
    pub fn has_possible_side_effect(&self) -> bool {
        !matches!(self, Self::NotApplied { .. })
    }
}
