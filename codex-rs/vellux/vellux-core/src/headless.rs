use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;

/// Machine-readable terminal outcome for headless `vellux -p` runs.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HeadlessTerminalStatus {
    Success,
    ErrorMaxTurns,
    ErrorMaxBudgetUsd,
    ErrorMaxStructuredOutputRetries,
    ErrorDuringExecution,
}

impl HeadlessTerminalStatus {
    #[must_use]
    pub const fn exit_code(self) -> u8 {
        match self {
            Self::Success => 0,
            Self::ErrorMaxTurns => 2,
            Self::ErrorMaxBudgetUsd => 3,
            Self::ErrorMaxStructuredOutputRetries => 4,
            Self::ErrorDuringExecution => 1,
        }
    }
}

#[derive(Debug, Error, PartialEq)]
pub enum HeadlessBudgetError {
    #[error("--max-budget-usd requires known pricing for model `{model}`; provide --max-tokens instead")]
    UnknownModelPricing { model: String },
    #[error("conflicting headless flags: --continue cannot be combined with --no-session-persistence")]
    ConflictingSessionFlags,
    #[error("turn limit exceeded ({used}/{limit})")]
    MaxTurnsExceeded { used: u32, limit: u32 },
    #[error("USD budget limit exceeded (spent+reserved={projected_usd:.4}, limit={limit_usd:.4})")]
    MaxBudgetExceeded { projected_usd: f64, limit_usd: f64 },
    #[error("token limit exceeded (used+reserved={projected_tokens}, limit={limit_tokens})")]
    MaxTokensExceeded {
        projected_tokens: u64,
        limit_tokens: u64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct HeadlessBudgetConfig {
    pub max_turns: Option<u32>,
    pub max_budget_usd: Option<f64>,
    pub max_tokens: Option<u64>,
    pub max_structured_output_retries: u32,
}

impl Default for HeadlessBudgetConfig {
    fn default() -> Self {
        Self {
            max_turns: None,
            max_budget_usd: None,
            max_tokens: None,
            max_structured_output_retries: 2,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct PendingReservation {
    usd: f64,
    tokens: u64,
}

/// Unified root-run budget authority covering root requests, subagents, workflows, hooks,
/// memory auxiliary calls, and structured-output retries.
/// Uses conservative pre-flight reservation so concurrent dispatches cannot overspend together.
#[derive(Debug, Clone)]
pub struct HeadlessBudgetLedger {
    config: HeadlessBudgetConfig,
    turns_used: u32,
    spent_usd: f64,
    spent_tokens: u64,
    reserved: BTreeMap<String, PendingReservation>,
    structured_output_retries: u32,
    admitting_new_work: bool,
}

impl HeadlessBudgetLedger {
    pub fn new(
        config: HeadlessBudgetConfig,
        model_name: &str,
        model_price_known: bool,
    ) -> Result<Self, HeadlessBudgetError> {
        if config.max_budget_usd.is_some() && !model_price_known {
            return Err(HeadlessBudgetError::UnknownModelPricing {
                model: model_name.to_string(),
            });
        }
        Ok(Self {
            config,
            turns_used: 0,
            spent_usd: 0.0,
            spent_tokens: 0,
            reserved: BTreeMap::new(),
            structured_output_retries: 0,
            admitting_new_work: true,
        })
    }

    pub fn validate_session_flags(
        continue_session: bool,
        no_session_persistence: bool,
    ) -> Result<(), HeadlessBudgetError> {
        if continue_session && no_session_persistence {
            return Err(HeadlessBudgetError::ConflictingSessionFlags);
        }
        Ok(())
    }

    #[must_use]
    pub fn reserved_usd(&self) -> f64 {
        self.reserved.values().map(|r| r.usd).sum()
    }

    #[must_use]
    pub fn reserved_tokens(&self) -> u64 {
        self.reserved.values().map(|r| r.tokens).sum()
    }

    /// Reserves conservative budget BEFORE dispatching a root/subagent/auxiliary model request.
    pub fn try_reserve(
        &mut self,
        request_id: impl Into<String>,
        counts_as_turn: bool,
        estimated_usd: f64,
        estimated_tokens: u64,
    ) -> Result<(), HeadlessBudgetError> {
        if !self.admitting_new_work {
            return Err(HeadlessBudgetError::MaxBudgetExceeded {
                projected_usd: self.spent_usd + self.reserved_usd(),
                limit_usd: self.config.max_budget_usd.unwrap_or(0.0),
            });
        }
        if counts_as_turn
            && let Some(limit) = self.config.max_turns
            && self.turns_used >= limit
        {
            self.admitting_new_work = false;
            return Err(HeadlessBudgetError::MaxTurnsExceeded {
                used: self.turns_used,
                limit,
            });
        }
        if let Some(limit_usd) = self.config.max_budget_usd {
            let projected = self.spent_usd + self.reserved_usd() + estimated_usd;
            if projected > limit_usd {
                self.admitting_new_work = false;
                return Err(HeadlessBudgetError::MaxBudgetExceeded {
                    projected_usd: projected,
                    limit_usd,
                });
            }
        }
        if let Some(limit_tokens) = self.config.max_tokens {
            let projected = self
                .spent_tokens
                .saturating_add(self.reserved_tokens())
                .saturating_add(estimated_tokens);
            if projected > limit_tokens {
                self.admitting_new_work = false;
                return Err(HeadlessBudgetError::MaxTokensExceeded {
                    projected_tokens: projected,
                    limit_tokens,
                });
            }
        }
        if counts_as_turn {
            self.turns_used += 1;
        }
        self.reserved.insert(
            request_id.into(),
            PendingReservation {
                usd: estimated_usd,
                tokens: estimated_tokens,
            },
        );
        Ok(())
    }

    /// Replaces the pre-flight reservation with actual settled usage upon request completion.
    pub fn settle(&mut self, request_id: &str, actual_usd: f64, actual_tokens: u64) {
        self.reserved.remove(request_id);
        self.spent_usd += actual_usd;
        self.spent_tokens = self.spent_tokens.saturating_add(actual_tokens);
    }

    pub fn record_structured_output_retry(&mut self) -> Result<(), HeadlessTerminalStatus> {
        self.structured_output_retries += 1;
        if self.structured_output_retries > self.config.max_structured_output_retries {
            self.admitting_new_work = false;
            return Err(HeadlessTerminalStatus::ErrorMaxStructuredOutputRetries);
        }
        Ok(())
    }

    pub fn stop_admitting(&mut self) {
        self.admitting_new_work = false;
    }

    #[must_use]
    pub fn spent_usd(&self) -> f64 {
        self.spent_usd
    }

    #[must_use]
    pub fn spent_tokens(&self) -> u64 {
        self.spent_tokens
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestFailurePhase {
    BeforeAcceptance,
    AcceptanceUncertain,
    AfterAcceptanceNoSideEffects,
    AfterToolSideEffects,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FallbackDecision {
    SwitchToModel(String),
    ContinueFromCommittedHistory(String),
    DeniedSideEffectsOrUncertain { reason: String },
    Exhausted,
}

/// Ordered `--fallback-model` policy preventing blind task replay after irreversible side-effects.
#[derive(Debug, Clone)]
pub struct FallbackModelPolicy {
    candidates: Vec<String>,
    next_index: usize,
}

impl FallbackModelPolicy {
    #[must_use]
    pub fn new(candidates: Vec<String>) -> Self {
        Self {
            candidates,
            next_index: 0,
        }
    }

    pub fn next_fallback(
        &mut self,
        phase: RequestFailurePhase,
        user_cancelled_or_budget_exhausted: bool,
    ) -> FallbackDecision {
        if user_cancelled_or_budget_exhausted {
            return FallbackDecision::DeniedSideEffectsOrUncertain {
                reason: "cancelled or budget exhausted; fallback disabled".to_string(),
            };
        }
        match phase {
            RequestFailurePhase::AcceptanceUncertain => {
                FallbackDecision::DeniedSideEffectsOrUncertain {
                    reason: "prior model acceptance is uncertain; refuse automatic replay"
                        .to_string(),
                }
            }
            RequestFailurePhase::AfterToolSideEffects => {
                if let Some(model) = self.take_next() {
                    FallbackDecision::ContinueFromCommittedHistory(model)
                } else {
                    FallbackDecision::Exhausted
                }
            }
            RequestFailurePhase::BeforeAcceptance
            | RequestFailurePhase::AfterAcceptanceNoSideEffects => {
                if let Some(model) = self.take_next() {
                    FallbackDecision::SwitchToModel(model)
                } else {
                    FallbackDecision::Exhausted
                }
            }
        }
    }

    fn take_next(&mut self) -> Option<String> {
        let model = self.candidates.get(self.next_index)?.clone();
        self.next_index += 1;
        Some(model)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_reservations_prevent_four_way_budget_overspend() {
        assert!(matches!(
            HeadlessBudgetLedger::new(
                HeadlessBudgetConfig {
                    max_budget_usd: Some(1.0),
                    ..Default::default()
                },
                "custom-gateway-model",
                false
            ),
            Err(HeadlessBudgetError::UnknownModelPricing { .. })
        ));

        let mut ledger = HeadlessBudgetLedger::new(
            HeadlessBudgetConfig {
                max_budget_usd: Some(1.0),
                ..Default::default()
            },
            "gpt-5",
            true,
        )
        .expect("ledger");

        // Root spends 0.80
        assert!(ledger.try_reserve("root-1", true, 0.80, 1000).is_ok());
        ledger.settle("root-1", 0.80, 1000);

        // 4 concurrent subagents each estimate 0.15 -> only 1 admitted, remaining 3 rejected!
        assert!(ledger.try_reserve("sub-1", false, 0.15, 200).is_ok());
        assert!(matches!(
            ledger.try_reserve("sub-2", false, 0.15, 200),
            Err(HeadlessBudgetError::MaxBudgetExceeded { .. })
        ));
    }

    #[test]
    fn fallback_forbids_replay_on_uncertain_acceptance_and_forces_committed_history_after_tools() {
        let mut policy = FallbackModelPolicy::new(vec!["m2".to_string(), "m3".to_string()]);
        assert_eq!(
            policy.next_fallback(RequestFailurePhase::BeforeAcceptance, false),
            FallbackDecision::SwitchToModel("m2".to_string())
        );
        assert!(matches!(
            policy.next_fallback(RequestFailurePhase::AcceptanceUncertain, false),
            FallbackDecision::DeniedSideEffectsOrUncertain { .. }
        ));
        assert_eq!(
            policy.next_fallback(RequestFailurePhase::AfterToolSideEffects, false),
            FallbackDecision::ContinueFromCommittedHistory("m3".to_string())
        );
        assert_eq!(
            policy.next_fallback(RequestFailurePhase::BeforeAcceptance, false),
            FallbackDecision::Exhausted
        );
    }
}
