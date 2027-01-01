use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;
use vellux_core::AssetMigrationState;
use vellux_core::InteractionMode;
use vellux_core::MigrationBatchRecord;

/// Runtime policy projection of an upstream `agent-roles` entry for dynamic authorization checks (O7b / V8).
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentRolePolicy {
    pub name: String,
    #[serde(default)]
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub disallowed_tools: Vec<String>,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub required_restrictions: Vec<String>,
}

/// Activation status of a role after checking required restrictions (V8 / F3 / F6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleActivationStatus {
    Enabled,
    DisabledPendingReview { missing_restrictions: Vec<String> },
}

/// Enforces that a restricted role is enabled ONLY when ALL of its required restrictions
/// (declared on the role OR recorded in a migration batch `O9`) are currently active and approved.
#[must_use]
pub fn check_role_activation(
    role: &AgentRolePolicy,
    active_effective_restrictions: &BTreeSet<String>,
    migration_batch: Option<&MigrationBatchRecord>,
) -> RoleActivationStatus {
    let mut required: BTreeSet<String> = role.required_restrictions.iter().cloned().collect();

    if let Some(batch) = migration_batch
        && let Some(asset) = batch.assets.get(&role.name)
    {
        if asset.state == AssetMigrationState::DisabledPendingReview {
            return RoleActivationStatus::DisabledPendingReview {
                missing_restrictions: asset.required_restrictions.clone(),
            };
        }
        for r in &asset.required_restrictions {
            required.insert(r.clone());
        }
    }

    let missing: Vec<String> = required
        .into_iter()
        .filter(|r| !active_effective_restrictions.contains(r))
        .collect();

    if missing.is_empty() {
        RoleActivationStatus::Enabled
    } else {
        RoleActivationStatus::DisabledPendingReview {
            missing_restrictions: missing,
        }
    }
}

/// Evaluates real-time dynamic permission intersection (O7b / V8) for a write action.
#[must_use]
pub fn evaluate_effective_write_allowed(
    parent_allows_write: bool,
    parent_mode: InteractionMode,
    role: &AgentRolePolicy,
    tool_name: &str,
    org_policy_allows: bool,
) -> bool {
    if !parent_allows_write || !org_policy_allows {
        return false;
    }
    if parent_mode == InteractionMode::Plan || role.read_only {
        return false;
    }
    if role
        .disallowed_tools
        .iter()
        .any(|t| t.eq_ignore_ascii_case(tool_name))
    {
        return false;
    }
    if !role.allowed_tools.is_empty()
        && !role
            .allowed_tools
            .iter()
            .any(|t| t.eq_ignore_ascii_case(tool_name))
    {
        return false;
    }
    true
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use chrono::Utc;
    use vellux_core::MigrationAssetRecord;

    use super::*;

    fn sample_role() -> AgentRolePolicy {
        AgentRolePolicy {
            name: "deployer".to_string(),
            allowed_tools: vec!["Write".to_string()],
            disallowed_tools: Vec::new(),
            read_only: false,
            required_restrictions: vec!["hook:deny-prod-push".to_string()],
        }
    }

    #[test]
    fn role_stays_disabled_until_required_restriction_is_actually_active() {
        let role = sample_role();
        let mut active = BTreeSet::new();
        assert!(matches!(
            check_role_activation(&role, &active, None),
            RoleActivationStatus::DisabledPendingReview { .. }
        ));

        active.insert("hook:deny-prod-push".to_string());
        assert_eq!(
            check_role_activation(&role, &active, None),
            RoleActivationStatus::Enabled
        );

        let mut assets = BTreeMap::new();
        assets.insert(
            "deployer".to_string(),
            MigrationAssetRecord {
                asset_id: "deployer".to_string(),
                asset_kind: "agent".to_string(),
                source_hash: "s1".to_string(),
                preview_target_hash: None,
                applied_hash: Some("a1".to_string()),
                required_restrictions: vec!["hook:deny-prod-push".to_string()],
                state: AssetMigrationState::DisabledPendingReview,
                reason: Some("conflict".to_string()),
            },
        );
        let batch = MigrationBatchRecord {
            batch_id: "b1".to_string(),
            created_at: Utc::now(),
            assets,
        };
        assert!(matches!(
            check_role_activation(&role, &active, Some(&batch)),
            RoleActivationStatus::DisabledPendingReview { .. }
        ));
    }

    #[test]
    fn parent_permission_revocation_blocks_subagent_writes_dynamically() {
        let role = sample_role();
        assert!(evaluate_effective_write_allowed(
            true,
            InteractionMode::Default,
            &role,
            "Write",
            true
        ));
        assert!(!evaluate_effective_write_allowed(
            false,
            InteractionMode::Default,
            &role,
            "Write",
            true
        ));
    }
}
