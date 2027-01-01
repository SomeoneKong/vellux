use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

use chrono::DateTime;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use vellux_core::InputProvenance;
use vellux_core::atomic_write_bytes;
use vellux_core::normalize_path_for_hash;
use vellux_core::sha256_hex;

pub const DEFAULT_SINGLE_TOOL_INLINE_BYTES: usize = 16 * 1024;
pub const DEFAULT_BATCH_AGGREGATE_BYTES: usize = 48 * 1024;
pub const DEFAULT_PREVIEW_BYTES: usize = 2 * 1024;

#[derive(Debug, Error)]
pub enum PersistedOutputError {
    #[error("persisted output `{0}` not found or expired")]
    NotFound(String),
    #[error("access denied to persisted output `{ref_id}`: {reason}")]
    AccessDenied { ref_id: String, reason: String },
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

/// Access-controlled metadata record for a spilled `<persisted-output>` artifact.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct PersistedOutputRef {
    pub ref_id: String,
    pub tool_name: String,
    pub origin_resource: String,
    pub worktree_root: PathBuf,
    pub owner_attempt_id: String,
    pub provenance: InputProvenance,
    pub disk_path: PathBuf,
    pub total_bytes: usize,
    pub content_hash: String,
    pub created_at: DateTime<Utc>,
    pub revoked: bool,
}

impl PersistedOutputRef {
    #[must_use]
    pub fn render_xml_stub(&self, preview: &str) -> String {
        format!(
            "<persisted-output>\n  <ref-id>{}</ref-id>\n  <tool>{}</tool>\n  <bytes>{}</bytes>\n  <hint>Output truncated. Full content is available in slices via ReadPersistedOutput(ref_id=\"{}\", offset=0, max_bytes=16384).</hint>\n  <preview>\n{}\n  </preview>\n</persisted-output>",
            self.ref_id, self.tool_name, self.total_bytes, self.ref_id, preview
        )
    }
}

/// Manages `<persisted-output>` storage, single-tool & aggregate batch budgets, and
/// permission-checked paginated read-back (preventing bypass via raw file reads after revocation).
#[derive(Debug, Clone)]
pub struct PersistedOutputStore {
    spill_dir: PathBuf,
    single_inline_limit: usize,
    batch_aggregate_limit: usize,
    preview_bytes: usize,
    refs: BTreeMap<String, PersistedOutputRef>,
}

impl PersistedOutputStore {
    #[must_use]
    pub fn new(spill_dir: PathBuf) -> Self {
        Self {
            spill_dir,
            single_inline_limit: DEFAULT_SINGLE_TOOL_INLINE_BYTES,
            batch_aggregate_limit: DEFAULT_BATCH_AGGREGATE_BYTES,
            preview_bytes: DEFAULT_PREVIEW_BYTES,
            refs: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_limits(mut self, single_inline_limit: usize, batch_aggregate_limit: usize) -> Self {
        self.single_inline_limit = single_inline_limit;
        self.batch_aggregate_limit = batch_aggregate_limit;
        self
    }

    /// Processes a batch of parallel tool outputs against both individual and aggregate budgets.
    /// Returns the model-visible string for each item (inline or `<persisted-output>` stub).
    #[allow(clippy::too_many_arguments)]
    pub fn apply_batch_budget(
        &mut self,
        worktree_root: &Path,
        owner_attempt_id: &str,
        provenance: &InputProvenance,
        batch_outputs: Vec<(String, String, String)>, // (tool_name, origin_resource, raw_output)
    ) -> Vec<String> {
        let mut visible: Vec<Option<String>> = vec![None; batch_outputs.len()];
        let mut remaining_inline: Vec<(usize, usize)> = Vec::new();
        let mut total_inline = 0usize;

        // Pass 1: spill any individual output exceeding single_inline_limit
        for (idx, (tool, origin, raw)) in batch_outputs.iter().enumerate() {
            if raw.len() > self.single_inline_limit {
                visible[idx] = Some(self.spill_or_truncate(
                    tool,
                    origin,
                    raw,
                    worktree_root,
                    owner_attempt_id,
                    provenance,
                ));
            } else {
                total_inline += raw.len();
                remaining_inline.push((idx, raw.len()));
            }
        }

        // Pass 2: if aggregate batch total still exceeds batch_aggregate_limit, spill largest first
        if total_inline > self.batch_aggregate_limit {
            remaining_inline.sort_by_key(|a| std::cmp::Reverse(a.1));
            for (idx, len) in remaining_inline {
                if total_inline <= self.batch_aggregate_limit {
                    break;
                }
                let (tool, origin, raw) = &batch_outputs[idx];
                visible[idx] = Some(self.spill_or_truncate(
                    tool,
                    origin,
                    raw,
                    worktree_root,
                    owner_attempt_id,
                    provenance,
                ));
                total_inline = total_inline.saturating_sub(len);
            }
        }

        batch_outputs
            .into_iter()
            .enumerate()
            .map(|(idx, (_, _, raw))| visible[idx].take().unwrap_or(raw))
            .collect()
    }

    fn spill_or_truncate(
        &mut self,
        tool_name: &str,
        origin_resource: &str,
        raw: &str,
        worktree_root: &Path,
        owner_attempt_id: &str,
        provenance: &InputProvenance,
    ) -> String {
        let preview_end = raw.floor_char_boundary(raw.len().min(self.preview_bytes));
        let preview = &raw[..preview_end];
        let hash = sha256_hex(raw.as_bytes());
        let ref_id = format!("out-{}-{}", self.refs.len() + 1, &hash[..12]);
        let disk_path = self.spill_dir.join(format!("{ref_id}.txt"));

        if atomic_write_bytes(&disk_path, raw.as_bytes()).is_err() {
            return format!(
                "<persisted-output-unavailable bytes=\"{}\">\n{}\n[Full output could not be persisted]\n</persisted-output-unavailable>",
                raw.len(),
                preview
            );
        }

        let meta = PersistedOutputRef {
            ref_id: ref_id.clone(),
            tool_name: tool_name.to_string(),
            origin_resource: origin_resource.to_string(),
            worktree_root: worktree_root.to_path_buf(),
            owner_attempt_id: owner_attempt_id.to_string(),
            provenance: provenance.clone(),
            disk_path,
            total_bytes: raw.len(),
            content_hash: hash,
            created_at: Utc::now(),
            revoked: false,
        };
        let stub = meta.render_xml_stub(preview);
        self.refs.insert(ref_id, meta);
        stub
    }

    /// Reads a paginated slice of a persisted output ONLY after re-verifying worktree ownership,
    /// non-revocation, and caller-provided current origin read permission (`origin_still_readable`).
    pub fn read_paginated<F>(
        &self,
        ref_id: &str,
        caller_worktree: &Path,
        offset: usize,
        max_bytes: usize,
        origin_still_readable: F,
    ) -> Result<String, PersistedOutputError>
    where
        F: FnOnce(&str) -> bool,
    {
        let meta = self
            .refs
            .get(ref_id)
            .ok_or_else(|| PersistedOutputError::NotFound(ref_id.to_string()))?;
        if meta.revoked {
            return Err(PersistedOutputError::AccessDenied {
                ref_id: ref_id.to_string(),
                reason: "output reference was revoked".to_string(),
            });
        }
        if normalize_path_for_hash(&meta.worktree_root) != normalize_path_for_hash(caller_worktree)
        {
            return Err(PersistedOutputError::AccessDenied {
                ref_id: ref_id.to_string(),
                reason: "worktree mismatch".to_string(),
            });
        }
        if !origin_still_readable(&meta.origin_resource) {
            return Err(PersistedOutputError::AccessDenied {
                ref_id: ref_id.to_string(),
                reason: format!("original resource `{}` is no longer readable", meta.origin_resource),
            });
        }
        let content = fs::read_to_string(&meta.disk_path)?;
        let start = content.floor_char_boundary(offset.min(content.len()));
        let end = content.floor_char_boundary(start.saturating_add(max_bytes).min(content.len()));
        Ok(content[start..end].to_string())
    }

    pub fn revoke_all(&mut self) {
        for r in self.refs.values_mut() {
            r.revoked = true;
        }
    }

    #[must_use]
    pub fn ref_count(&self) -> usize {
        self.refs.len()
    }
}

/// Explicit-window `microcompact` planner.
/// Never mutates a committed WS v2 prefix while retaining old `previous_response_id`; instead
/// creates a new explicit window boundary only when savings justify the full-context resend cost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MicrocompactDecision {
    pub should_switch_window: bool,
    pub new_window_generation: u64,
    pub clear_previous_response_id: bool,
    pub invalidate_read_visibility: bool,
    pub estimated_saved_tokens: usize,
}

#[derive(Debug, Clone)]
pub struct MicrocompactPlanner {
    pub window_generation: u64,
    pub min_savings_tokens: usize,
    pub retain_recent_turns: usize,
}

impl Default for MicrocompactPlanner {
    fn default() -> Self {
        Self {
            window_generation: 1,
            min_savings_tokens: 4_000,
            retain_recent_turns: 4,
        }
    }
}

impl MicrocompactPlanner {
    pub fn evaluate(&mut self, foldable_old_tool_tokens: usize) -> MicrocompactDecision {
        if foldable_old_tool_tokens < self.min_savings_tokens {
            return MicrocompactDecision {
                should_switch_window: false,
                new_window_generation: self.window_generation,
                clear_previous_response_id: false,
                invalidate_read_visibility: false,
                estimated_saved_tokens: 0,
            };
        }
        self.window_generation += 1;
        MicrocompactDecision {
            should_switch_window: true,
            new_window_generation: self.window_generation,
            clear_previous_response_id: true,
            invalidate_read_visibility: true,
            estimated_saved_tokens: foldable_old_tool_tokens,
        }
    }
}

/// `/context` token breakdown diagnostic distinguishing measured vs estimated values.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ContextBreakdown {
    pub model_window_tokens: u64,
    pub measured_last_prompt_tokens: Option<u64>,
    pub estimated_system_prompt_tokens: u64,
    pub estimated_rules_tokens: u64,
    pub estimated_mcp_tools_tokens: u64,
    pub estimated_memory_tokens: u64,
    pub estimated_conversation_tokens: u64,
    pub window_generation: u64,
}

impl ContextBreakdown {
    #[must_use]
    pub fn estimated_total_tokens(&self) -> u64 {
        self.estimated_system_prompt_tokens
            + self.estimated_rules_tokens
            + self.estimated_mcp_tools_tokens
            + self.estimated_memory_tokens
            + self.estimated_conversation_tokens
    }

    #[must_use]
    pub fn remaining_tokens(&self) -> u64 {
        let used = self
            .measured_last_prompt_tokens
            .unwrap_or_else(|| self.estimated_total_tokens());
        self.model_window_tokens.saturating_sub(used)
    }

    #[must_use]
    pub fn render_table(&self) -> String {
        let basis = match self.measured_last_prompt_tokens {
            Some(m) => format!("measured_last_prompt={m} tokens"),
            None => format!("estimated_total={} tokens", self.estimated_total_tokens()),
        };
        format!(
            "Context Window (gen={}, max={} tokens, {})\n  - System Prompt (est): {}\n  - Rules (est):         {}\n  - MCP Tools (est):     {}\n  - .memory/ (est):      {}\n  - Conversation (est):  {}\n  - Remaining:           {}",
            self.window_generation,
            self.model_window_tokens,
            basis,
            self.estimated_system_prompt_tokens,
            self.estimated_rules_tokens,
            self.estimated_mcp_tools_tokens,
            self.estimated_memory_tokens,
            self.estimated_conversation_tokens,
            self.remaining_tokens(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_batch_budget_spills_largest_and_enforces_origin_permission_on_readback()
    -> Result<(), Box<dyn std::error::Error>> {
        let spill = tempfile::tempdir()?;
        let wt = tempfile::tempdir()?;
        let other_wt = tempfile::tempdir()?;
        let mut store = PersistedOutputStore::new(spill.path().to_path_buf()).with_limits(500, 600);

        let batch = vec![
            ("Grep".to_string(), "src/a.rs".to_string(), "x".repeat(350)),
            ("Grep".to_string(), "secrets/.env".to_string(), "y".repeat(400)),
        ];
        let results = store.apply_batch_budget(
            wt.path(),
            "att-1",
            &InputProvenance::InteractiveUser,
            batch,
        );
        // Aggregate 750 > 600 -> largest item (400B) spilled to <persisted-output>
        assert_eq!(results[0].len(), 350);
        assert!(results[1].contains("<persisted-output>"));
        assert_eq!(store.ref_count(), 1);

        let ref_id = store.refs.keys().next().expect("ref").clone();
        // Readable when worktree matches and original resource permission still granted
        let ok = store.read_paginated(&ref_id, wt.path(), 0, 100, |_| true)?;
        assert_eq!(ok.len(), 100);

        // Blocked after original resource permission revoked!
        assert!(matches!(
            store.read_paginated(&ref_id, wt.path(), 0, 100, |_| false),
            Err(PersistedOutputError::AccessDenied { .. })
        ));
        // Blocked from a different worktree!
        assert!(matches!(
            store.read_paginated(&ref_id, other_wt.path(), 0, 100, |_| true),
            Err(PersistedOutputError::AccessDenied { .. })
        ));
        Ok(())
    }

    #[test]
    fn microcompact_switches_window_only_above_threshold_and_clears_previous_response_id() {
        let mut planner = MicrocompactPlanner::default();
        let skip = planner.evaluate(1_000);
        assert!(!skip.should_switch_window);
        assert_eq!(skip.new_window_generation, 1);

        let switch = planner.evaluate(12_000);
        assert!(switch.should_switch_window);
        assert_eq!(switch.new_window_generation, 2);
        assert!(switch.clear_previous_response_id);
        assert!(switch.invalidate_read_visibility);
    }
}
