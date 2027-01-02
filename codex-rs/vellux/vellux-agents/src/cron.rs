use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use chrono::DateTime;
use chrono::Datelike;
use chrono::FixedOffset;
use chrono::Timelike;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use vellux_core::RecoveryError;
use vellux_core::RecoveryStore;
use vellux_core::normalize_path_for_hash;
use vellux_memory::OsFileLockGuard;

pub const SCHEDULED_TASKS_FILENAME: &str = "scheduled_tasks.json";

#[derive(Debug, Error)]
pub enum CronError {
    #[error("invalid 5-field cron expression `{expr}`: {reason}")]
    InvalidExpression { expr: String, reason: String },
    #[error("cron job `{0}` not found")]
    NotFound(String),
    #[error("I/O error accessing cron lock: {0}")]
    Io(#[from] std::io::Error),
    #[error("recovery store error: {0}")]
    Recovery(#[from] RecoveryError),
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CronJobStatus {
    Active,
    PausedByFailure,
    PausedUntrustedOrMissingWorktree,
    MissedPendingConfirmation,
    Completed,
    Deleted,
}

/// Persisted Cron job definition + occurrence claim ledger (S10).
/// Separating definition from `last_claimed_epoch_min` ensures multiple sessions sharing the same
/// worktree claim each occurrence at most once under the worktree OS lock.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct CronJob {
    pub job_id: String,
    pub expression: String,
    pub prompt: String,
    pub recurring: bool,
    pub durable: bool,
    pub worktree_root: PathBuf,
    /// Fixed UTC offset captured at job creation (seconds east of UTC).
    pub timezone_offset_secs: i32,
    pub status: CronJobStatus,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    /// Minute-granularity timestamp (`unix_secs / 60`) of the last claimed occurrence.
    pub last_claimed_minute: Option<i64>,
    pub consecutive_failures: u32,
    /// Owning session identifier for non-durable session-scoped jobs (`durable = false`).
    /// Prevents a later session in the same worktree from claiming another session's
    /// non-durable job.
    #[serde(default)]
    pub owner_session_id: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ScheduledTasksFile {
    pub jobs: BTreeMap<String, CronJob>,
}

/// One claimed due occurrence ready to submit to the root admission controller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedCronOccurrence {
    pub job_id: String,
    pub occurrence_minute: i64,
    pub prompt: String,
    pub coalesced_missed_count: usize,
}

/// Evaluates whether a standard 5-field cron expression (`min hour dom month dow`) matches `dt`.
pub fn matches_cron_expression(expr: &str, dt: DateTime<FixedOffset>) -> Result<bool, CronError> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(CronError::InvalidExpression {
            expr: expr.to_string(),
            reason: format!("expected 5 fields, got {}", fields.len()),
        });
    }
    let min_ok = match_field(fields[0], dt.minute(), 0, 59, expr)?;
    let hour_ok = match_field(fields[1], dt.hour(), 0, 23, expr)?;
    let dom_ok = match_field(fields[2], dt.day(), 1, 31, expr)?;
    let month_ok = match_field(fields[3], dt.month(), 1, 12, expr)?;
    let dow_val = dt.weekday().num_days_from_sunday();
    let dow_ok = match_field(fields[4], dow_val, 0, 6, expr)?;
    Ok(min_ok && hour_ok && dom_ok && month_ok && dow_ok)
}

/// Strictly validates all 5 fields and every comma-separated item of a cron expression.
pub fn validate_cron_expression(expr: &str) -> Result<(), CronError> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(CronError::InvalidExpression {
            expr: expr.to_string(),
            reason: format!("expected 5 whitespace-separated fields, got {}", fields.len()),
        });
    }
    let _ = match_field(fields[0], 0, 0, 59, expr)?;
    let _ = match_field(fields[1], 0, 0, 23, expr)?;
    let _ = match_field(fields[2], 1, 1, 31, expr)?;
    let _ = match_field(fields[3], 1, 1, 12, expr)?;
    let _ = match_field(fields[4], 0, 0, 6, expr)?;
    Ok(())
}

fn match_field(field: &str, value: u32, min: u32, max: u32, expr: &str) -> Result<bool, CronError> {
    let mut matched = false;
    for part in field.split(',') {
        if part.is_empty() {
            return Err(CronError::InvalidExpression {
                expr: expr.to_string(),
                reason: format!("empty item in field `{field}`"),
            });
        }
        let (range_part, step) = match part.split_once('/') {
            Some((r, s)) => {
                let step_val: u32 = s.parse().map_err(|_| CronError::InvalidExpression {
                    expr: expr.to_string(),
                    reason: format!("invalid step `{s}`"),
                })?;
                if step_val == 0 {
                    return Err(CronError::InvalidExpression {
                        expr: expr.to_string(),
                        reason: "step cannot be 0".to_string(),
                    });
                }
                (r, step_val)
            }
            None => (part, 1),
        };
        if range_part == "*" {
            if value >= min && value <= max && (value - min).is_multiple_of(step) {
                matched = true;
            }
            continue;
        }
        if let Some((a, b)) = range_part.split_once('-') {
            let a_val: u32 = a.parse().map_err(|_| CronError::InvalidExpression {
                expr: expr.to_string(),
                reason: format!("invalid range start `{a}`"),
            })?;
            let b_val: u32 = b.parse().map_err(|_| CronError::InvalidExpression {
                expr: expr.to_string(),
                reason: format!("invalid range end `{b}`"),
            })?;
            let max_allowed = if max == 6 { 7 } else { max };
            if a_val < min || a_val > max_allowed || b_val < min || b_val > max_allowed || a_val > b_val {
                return Err(CronError::InvalidExpression {
                    expr: expr.to_string(),
                    reason: format!("range `{range_part}` out of bounds ({min}..={max})"),
                });
            }
            let matches_val = |v: u32| v >= a_val && v <= b_val && (v - a_val).is_multiple_of(step);
            if matches_val(value) || (max == 6 && value == 0 && matches_val(7)) {
                matched = true;
            }
            continue;
        }
        let v: u32 = range_part.parse().map_err(|_| CronError::InvalidExpression {
            expr: expr.to_string(),
            reason: format!("invalid value `{range_part}`"),
        })?;
        let max_allowed = if max == 6 { 7 } else { max };
        if v < min || v > max_allowed {
            return Err(CronError::InvalidExpression {
                expr: expr.to_string(),
                reason: format!("value `{v}` out of bounds ({min}..={max})"),
            });
        }
        if part.contains('/') {
            // `v/step` means from `v` through `max` in increments of `step`.
            let normalized_start = if max == 6 && v == 7 { 0 } else { v };
            if value >= normalized_start
                && value <= max
                && (value - normalized_start).is_multiple_of(step)
            {
                matched = true;
            }
        } else {
            let normalized = if max == 6 && v == 7 { 0 } else { v };
            if normalized == value {
                matched = true;
            }
        }
    }
    Ok(matched)
}

/// Manages both session-scoped and durable per-worktree Cron jobs under OS file locking.
pub struct CronStore {
    worktree_root: PathBuf,
    runtime_dir: PathBuf,
}

impl CronStore {
    #[must_use]
    pub fn new(worktree_root: impl Into<PathBuf>, runtime_dir: impl Into<PathBuf>) -> Self {
        Self {
            worktree_root: worktree_root.into(),
            runtime_dir: runtime_dir.into(),
        }
    }

    fn file_path(&self) -> PathBuf {
        self.runtime_dir.join(SCHEDULED_TASKS_FILENAME)
    }

    fn lock_path(&self) -> PathBuf {
        self.runtime_dir.join("cron.lock")
    }

    pub fn create_job(&self, job: CronJob) -> Result<CronJob, CronError> {
        // Validate every field and comma item up front before persisting.
        validate_cron_expression(&job.expression)?;

        let _lock = OsFileLockGuard::acquire(&self.lock_path())?;
        let mut data: ScheduledTasksFile = RecoveryStore::load_or_default(&self.file_path())?;
        data.jobs.insert(job.job_id.clone(), job.clone());
        RecoveryStore::save_atomic(&self.file_path(), &data)?;
        Ok(job)
    }

    pub fn list_jobs(&self) -> Result<Vec<CronJob>, CronError> {
        self.list_jobs_for_session(None)
    }

    /// Lists jobs visible to `session_id`: all non-deleted durable jobs plus non-durable jobs
    /// owned by `session_id`. When `session_id` is `None`, returns all non-deleted jobs.
    pub fn list_jobs_for_session(&self, session_id: Option<&str>) -> Result<Vec<CronJob>, CronError> {
        let data: ScheduledTasksFile = RecoveryStore::load_or_default(&self.file_path())?;
        Ok(data
            .jobs
            .into_values()
            .filter(|j| {
                j.status != CronJobStatus::Deleted
                    && (j.durable
                        || match (session_id, j.owner_session_id.as_deref()) {
                            (None, _) => true,
                            (Some(cur), Some(owner)) => cur == owner,
                            (Some(_), None) => false,
                        })
            })
            .collect())
    }

    pub fn delete_job(&self, job_id: &str) -> Result<bool, CronError> {
        self.delete_job_for_session(job_id, None)
    }

    /// Deletes a job if it is durable or owned by `session_id`.
    pub fn delete_job_for_session(
        &self,
        job_id: &str,
        session_id: Option<&str>,
    ) -> Result<bool, CronError> {
        let _lock = OsFileLockGuard::acquire(&self.lock_path())?;
        let mut data: ScheduledTasksFile = RecoveryStore::load_or_default(&self.file_path())?;
        let Some(job) = data.jobs.get_mut(job_id) else {
            return Ok(false);
        };
        if !job.durable
            && let Some(cur) = session_id
            && job.owner_session_id.as_deref() != Some(cur)
        {
            return Ok(false);
        }
        job.status = CronJobStatus::Deleted;
        RecoveryStore::save_atomic(&self.file_path(), &data)?;
        Ok(true)
    }

    /// Returns `true` when at least one active durable job exists for `self.worktree_root`.
    pub fn has_active_durable_jobs(&self) -> Result<bool, CronError> {
        let data: ScheduledTasksFile = RecoveryStore::load_or_default(&self.file_path())?;
        let self_norm_wt = normalize_path_for_hash(&self.worktree_root);
        Ok(data.jobs.values().any(|job| {
            job.durable
                && job.status == CronJobStatus::Active
                && normalize_path_for_hash(&job.worktree_root) == self_norm_wt
        }))
    }

    /// Exclusively claims all currently due occurrences for `self.worktree_root` at `now`.
    /// Multiple concurrent sessions racing on the same worktree will claim each occurrence at most once.
    /// Missed recurring occurrences coalesce into 1; missed one-shot jobs (> 2 minutes late) mark
    /// `MissedPendingConfirmation` instead of firing silently.
    pub fn claim_due_occurrences(
        &self,
        now: DateTime<Utc>,
        repo_trusted: bool,
    ) -> Result<Vec<ClaimedCronOccurrence>, CronError> {
        self.claim_due_occurrences_for_session(now, repo_trusted, None, true)
    }

    /// Like `claim_due_occurrences`, while restricting non-durable jobs (`durable = false`)
    /// to their owning session and optionally disallowing durable claims (e.g. in ephemeral sessions).
    pub fn claim_due_occurrences_for_session(
        &self,
        now: DateTime<Utc>,
        repo_trusted: bool,
        session_id: Option<&str>,
        allow_durable: bool,
    ) -> Result<Vec<ClaimedCronOccurrence>, CronError> {
        self.claim_due_occurrences_for_session_if(
            now,
            repo_trusted,
            session_id,
            allow_durable,
            || false,
        )
    }

    /// Same as `claim_due_occurrences_for_session`, while re-checking `should_abort` after
    /// acquiring the exclusive OS file lock so a closing session never consumes one-shot jobs.
    pub fn claim_due_occurrences_for_session_if<F>(
        &self,
        now: DateTime<Utc>,
        repo_trusted: bool,
        session_id: Option<&str>,
        allow_durable: bool,
        should_abort: F,
    ) -> Result<Vec<ClaimedCronOccurrence>, CronError>
    where
        F: Fn() -> bool,
    {
        let _lock = OsFileLockGuard::acquire(&self.lock_path())?;
        if should_abort() {
            return Ok(Vec::new());
        }
        let mut data: ScheduledTasksFile = RecoveryStore::load_or_default(&self.file_path())?;
        let now_minute = now.timestamp().div_euclid(60);
        let self_norm_wt = normalize_path_for_hash(&self.worktree_root);
        let worktree_exists = Path::new(&self.worktree_root).is_dir();
        let mut claimed = Vec::new();
        let mut mutated = false;

        for job in data.jobs.values_mut() {
            if job.status != CronJobStatus::Active {
                continue;
            }
            if job.durable {
                if !allow_durable {
                    continue;
                }
            } else {
                match (job.owner_session_id.as_deref(), session_id) {
                    (Some(owner), Some(current)) if owner == current => {}
                    (None, None) => {}
                    _ => continue,
                }
            }
            if normalize_path_for_hash(&job.worktree_root) != self_norm_wt {
                continue;
            }
            if !repo_trusted || !worktree_exists {
                job.status = CronJobStatus::PausedUntrustedOrMissingWorktree;
                mutated = true;
                continue;
            }
            if job.expires_at.is_some_and(|exp| now >= exp) {
                job.status = CronJobStatus::Completed;
                mutated = true;
                continue;
            }
            if job.last_claimed_minute == Some(now_minute) {
                continue;
            }

            let offset = FixedOffset::east_opt(job.timezone_offset_secs)
                .unwrap_or_else(|| FixedOffset::east_opt(0).unwrap_or_else(|| unreachable!()));
            let local_now = now.with_timezone(&offset);
            let due_now = match matches_cron_expression(&job.expression, local_now) {
                Ok(due) => due,
                Err(_) => {
                    job.status = CronJobStatus::PausedUntrustedOrMissingWorktree;
                    mutated = true;
                    continue;
                }
            };

            if due_now {
                job.last_claimed_minute = Some(now_minute);
                if !job.recurring {
                    job.status = CronJobStatus::Completed;
                }
                claimed.push(ClaimedCronOccurrence {
                    job_id: job.job_id.clone(),
                    occurrence_minute: now_minute,
                    prompt: job.prompt.clone(),
                    coalesced_missed_count: 0,
                });
                mutated = true;
            } else if !job.recurring {
                // Check if a one-shot job missed an earlier minute since creation/last check
                let start_min = job
                    .last_claimed_minute
                    .unwrap_or_else(|| job.created_at.timestamp().div_euclid(60));
                let lookback_start = start_min.max(now_minute - 60);
                let mut missed = false;
                for m in (lookback_start + 1)..now_minute {
                    if let Some(ts) = DateTime::from_timestamp(m * 60, 0)
                        && matches_cron_expression(&job.expression, ts.with_timezone(&offset))
                            .unwrap_or(false)
                    {
                        missed = true;
                        break;
                    }
                }
                if missed {
                    job.status = CronJobStatus::MissedPendingConfirmation;
                    mutated = true;
                }
            }
        }

        if mutated {
            RecoveryStore::save_atomic(&self.file_path(), &data)?;
        }
        Ok(claimed)
    }

    /// Removes non-durable session-only jobs on session shutdown while preserving durable jobs.
    pub fn prune_session_jobs(&self) -> Result<usize, CronError> {
        let _lock = OsFileLockGuard::acquire(&self.lock_path())?;
        let mut data: ScheduledTasksFile = RecoveryStore::load_or_default(&self.file_path())?;
        let before = data.jobs.len();
        data.jobs.retain(|_, j| j.durable && j.status != CronJobStatus::Deleted);
        let removed = before.saturating_sub(data.jobs.len());
        if removed > 0 {
            RecoveryStore::save_atomic(&self.file_path(), &data)?;
        }
        Ok(removed)
    }

    /// Removes only non-durable jobs owned by `session_id`, preserving durable jobs and other
    /// live sessions' non-durable jobs.
    pub fn prune_session_jobs_for_session(&self, session_id: &str) -> Result<usize, CronError> {
        let _lock = OsFileLockGuard::acquire(&self.lock_path())?;
        let mut data: ScheduledTasksFile = RecoveryStore::load_or_default(&self.file_path())?;
        let before = data.jobs.len();
        data.jobs.retain(|_, j| {
            j.status != CronJobStatus::Deleted
                && (j.durable || j.owner_session_id.as_deref() != Some(session_id))
        });
        let removed = before.saturating_sub(data.jobs.len());
        if removed > 0 {
            RecoveryStore::save_atomic(&self.file_path(), &data)?;
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_cron_claims_occurrence_exclusively_across_sessions()
    -> Result<(), Box<dyn std::error::Error>> {
        let wt = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let store_a = CronStore::new(wt.path(), rt.path());
        let store_b = CronStore::new(wt.path(), rt.path());

        let now = DateTime::from_timestamp(1_760_000_100, 0).expect("ts"); // exact minute boundary 1760000100 = 29333335 * 60
        store_a.create_job(CronJob {
            job_id: "j1".to_string(),
            expression: "*/5 * * * *".to_string(),
            prompt: "check CI".to_string(),
            recurring: true,
            durable: true,
            worktree_root: wt.path().to_path_buf(),
            timezone_offset_secs: 0,
            status: CronJobStatus::Active,
            expires_at: None,
            created_at: now,
            last_claimed_minute: None,
            consecutive_failures: 0,
            owner_session_id: Some("sess-a".to_string()),
        })?;

        let claimed_a = store_a.claim_due_occurrences_for_session(now, true, Some("sess-a"), true)?;
        let claimed_b = store_b.claim_due_occurrences_for_session(now, true, Some("sess-b"), true)?;
        assert_eq!(claimed_a.len(), 1);
        assert!(claimed_b.is_empty());
        assert!(store_a.has_active_durable_jobs()?);

        // Non-durable job owned by sess-a must NOT be claimed by sess-b
        store_a.create_job(CronJob {
            job_id: "j-session".to_string(),
            expression: "*/5 * * * *".to_string(),
            prompt: "session-only".to_string(),
            recurring: true,
            durable: false,
            worktree_root: wt.path().to_path_buf(),
            timezone_offset_secs: 0,
            status: CronJobStatus::Active,
            expires_at: None,
            created_at: now,
            last_claimed_minute: None,
            consecutive_failures: 0,
            owner_session_id: Some("sess-a".to_string()),
        })?;
        // Non-durable job owned by sess-a must NOT be visible, deletable, or claimable by sess-b
        assert_eq!(store_b.list_jobs_for_session(Some("sess-b"))?.len(), 1);
        assert!(!store_b.delete_job_for_session("j-session", Some("sess-b"))?);
        assert_eq!(store_a.list_jobs_for_session(Some("sess-a"))?.len(), 2);
        assert!(store_b.claim_due_occurrences_for_session(now, true, Some("sess-b"), true)?.is_empty());
        assert_eq!(
            store_a.claim_due_occurrences_for_session(now, true, Some("sess-a"), true)?.len(),
            1
        );

        // Strict cron validation rejects trailing bad comma items and out-of-range values
        assert!(validate_cron_expression("15,x * * * *").is_err());
        assert!(validate_cron_expression("60 * * * *").is_err());
        assert!(validate_cron_expression("10-5 * * * *").is_err());
        assert!(validate_cron_expression("*/0 * * * *").is_err());
        assert!(validate_cron_expression("0,30 9-17 * * 1-5").is_ok());

        // Sunday alias (0 and 7) with ranges and steps (2026-01-04 09:00 UTC is a Sunday)
        let sunday = DateTime::parse_from_rfc3339("2026-01-04T09:00:00Z")?.fixed_offset();
        assert!(matches_cron_expression("0 9 * * 0-7/2", sunday)?);
        assert!(matches_cron_expression("0 9 * * 1-7/2", sunday)?);
        assert!(matches_cron_expression("0 9 * * 5-7", sunday)?);
        assert!(matches_cron_expression("0 9 * * 7", sunday)?);
        assert!(matches_cron_expression("0 9 * * 0", sunday)?);
        assert!(matches_cron_expression("0 9 * * 0,7", sunday)?);
        assert!(matches_cron_expression("0 9 * * 7/2", sunday)?);

        // Untrusted repo pauses durable job cleanly
        let later = DateTime::from_timestamp(1_760_000_400, 0).expect("later");
        assert!(store_a.claim_due_occurrences(later, false)?.is_empty());
        let jobs = store_a.list_jobs()?;
        let durable_job = jobs
            .iter()
            .find(|j| j.job_id == "j1")
            .expect("durable job j1 present");
        assert_eq!(durable_job.status, CronJobStatus::PausedUntrustedOrMissingWorktree);
        Ok(())
    }

    #[test]
    fn durable_cron_with_null_owner_claims_on_resume_and_respects_ephemeral_vs_untrusted()
    -> Result<(), Box<dyn std::error::Error>> {
        let wt = tempfile::tempdir()?;
        let rt = tempfile::tempdir()?;
        let store = CronStore::new(wt.path(), rt.path());

        let t0 = DateTime::from_timestamp(1_760_000_100, 0).expect("t0");
        store.create_job(CronJob {
            job_id: "j-legacy".to_string(),
            expression: "*/5 * * * *".to_string(),
            prompt: "ping".to_string(),
            recurring: true,
            durable: true,
            worktree_root: wt.path().to_path_buf(),
            timezone_offset_secs: -28_800,
            status: CronJobStatus::Active,
            expires_at: None,
            created_at: t0,
            last_claimed_minute: None,
            consecutive_failures: 0,
            owner_session_id: None,
        })?;

        // Ephemeral session (`allow_durable = false`) skips durable jobs without mutating status.
        assert!(
            store
                .claim_due_occurrences_for_session(t0, true, Some("ephemeral-sess"), false)?
                .is_empty()
        );
        assert_eq!(store.list_jobs()?[0].status, CronJobStatus::Active);

        // Resumed non-ephemeral session claims legacy durable job with `owner_session_id: None`.
        let claimed = store.claim_due_occurrences_for_session(t0, true, Some("resumed-sess"), true)?;
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].job_id, "j-legacy");

        // Untrusted non-ephemeral session transitions durable job to PausedUntrustedOrMissingWorktree.
        let t1 = DateTime::from_timestamp(1_760_000_400, 0).expect("t1");
        assert!(
            store
                .claim_due_occurrences_for_session(t1, false, Some("resumed-sess"), true)?
                .is_empty()
        );
        assert_eq!(
            store.list_jobs()?[0].status,
            CronJobStatus::PausedUntrustedOrMissingWorktree
        );
        Ok(())
    }
}
