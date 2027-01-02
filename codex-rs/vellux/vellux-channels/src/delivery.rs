use std::collections::BTreeMap;
use std::collections::HashSet;

use chrono::DateTime;
use chrono::Utc;
use serde::Deserialize;
use serde::Serialize;
use vellux_core::ChannelBindingEpoch;

/// Client-side external message lifecycle.
///
/// Explicitly separates queue dispatch (`Dispatching`) from actual model-request acceptance
/// (`DeliveredToModel`) so cancelling or Hook-blocking before the first model call never
/// falsely reports delivery.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum DeliveryState {
    Received,
    Validated,
    Enqueued,
    QueueRejected { reason: String },
    PausedByInterrupt,
    Expired,
    DequeueRevalidated,
    DroppedStale { reason: String },
    Dispatching { turn_id: String },
    DeliveredToModel { turn_id: String },
    DeliveryFailed { reason: String },
    DeliveryUncertain { detail: String },
}

/// Client-side delivery record.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct DeliveryRecord {
    pub delivery_id: String,
    pub source_server: String,
    pub raw_message_id: Option<String>,
    pub binding_epoch: Option<ChannelBindingEpoch>,
    pub linked_turn_id: Option<String>,
    pub state: DeliveryState,
    pub updated_at: DateTime<Utc>,
}

/// Tracks external delivery states and deduplicates duplicate dispatches (e.g., on queue-delete failure
/// or manual/auto consumption race).
#[derive(Debug, Default)]
pub struct DeliveryTracker {
    records: BTreeMap<String, DeliveryRecord>,
    dispatched_ids: HashSet<String>,
    seen_server_msg_ids: BTreeMap<(String, String), String>,
}

impl DeliveryTracker {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Deduplicates by `(server_name, raw_message_id)` when `raw_message_id` is present.
    /// If an unconsumed reservation from a strictly older binding epoch still holds the key,
    /// the newer epoch atomically supersedes it so rebind redelivery does not drop messages.
    pub fn register_enqueued(
        &mut self,
        delivery_id: impl Into<String>,
        source_server: impl Into<String>,
        raw_message_id: Option<String>,
        binding_epoch: Option<ChannelBindingEpoch>,
    ) -> bool {
        let delivery_id = delivery_id.into();
        let source_server = source_server.into();
        if let Some(ref msg_id) = raw_message_id {
            let key = (source_server.clone(), msg_id.clone());
            if let Some(existing_id) = self.seen_server_msg_ids.get(&key).cloned() {
                let can_supersede = self.records.get(&existing_id).is_some_and(|rec| {
                    let unconsumed = matches!(
                        rec.state,
                        DeliveryState::Enqueued
                            | DeliveryState::PausedByInterrupt
                            | DeliveryState::DequeueRevalidated
                    );
                    let strictly_newer_epoch = match (&rec.binding_epoch, &binding_epoch) {
                        (Some(old_ep), Some(new_ep)) => new_ep.binding_epoch > old_ep.binding_epoch,
                        _ => false,
                    };
                    unconsumed && strictly_newer_epoch
                });
                if !can_supersede {
                    return false;
                }
                if let Some(old_rec) = self.records.get_mut(&existing_id) {
                    old_rec.state = DeliveryState::DroppedStale {
                        reason: "superseded by newer binding epoch redelivery".to_string(),
                    };
                    old_rec.updated_at = Utc::now();
                }
            }
            self.seen_server_msg_ids.insert(key, delivery_id.clone());
        }
        self.records.insert(
            delivery_id.clone(),
            DeliveryRecord {
                delivery_id,
                source_server,
                raw_message_id,
                binding_epoch,
                linked_turn_id: None,
                state: DeliveryState::Enqueued,
                updated_at: Utc::now(),
            },
        );
        true
    }

    /// Marks an enqueued channel delivery as recorded/consumed into a turn so subsequent
    /// rebinds will never supersede or redeliver an already-consumed message.
    pub fn mark_recorded_in_turn(&mut self, delivery_id: &str, turn_id: impl Into<String>) {
        if let Some(rec) = self.records.get_mut(delivery_id)
            && matches!(
                rec.state,
                DeliveryState::Enqueued
                    | DeliveryState::PausedByInterrupt
                    | DeliveryState::DequeueRevalidated
                    | DeliveryState::Dispatching { .. }
            )
        {
            let turn_id = turn_id.into();
            rec.linked_turn_id = Some(turn_id.clone());
            rec.state = DeliveryState::DeliveredToModel { turn_id };
            rec.updated_at = Utc::now();
        }
    }

    pub fn mark_dequeued(&mut self, delivery_id: &str) -> bool {
        if let Some(rec) = self.records.get_mut(delivery_id)
            && matches!(
                rec.state,
                DeliveryState::Enqueued | DeliveryState::PausedByInterrupt
            )
        {
            rec.state = DeliveryState::DequeueRevalidated;
            rec.updated_at = Utc::now();
            true
        } else {
            false
        }
    }

    pub fn mark_dropped_stale(&mut self, delivery_id: &str, reason: impl Into<String>) {
        if let Some(rec) = self.records.get_mut(delivery_id)
            && matches!(
                rec.state,
                DeliveryState::Enqueued
                    | DeliveryState::PausedByInterrupt
                    | DeliveryState::DequeueRevalidated
            )
        {
            rec.state = DeliveryState::DroppedStale {
                reason: reason.into(),
            };
            rec.updated_at = Utc::now();
        }
    }

    /// Marks an unconsumed delivery as dropped stale and releases its `(server, raw_message_id)`
    /// deduplication reservation so a rebound epoch can legitimately redeliver the message.
    /// Already-dispatched or delivered records are never released.
    pub fn release_stale_reservation(&mut self, delivery_id: &str, reason: impl Into<String>) {
        let release_key = self.records.get_mut(delivery_id).and_then(|rec| {
            if matches!(
                rec.state,
                DeliveryState::Enqueued
                    | DeliveryState::PausedByInterrupt
                    | DeliveryState::DequeueRevalidated
            ) {
                rec.state = DeliveryState::DroppedStale {
                    reason: reason.into(),
                };
                rec.updated_at = Utc::now();
                rec.raw_message_id
                    .as_ref()
                    .map(|msg_id| (rec.source_server.clone(), msg_id.clone()))
            } else {
                None
            }
        });
        if let Some(key) = release_key
            && self
                .seen_server_msg_ids
                .get(&key)
                .is_some_and(|owner| owner == delivery_id)
        {
            self.seen_server_msg_ids.remove(&key);
        }
    }

    /// Transitions into `Dispatching` exactly once per `delivery_id` (prevents double-start when
    /// queue deletion fails or manual and automatic consumers race).
    pub fn try_begin_dispatch(&mut self, delivery_id: &str, turn_id: impl Into<String>) -> bool {
        if !self.dispatched_ids.insert(delivery_id.to_string()) {
            return false;
        }
        let turn_id = turn_id.into();
        if let Some(rec) = self.records.get_mut(delivery_id) {
            rec.linked_turn_id = Some(turn_id.clone());
            rec.state = DeliveryState::Dispatching { turn_id };
            rec.updated_at = Utc::now();
            true
        } else {
            false
        }
    }

    /// Called ONLY when the first model request containing this notification is accepted.
    pub fn mark_delivered_to_model(&mut self, delivery_id: &str) -> bool {
        if let Some(rec) = self.records.get_mut(delivery_id)
            && let DeliveryState::Dispatching { ref turn_id } = rec.state
        {
            rec.state = DeliveryState::DeliveredToModel {
                turn_id: turn_id.clone(),
            };
            rec.updated_at = Utc::now();
            return true;
        }
        false
    }

    /// Called if cancelled, Hook-blocked, or failed before the model accepted the request.
    pub fn mark_delivery_failed(&mut self, delivery_id: &str, reason: impl Into<String>) {
        if let Some(rec) = self.records.get_mut(delivery_id)
            && matches!(
                rec.state,
                DeliveryState::Dispatching { .. } | DeliveryState::DequeueRevalidated
            )
        {
            rec.state = DeliveryState::DeliveryFailed {
                reason: reason.into(),
            };
            rec.updated_at = Utc::now();
        }
    }

    pub fn mark_delivery_uncertain(&mut self, delivery_id: &str, detail: impl Into<String>) {
        if let Some(rec) = self.records.get_mut(delivery_id)
            && matches!(rec.state, DeliveryState::Dispatching { .. })
        {
            rec.state = DeliveryState::DeliveryUncertain {
                detail: detail.into(),
            };
            rec.updated_at = Utc::now();
        }
    }

    pub fn mark_paused_by_interrupt(&mut self, delivery_id: &str) {
        if let Some(rec) = self.records.get_mut(delivery_id)
            && matches!(rec.state, DeliveryState::Enqueued)
        {
            rec.state = DeliveryState::PausedByInterrupt;
            rec.updated_at = Utc::now();
        }
    }

    #[must_use]
    pub fn get(&self, delivery_id: &str) -> Option<&DeliveryRecord> {
        self.records.get(delivery_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguishes_turn_dispatch_from_actual_model_delivery_and_prevents_double_dispatch() {
        let mut tracker = DeliveryTracker::new();
        assert!(tracker.register_enqueued("d1", "demo-channel", Some("m1".to_string()), None));
        // Duplicate message_id from same server rejected
        assert!(!tracker.register_enqueued("d2", "demo-channel", Some("m1".to_string()), None));

        assert!(tracker.mark_dequeued("d1"));
        assert!(tracker.try_begin_dispatch("d1", "turn-1"));
        // Second dispatch (e.g. queue delete failed / manual race) is blocked
        assert!(!tracker.try_begin_dispatch("d1", "turn-2"));

        assert!(matches!(
            tracker.get("d1").map(|r| &r.state),
            Some(DeliveryState::Dispatching { .. })
        ));
        // Cancelled before first model call -> DeliveryFailed, never DeliveredToModel
        tracker.mark_delivery_failed("d1", "cancelled before first model request");
        assert!(matches!(
            tracker.get("d1").map(|r| &r.state),
            Some(DeliveryState::DeliveryFailed { .. })
        ));
        assert!(!tracker.mark_delivered_to_model("d1"));
    }

    #[test]
    fn release_stale_reservation_allows_rebound_redelivery_but_preserves_delivered_dedup() {
        let mut tracker = DeliveryTracker::new();
        assert!(tracker.register_enqueued("d1", "demo", Some("m1".to_string()), None));
        // Stale unconsumed drop releases the dedup key so a rebound epoch can redeliver m1.
        tracker.release_stale_reservation("d1", "epoch expired");
        assert!(matches!(
            tracker.get("d1").map(|r| &r.state),
            Some(DeliveryState::DroppedStale { .. })
        ));
        assert!(tracker.register_enqueued("d2", "demo", Some("m1".to_string()), None));
        assert!(tracker.mark_dequeued("d2"));
        assert!(tracker.try_begin_dispatch("d2", "turn-1"));
        assert!(tracker.mark_delivered_to_model("d2"));
        // Calling release on an already-delivered record must NOT allow duplicate delivery.
        tracker.release_stale_reservation("d2", "late stale");
        assert!(!tracker.register_enqueued("d3", "demo", Some("m1".to_string()), None));
    }

    #[test]
    fn newer_epoch_redelivery_supersedes_unconsumed_stale_entry_without_losing_dedup() {
        let mut tracker = DeliveryTracker::new();
        let make_epoch = |binding_epoch| ChannelBindingEpoch {
            server_name: "demo".to_string(),
            session_instance_id: "inst-1".to_string(),
            thread_id: "t-1".to_string(),
            session_epoch: 1,
            binding_epoch,
        };
        let ep1 = make_epoch(1);
        let ep2 = make_epoch(2);
        assert!(tracker.register_enqueued("old-1", "demo", Some("m1".to_string()), Some(ep1)));
        // Newer epoch redelivers m1 BEFORE old-1 is dequeued: must succeed and supersede old-1.
        assert!(tracker.register_enqueued("new-2", "demo", Some("m1".to_string()), Some(ep2.clone())));
        // Late stale release of old-1 must NOT erase new-2's dedup reservation.
        tracker.release_stale_reservation("old-1", "expired");
        assert!(!tracker.register_enqueued("dup-3", "demo", Some("m1".to_string()), Some(ep2)));
        // Once new-2 is recorded in a turn, an even newer epoch cannot supersede it.
        tracker.mark_recorded_in_turn("new-2", "turn-1");
        let ep3 = make_epoch(3);
        assert!(!tracker.register_enqueued("dup-4", "demo", Some("m1".to_string()), Some(ep3)));
    }

    #[test]
    fn marks_delivered_only_after_model_acceptance() {
        let mut tracker = DeliveryTracker::new();
        assert!(tracker.register_enqueued("d1", "demo-channel", None, None));
        assert!(tracker.mark_dequeued("d1"));
        assert!(tracker.try_begin_dispatch("d1", "turn-9"));
        assert!(tracker.mark_delivered_to_model("d1"));
        assert_eq!(
            tracker.get("d1").map(|r| &r.state),
            Some(&DeliveryState::DeliveredToModel {
                turn_id: "turn-9".to_string()
            })
        );
    }
}
