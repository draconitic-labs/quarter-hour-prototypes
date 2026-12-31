use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bot_domain::{SourceSnapshot, SourceStatus, SourceValue};
use thiserror::Error;

use crate::MAX_ORDERED_EVENTS_PER_PROFILE;

#[derive(Debug)]
pub struct LatestSlot<T> {
    value: Mutex<Option<T>>,
    version: AtomicU64,
}

impl<T> Default for LatestSlot<T> {
    fn default() -> Self {
        Self {
            value: Mutex::new(None),
            version: AtomicU64::new(0),
        }
    }
}

impl<T: Clone> LatestSlot<T> {
    pub fn publish(&self, value: T) -> u64 {
        let mut retained = self
            .value
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *retained = Some(value);
        self.version
            .fetch_add(1, Ordering::Release)
            .saturating_add(1)
    }

    #[must_use]
    pub fn read(&self) -> Option<T> {
        self.value
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivateEvent {
    pub source_id: String,
    pub kind: String,
    pub identity: String,
    pub received_at_ns: u64,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("private event queue is full at capacity {capacity}")]
pub struct QueueOverflow {
    pub capacity: usize,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[error("ordered public event queue is full at capacity {capacity}")]
pub struct OrderedPublicQueueOverflow {
    pub capacity: usize,
}

#[derive(Debug)]
pub struct PrivateEventQueue {
    capacity: usize,
    events: VecDeque<PrivateEvent>,
}

impl PrivateEventQueue {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            events: VecDeque::new(),
        }
    }
    pub fn push(&mut self, event: PrivateEvent) -> Result<(), QueueOverflow> {
        if self.events.len() >= self.capacity {
            return Err(QueueOverflow {
                capacity: self.capacity,
            });
        }
        self.events.push_back(event);
        Ok(())
    }
    pub fn pop(&mut self) -> Option<PrivateEvent> {
        self.events.pop_front()
    }
    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

impl Default for PrivateEventQueue {
    fn default() -> Self {
        Self::new(256)
    }
}

#[derive(Debug, Default)]
pub struct SourceSupervisor {
    slots: BTreeMap<String, Arc<LatestSlot<SourceSnapshot>>>,
    dirty_latest: BTreeSet<String>,
    removed_latest: BTreeSet<String>,
    ordered_public_events: VecDeque<SourceSnapshot>,
    ordered_public_overflowed: bool,
    private_events: PrivateEventQueue,
    private_overflowed: bool,
}

impl SourceSupervisor {
    #[must_use]
    pub fn with_private_capacity(capacity: usize) -> Self {
        Self {
            slots: BTreeMap::new(),
            dirty_latest: BTreeSet::new(),
            removed_latest: BTreeSet::new(),
            ordered_public_events: VecDeque::with_capacity(MAX_ORDERED_EVENTS_PER_PROFILE),
            ordered_public_overflowed: false,
            private_events: PrivateEventQueue::new(capacity),
            private_overflowed: false,
        }
    }
    pub fn publish(&mut self, snapshot: SourceSnapshot) -> u64 {
        let source_id = snapshot.source_id.clone();
        self.removed_latest.remove(&source_id);
        let slot = self
            .slots
            .entry(source_id.clone())
            .or_insert_with(|| Arc::new(LatestSlot::default()))
            .clone();
        if let Some(previous) = slot.read() {
            let incoming_heartbeat = matches!(&snapshot.value, SourceValue::Heartbeat);
            let previous_heartbeat = matches!(&previous.value, SourceValue::Heartbeat);
            if incoming_heartbeat && !previous_heartbeat {
                // Transport liveness must not replace or refresh the latest
                // typed observation, but a non-ready transport status is a
                // causal source-epoch boundary. Preserve the typed value and
                // its data clocks/version while publishing only the changed
                // status so consumers can retire pre-outage feature history
                // immediately instead of differencing across a short outage.
                // Conversely, transport Ready cannot rehabilitate a typed value
                // retired by that boundary. Only a fresh typed observation may
                // establish the recovered source epoch.
                if snapshot.status == SourceStatus::Ready && previous.status != SourceStatus::Ready
                {
                    return slot.version();
                }
                if snapshot.status == previous.status {
                    return slot.version();
                }
                let mut status_projection = previous;
                status_projection.status = snapshot.status;
                let version = slot.publish(status_projection);
                self.dirty_latest.insert(source_id);
                return version;
            }
            let fresh_typed_recovery = !incoming_heartbeat
                && !previous_heartbeat
                && previous.status != SourceStatus::Ready
                && snapshot.status == SourceStatus::Ready
                && snapshot.received_at_ns > previous.received_at_ns;
            if !fresh_typed_recovery
                && !incoming_heartbeat
                && !previous_heartbeat
                && (snapshot.version < previous.version
                    || snapshot.received_at_ns < previous.received_at_ns)
            {
                // Only local receive order is causal. Provider event time is a
                // forecast feature and must not retroactively reorder ingress.
                return slot.version();
            }
        }
        let version = slot.publish(snapshot);
        self.dirty_latest.insert(source_id);
        version
    }
    pub fn publish_ordered(
        &mut self,
        snapshot: SourceSnapshot,
    ) -> Result<u64, OrderedPublicQueueOverflow> {
        let previous_slot_version = self
            .slot(&snapshot.source_id)
            .map_or(0, |slot| slot.version());
        let version = self.publish(snapshot.clone());
        if version == previous_slot_version {
            return Ok(version);
        }
        if self.ordered_public_events.len() >= MAX_ORDERED_EVENTS_PER_PROFILE {
            self.ordered_public_overflowed = true;
            return Err(OrderedPublicQueueOverflow {
                capacity: MAX_ORDERED_EVENTS_PER_PROFILE,
            });
        }
        self.ordered_public_events.push_back(snapshot);
        Ok(version)
    }
    #[must_use]
    pub fn slot(&self, source_id: &str) -> Option<Arc<LatestSlot<SourceSnapshot>>> {
        self.slots.get(source_id).cloned()
    }
    pub fn remove(&mut self, source_id: &str) -> Option<Arc<LatestSlot<SourceSnapshot>>> {
        self.dirty_latest.remove(source_id);
        self.ordered_public_events
            .retain(|snapshot| snapshot.source_id != source_id);
        let removed = self.slots.remove(source_id);
        if removed.is_some() {
            self.removed_latest.insert(source_id.to_owned());
        }
        removed
    }
    #[must_use]
    pub fn latest(&self) -> BTreeMap<String, SourceSnapshot> {
        self.slots
            .iter()
            .filter_map(|(id, slot)| slot.read().map(|value| (id.clone(), value)))
            .collect()
    }
    pub fn take_changed_latest(&mut self) -> BTreeMap<String, SourceSnapshot> {
        std::mem::take(&mut self.dirty_latest)
            .into_iter()
            .filter_map(|id| {
                self.slots
                    .get(&id)
                    .and_then(|slot| slot.read())
                    .map(|snapshot| (id, snapshot))
            })
            .collect()
    }
    pub fn take_removed_latest(&mut self) -> BTreeSet<String> {
        std::mem::take(&mut self.removed_latest)
    }
    pub fn push_private(&mut self, event: PrivateEvent) -> Result<(), QueueOverflow> {
        match self.private_events.push(event) {
            Ok(()) => Ok(()),
            Err(error) => {
                self.private_overflowed = true;
                Err(error)
            }
        }
    }
    pub fn pop_private(&mut self) -> Option<PrivateEvent> {
        self.private_events.pop()
    }
    pub fn pop_ordered_public(&mut self) -> Option<SourceSnapshot> {
        self.ordered_public_events.pop_front()
    }
    #[must_use]
    pub fn ordered_public_len(&self) -> usize {
        self.ordered_public_events.len()
    }
    #[must_use]
    pub fn private_len(&self) -> usize {
        self.private_events.len()
    }

    #[must_use]
    pub fn take_private_overflow(&mut self) -> bool {
        std::mem::take(&mut self.private_overflowed)
    }

    #[must_use]
    pub fn take_ordered_public_overflow(&mut self) -> bool {
        std::mem::take(&mut self.ordered_public_overflowed)
    }
}

#[cfg(test)]
mod tests {
    use super::{PrivateEvent, SourceSupervisor};
    use bot_domain::{Asset, SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
    fn snapshot(version: u64, price: f64) -> SourceSnapshot {
        SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: version * 1_000_000,
            version,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price,
                bid: None,
                ask: None,
                signed_flow: 0.0,
            },
        }
    }
    #[test]
    fn latest_slot_coalesces_public_state_but_private_queue_is_bounded() {
        let mut supervisor = SourceSupervisor::with_private_capacity(1);
        supervisor.publish(snapshot(1, 100.0));
        supervisor.publish(snapshot(2, 101.0));
        assert_eq!(supervisor.latest()["coinbase-spot"].version, 2);
        supervisor
            .push_private(PrivateEvent {
                source_id: "kalshi-private-account".to_owned(),
                kind: "fill".to_owned(),
                identity: "a".to_owned(),
                received_at_ns: 1,
            })
            .unwrap();
        assert!(
            supervisor
                .push_private(PrivateEvent {
                    source_id: "kalshi-private-account".to_owned(),
                    kind: "fill".to_owned(),
                    identity: "b".to_owned(),
                    received_at_ns: 2
                })
                .is_err()
        );
    }

    #[test]
    fn typed_latest_slot_rejects_heartbeat_and_local_order_regression() {
        let mut supervisor = SourceSupervisor::default();
        let mut newest = snapshot(10, 101.0);
        newest.source_time_ms = Some(2_000);
        supervisor.publish(newest);

        supervisor.publish(SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: 11_000_000,
            version: 10,
            status: SourceStatus::Ready,
            value: SourceValue::Heartbeat,
        });
        assert_eq!(supervisor.latest()["coinbase-spot"].version, 10);
        assert!(matches!(
            &supervisor.latest()["coinbase-spot"].value,
            SourceValue::Spot { price: 101.0, .. }
        ));

        let mut late_old_event = snapshot(9, 99.0);
        late_old_event.source_time_ms = Some(1_999);
        supervisor.publish(late_old_event);
        let retained = supervisor.latest()["coinbase-spot"].clone();
        assert_eq!(retained.version, 10);
        assert_eq!(retained.source_time_ms, Some(2_000));
        assert!(matches!(
            &retained.value,
            SourceValue::Spot { price: 101.0, .. }
        ));

        let mut causally_new_late_event = snapshot(11, 102.0);
        causally_new_late_event.source_time_ms = Some(1_999);
        supervisor.publish(causally_new_late_event);
        let retained = supervisor.latest()["coinbase-spot"].clone();
        assert_eq!(retained.version, 11);
        assert_eq!(retained.source_time_ms, Some(1_999));
        assert!(matches!(
            &retained.value,
            SourceValue::Spot { price: 102.0, .. }
        ));
    }

    #[test]
    fn typed_source_status_change_preserves_data_clocks_and_marks_latest_dirty() {
        let mut supervisor = SourceSupervisor::default();
        let mut typed = snapshot(10, 101.0);
        typed.source_time_ms = Some(2_000);
        supervisor.publish(typed);
        let _ = supervisor.take_changed_latest();

        supervisor.publish(SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: 11_000_000,
            version: 11,
            status: SourceStatus::Faulted,
            value: SourceValue::Heartbeat,
        });

        let retained = supervisor.latest()["coinbase-spot"].clone();
        assert_eq!(retained.status, SourceStatus::Faulted);
        assert_eq!(retained.version, 10);
        assert_eq!(retained.source_time_ms, Some(2_000));
        assert_eq!(retained.received_at_ns, 10_000_000);
        assert!(matches!(
            &retained.value,
            SourceValue::Spot { price: 101.0, .. }
        ));
        let changed = supervisor.take_changed_latest();
        assert_eq!(changed["coinbase-spot"], retained);

        supervisor.publish(SourceSnapshot {
            source_id: "coinbase-spot".to_owned(),
            asset: Asset::Btc,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: 12_000_000,
            version: 12,
            status: SourceStatus::Ready,
            value: SourceValue::Heartbeat,
        });
        assert_eq!(
            supervisor.latest()["coinbase-spot"].status,
            SourceStatus::Faulted
        );
        assert!(supervisor.take_changed_latest().is_empty());

        let mut recovered = snapshot(1, 102.0);
        recovered.received_at_ns = 13_000_000;
        supervisor.publish(recovered);
        assert_eq!(
            supervisor.latest()["coinbase-spot"].status,
            SourceStatus::Ready
        );
        assert_eq!(supervisor.latest()["coinbase-spot"].version, 1);
    }

    #[test]
    fn removed_source_is_absent_from_the_latest_snapshot_merge() {
        let mut supervisor = SourceSupervisor::default();
        supervisor.publish(snapshot(1, 100.0));
        assert!(supervisor.latest().contains_key("coinbase-spot"));
        assert!(supervisor.remove("coinbase-spot").is_some());
        assert!(!supervisor.latest().contains_key("coinbase-spot"));
    }

    #[test]
    fn ordered_public_trade_events_survive_latest_coalescing_and_overflow_latches() {
        let mut supervisor = SourceSupervisor::with_private_capacity(1);
        supervisor.publish_ordered(snapshot(1, 100.0)).unwrap();
        supervisor.publish_ordered(snapshot(2, 101.0)).unwrap();

        assert_eq!(supervisor.latest()["coinbase-spot"].version, 2);
        assert_eq!(supervisor.ordered_public_len(), 2);
        assert_eq!(supervisor.pop_ordered_public().unwrap().version, 1);
        assert_eq!(supervisor.pop_ordered_public().unwrap().version, 2);
        assert!(supervisor.pop_ordered_public().is_none());

        for version in 3..=(crate::MAX_ORDERED_EVENTS_PER_PROFILE as u64 + 2) {
            supervisor
                .publish_ordered(snapshot(version, 100.0 + version as f64))
                .unwrap();
        }
        assert!(
            supervisor
                .publish_ordered(snapshot(
                    crate::MAX_ORDERED_EVENTS_PER_PROFILE as u64 + 3,
                    200.0,
                ))
                .is_err()
        );
        assert!(supervisor.take_ordered_public_overflow());
        assert!(!supervisor.take_ordered_public_overflow());
    }
}
