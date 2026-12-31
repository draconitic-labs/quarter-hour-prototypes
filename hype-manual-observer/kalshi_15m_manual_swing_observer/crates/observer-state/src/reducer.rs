use observer_domain::{EventEnvelope, ExactMarketIdentity, HealthState, SequenceState};
use rust_decimal::Decimal;
use source_adapters::{NativePriceKind, NormalizedPayload, PublicReplica};
use std::num::NonZeroUsize;
use time::OffsetDateTime;

use crate::{FinalMinuteAccumulator, KalshiBinaryBook, PathStore, SourceHealthRegistry};

#[derive(Clone)]
pub struct SelectedMarketState {
    pub generation: u64,
    pub identity: ExactMarketIdentity,
    pub book: KalshiBinaryBook,
    pub paths: PathStore,
    pub settlement: FinalMinuteAccumulator,
    pub health: SourceHealthRegistry,
    pub evaluation_quantity: Decimal,
    pub replica: PublicReplica,
    pub last_sequence: Option<u64>,
    pub awaiting_snapshot: bool,
}

impl SelectedMarketState {
    pub fn new(
        generation: u64,
        identity: ExactMarketIdentity,
        evaluation_quantity: Decimal,
    ) -> Self {
        Self {
            generation,
            settlement: FinalMinuteAccumulator::new(
                identity.close_time,
                identity.opening_reference,
            ),
            identity,
            book: KalshiBinaryBook::default(),
            paths: PathStore::new(NonZeroUsize::new(20_000).unwrap()),
            health: SourceHealthRegistry::default(),
            evaluation_quantity,
            replica: PublicReplica::default(),
            last_sequence: None,
            awaiting_snapshot: false,
        }
    }

    pub fn apply(&mut self, event: EventEnvelope<NormalizedPayload>) -> bool {
        if event.market_generation != self.generation {
            return false;
        }
        let seq = match &event.sequence {
            SequenceState::Snapshot { sequence }
            | SequenceState::Delta { sequence, .. }
            | SequenceState::Recovered {
                snapshot_sequence: sequence,
            } => Some(*sequence),
            SequenceState::Gap { observed, .. } => Some(*observed),
            SequenceState::Unsequenced => None,
        };
        self.health.mark_event(
            event.source_id.clone(),
            event.local_receive_monotonic_ns,
            seq,
        );
        if let SequenceState::Gap { expected, observed } = event.sequence {
            self.awaiting_snapshot = true;
            self.health.mark(
                event.source_id.clone(),
                HealthState::GapDetected,
                Some(format!(
                    "sequence gap expected {expected} observed {observed}"
                )),
            );
            return true;
        }
        match event.payload {
            NormalizedPayload::OrderBookSnapshot { yes_bids, no_bids } => {
                self.book.replace_snapshot(
                    yes_bids.into_iter().map(|x| (x.price, x.quantity)),
                    no_bids.into_iter().map(|x| (x.price, x.quantity)),
                );
                self.awaiting_snapshot = false;
                self.health.mark(
                    event.source_id.clone(),
                    HealthState::Healthy,
                    Some("snapshot applied".into()),
                );
            }
            NormalizedPayload::OrderBookDelta {
                side,
                price,
                quantity,
            } => {
                if self.awaiting_snapshot {
                    return true;
                }
                self.book.apply_delta(side, price, quantity);
            }
            NormalizedPayload::Trade {
                yes_price,
                no_price,
                ..
            } => {
                self.paths.push(
                    "kalshi_yes_trade",
                    event.source_id.clone(),
                    event.normalized_monotonic_ns,
                    event.exchange_time,
                    yes_price,
                );
                self.paths.push(
                    "kalshi_no_trade",
                    event.source_id,
                    event.normalized_monotonic_ns,
                    event.exchange_time,
                    no_price,
                );
            }
            NormalizedPayload::Ticker {
                yes_bid,
                yes_ask,
                last_price,
                ..
            } => {
                if let Some(bid) = yes_bid {
                    self.paths.push(
                        "kalshi_yes_bid",
                        event.source_id.clone(),
                        event.normalized_monotonic_ns,
                        event.exchange_time,
                        bid,
                    );
                }
                if let Some(ask) = yes_ask {
                    self.paths.push(
                        "kalshi_yes_ask",
                        event.source_id.clone(),
                        event.normalized_monotonic_ns,
                        event.exchange_time,
                        ask,
                    );
                }
                if let Some(last) = last_price {
                    self.paths.push(
                        "kalshi_last",
                        event.source_id,
                        event.normalized_monotonic_ns,
                        event.exchange_time,
                        last,
                    );
                }
            }
            NormalizedPayload::Benchmark {
                value,
                final_minute,
                ..
            } => {
                self.settlement.official_instantaneous = Some(value);
                if let Some(window) = final_minute {
                    self.settlement
                        .accept_authoritative_window(window.value, window.count);
                } else if let Some(tick_time) = event.source_event_time.or(event.exchange_time) {
                    // Official tick without the relayed window: accumulate it
                    // locally so final-minute arithmetic still becomes visible.
                    self.settlement.accept_local_tick(tick_time, value);
                }
                self.paths.push(
                    "official_benchmark",
                    event.source_id,
                    event.normalized_monotonic_ns,
                    event.source_event_time,
                    value,
                );
                if let Some(replica) = self.replica.value() {
                    self.paths.push(
                        "public_replica",
                        observer_domain::SourceId::new("public.replica"),
                        event.normalized_monotonic_ns,
                        event.source_event_time,
                        replica,
                    );
                    if let Some(next) = self.replica.next_official_prediction(Some(value)) {
                        self.paths.push(
                            "next_official_prediction",
                            observer_domain::SourceId::new("public.prediction"),
                            event.normalized_monotonic_ns,
                            event.source_event_time,
                            next,
                        );
                    }
                }
            }
            NormalizedPayload::NativePrice {
                value, kind, venue, ..
            } => {
                let name = format!(
                    "native_{}_{}",
                    venue.to_lowercase(),
                    format!("{kind:?}").to_lowercase()
                );
                self.paths.push(
                    name,
                    event.source_id.clone(),
                    event.normalized_monotonic_ns,
                    event.source_event_time,
                    value,
                );
                if matches!(kind, NativePriceKind::Spot | NativePriceKind::Mid)
                    && matches!(venue.as_str(), "coinbase" | "kraken" | "bitstamp")
                {
                    self.replica.observe(&venue, kind, value);
                    if let Some(replica) = self.replica.value() {
                        self.settlement.public_replica = Some(replica);
                        self.paths.push(
                            "public_replica",
                            observer_domain::SourceId::new("public.replica"),
                            event.normalized_monotonic_ns,
                            event.source_event_time,
                            replica,
                        );
                    }
                }
            }
            NormalizedPayload::NativeTrade { price, venue, .. } => {
                self.paths.push(
                    format!("native_{}_trade", venue.to_lowercase()),
                    event.source_id,
                    event.normalized_monotonic_ns,
                    event.source_event_time,
                    price,
                );
            }
            NormalizedPayload::Lifecycle { status, .. } => self.identity.status = status,
            NormalizedPayload::SourceState { message } => {
                self.health
                    .mark(event.source_id, HealthState::Recovering, Some(message));
            }
        }
        self.last_sequence = seq;
        true
    }

    pub fn executable(&self, now_ns: u64) -> observer_domain::ExecutableSurface {
        self.book
            .executable_surface(self.evaluation_quantity, now_ns)
    }

    pub fn settlement_snapshot(&self, now: OffsetDateTime) -> observer_domain::SettlementState {
        self.settlement.snapshot(now)
    }
}
