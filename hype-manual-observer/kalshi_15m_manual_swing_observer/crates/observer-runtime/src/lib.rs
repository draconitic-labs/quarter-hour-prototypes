pub mod config;
pub mod pipeline;
pub mod runtime;
pub mod snapshot;

pub use config::{ObserverConfig, RunMode};
pub use replay::RecordingListItem;
pub use runtime::ObserverRuntime;
pub use snapshot::{action_label, to_ui, UiObserverView};

#[cfg(test)]
mod tests {
    use observer_domain::{EventEnvelope, SequenceState, SourceId};
    use observer_state::SelectedMarketState;
    use rust_decimal::Decimal;
    use source_adapters::{Level, NormalizedPayload};

    use crate::snapshot::empty_identity;

    #[test]
    fn stale_generation_does_not_mutate_book() {
        let mut state = SelectedMarketState::new(2, empty_identity("NEW"), Decimal::TEN);
        let applied = state.apply(EventEnvelope {
            source_id: SourceId::new("late"),
            market_generation: 1,
            source_event_time: None,
            exchange_time: None,
            local_receive_monotonic_ns: 1,
            normalized_monotonic_ns: 1,
            sequence: SequenceState::Snapshot { sequence: 1 },
            payload: NormalizedPayload::OrderBookSnapshot {
                yes_bids: vec![Level {
                    price: Decimal::new(50, 2),
                    quantity: Decimal::ONE,
                }],
                no_bids: Vec::new(),
            },
        });
        assert!(!applied);
        assert!(state.book.yes_bids.is_empty());
    }

    #[test]
    fn gap_blocks_deltas_until_snapshot() {
        let mut state = SelectedMarketState::new(1, empty_identity("MKT"), Decimal::TEN);
        state.apply(EventEnvelope {
            source_id: SourceId::new("kalshi.orderbook"),
            market_generation: 1,
            source_event_time: None,
            exchange_time: None,
            local_receive_monotonic_ns: 1,
            normalized_monotonic_ns: 1,
            sequence: SequenceState::Gap {
                expected: 2,
                observed: 9,
            },
            payload: NormalizedPayload::OrderBookDelta {
                side: observer_domain::OutcomeSide::Yes,
                price: Decimal::new(50, 2),
                quantity: Decimal::ONE,
            },
        });
        state.apply(EventEnvelope {
            source_id: SourceId::new("kalshi.orderbook"),
            market_generation: 1,
            source_event_time: None,
            exchange_time: None,
            local_receive_monotonic_ns: 2,
            normalized_monotonic_ns: 2,
            sequence: SequenceState::Delta {
                sequence: 10,
                previous: Some(9),
            },
            payload: NormalizedPayload::OrderBookDelta {
                side: observer_domain::OutcomeSide::Yes,
                price: Decimal::new(50, 2),
                quantity: Decimal::ONE,
            },
        });
        assert!(state.book.yes_bids.is_empty());
        state.apply(EventEnvelope {
            source_id: SourceId::new("kalshi.orderbook"),
            market_generation: 1,
            source_event_time: None,
            exchange_time: None,
            local_receive_monotonic_ns: 3,
            normalized_monotonic_ns: 3,
            sequence: SequenceState::Snapshot { sequence: 10 },
            payload: NormalizedPayload::OrderBookSnapshot {
                yes_bids: vec![Level {
                    price: Decimal::new(51, 2),
                    quantity: Decimal::new(4, 0),
                }],
                no_bids: Vec::new(),
            },
        });
        assert_eq!(
            state.book.yes_bids.get(&Decimal::new(51, 2)).copied(),
            Some(Decimal::new(4, 0))
        );
    }
}
