use observer_domain::{
    AdvisoryAction, CallMarker, EventEnvelope, ExactMarketIdentity, ObserverSnapshot,
    SequenceState, SessionReadiness, SourceId, WindowInterpretation,
};
use observer_state::{is_coherent_unix_ns, SelectedMarketState};
use recorder::{RecordingEnvelope, RecordingPayload, RECORDING_SCHEMA_VERSION};
use rust_decimal::Decimal;
use signal_engine::{
    book_microstructure_exhaustion, AdvisoryEngine, DualPathKinematics, LegStateMachine,
    SignalThresholds,
};
use source_adapters::NormalizedPayload;
use time::OffsetDateTime;

use crate::snapshot::action_label;

pub struct SessionPipeline {
    pub state: SelectedMarketState,
    kinematics: DualPathKinematics,
    legs: LegStateMachine,
    advisory: AdvisoryEngine,
    thresholds: SignalThresholds,
    last_action: Option<AdvisoryAction>,
    between_windows: bool,
    call_markers: Vec<CallMarker>,
}

pub struct ApplyResult {
    pub snapshot: ObserverSnapshot,
    pub envelopes: Vec<RecordingEnvelope>,
    pub action_changed: bool,
}

impl SessionPipeline {
    pub fn new(
        generation: u64,
        identity: ExactMarketIdentity,
        quantity: Decimal,
        thresholds: SignalThresholds,
        horizons_ms: &[u64],
        alphas: &[f64],
    ) -> Self {
        Self {
            state: SelectedMarketState::new(generation, identity, quantity),
            kinematics: DualPathKinematics::from_config(horizons_ms, alphas),
            legs: LegStateMachine::default(),
            advisory: AdvisoryEngine::with_thresholds(thresholds),
            thresholds,
            last_action: None,
            between_windows: false,
            call_markers: Vec::new(),
        }
    }

    pub fn set_between_windows(&mut self, value: bool) {
        self.between_windows = value;
    }

    pub fn set_thresholds(&mut self, thresholds: SignalThresholds) {
        self.thresholds = thresholds;
        self.advisory.set_thresholds(thresholds);
    }

    pub fn note_operator_action(&mut self, note: impl Into<String>) {
        self.advisory
            .thesis_tracker_mut()
            .note_operator_action(note);
    }

    pub fn evaluations(&self) -> Vec<observer_domain::ThesisEvaluation> {
        self.advisory.thesis_tracker().evaluations()
    }

    pub fn apply(
        &mut self,
        event: EventEnvelope<NormalizedPayload>,
        wall_fallback: OffsetDateTime,
    ) -> Option<ApplyResult> {
        if event.market_generation != self.state.generation {
            return None;
        }
        let sample_book = matches!(
            &event.payload,
            NormalizedPayload::OrderBookSnapshot { .. } | NormalizedPayload::OrderBookDelta { .. }
        );
        let event_kind = payload_kind(&event.payload).to_string();
        let envelope = envelope_from_event(&event, event_kind);
        if !self.state.apply(event.clone()) {
            return None;
        }
        let event_ns = kinematics_time_ns(&event, wall_fallback);
        let wall = event_wall_time(&event, wall_fallback);
        let executable = self.state.executable(event_ns);
        let market_open =
            self.state.settlement_snapshot(wall).time_remaining_ms > 0 && !self.between_windows;
        if sample_book && market_open {
            if let Some(price) = executable
                .yes_buy
                .average_price
                .or(executable.yes_best_ask)
                .filter(|price| *price > Decimal::ZERO)
            {
                self.state.paths.push(
                    "kalshi_yes_buy",
                    SourceId::new("kalshi.orderbook"),
                    event_ns,
                    Some(wall),
                    price,
                );
                if let Ok(sample) = price.to_string().parse::<f64>() {
                    self.kinematics.update_yes(sample, event_ns);
                }
            }
            if let Some(price) = executable
                .no_buy
                .average_price
                .or(executable.no_best_ask)
                .filter(|price| *price > Decimal::ZERO)
            {
                self.state.paths.push(
                    "kalshi_no_buy",
                    SourceId::new("kalshi.orderbook"),
                    event_ns,
                    Some(wall),
                    price,
                );
                if let Ok(sample) = price.to_string().parse::<f64>() {
                    self.kinematics.update_no(sample, event_ns);
                }
            }
        }
        let snapshot = self.snapshot_at(wall);
        let mut envelopes = vec![envelope];
        let action_changed = self.last_action != Some(snapshot.advisory.action);
        if action_changed {
            self.last_action = Some(snapshot.advisory.action);
            if let Some(marker) = marker_for(&snapshot, wall) {
                self.call_markers.push(marker);
            }
            envelopes.push(RecordingEnvelope {
                schema_version: RECORDING_SCHEMA_VERSION,
                ticker: snapshot.market.ticker.clone(),
                generation: snapshot.generation,
                source_id: "advisory".into(),
                source_event_time: Some(wall.to_string()),
                exchange_time: None,
                receipt_time_ns: event_ns,
                sequence: SequenceState::Unsequenced,
                event_kind: "advisory".into(),
                payload: RecordingPayload::Advisory {
                    action: format!("{:?}", snapshot.advisory.action),
                    thesis_id: snapshot.advisory.local_micro_thesis.id.to_string(),
                    snapshot: snapshot.advisory.clone(),
                },
            });
        }
        if let Some(completed) = self.advisory.thesis_tracker().completed().last() {
            if completed.completion_time_ns == Some(event_ns) {
                envelopes.push(RecordingEnvelope {
                    schema_version: RECORDING_SCHEMA_VERSION,
                    ticker: snapshot.market.ticker.clone(),
                    generation: snapshot.generation,
                    source_id: "thesis".into(),
                    source_event_time: Some(wall.to_string()),
                    exchange_time: None,
                    receipt_time_ns: event_ns,
                    sequence: SequenceState::Unsequenced,
                    event_kind: "thesis_completed".into(),
                    payload: RecordingPayload::ThesisCompleted {
                        thesis: completed.clone(),
                    },
                });
            }
        }
        Some(ApplyResult {
            snapshot,
            envelopes,
            action_changed,
        })
    }

    pub fn snapshot_at(&mut self, wall: OffsetDateTime) -> ObserverSnapshot {
        let now_ns = wall.unix_timestamp_nanos() as u64;
        let executable = if self.between_windows
            || self.state.settlement_snapshot(wall).time_remaining_ms == 0
        {
            let mut surface = self.state.executable(now_ns);
            surface.yes_buy.average_price = None;
            surface.yes_sell.average_price = None;
            surface.no_buy.average_price = None;
            surface.no_sell.average_price = None;
            surface.yes_best_bid = None;
            surface.yes_best_ask = None;
            surface.no_best_bid = None;
            surface.no_best_ask = None;
            surface
        } else {
            self.state.executable(now_ns)
        };
        let quality = self.state.health.aggregate_quality();
        let settlement = self.state.settlement_snapshot(wall);
        let exhaustion = book_microstructure_exhaustion(&executable);
        let scales = self.kinematics.combined_contributions(quality);
        let decision = self
            .legs
            .update_with(&scales, exhaustion, quality, self.thresholds);
        let expected = self.kinematics.expected_move_cents();
        let advisory = self.advisory.build(
            self.state.generation,
            &self.state.identity.ticker,
            now_ns,
            decision,
            scales,
            executable,
            settlement,
            quality,
            expected,
        );
        let window = window_from(
            &advisory.settlement,
            &self.state,
            advisory.broad_window_bias,
        );
        let readiness = readiness_of(&self.state, self.between_windows);
        ObserverSnapshot {
            generation: self.state.generation,
            market: self.state.identity.clone(),
            window: window.clone(),
            completed_theses: self.advisory.thesis_tracker().completed().to_vec(),
            readiness,
            call_markers: self.call_markers.clone(),
            advisory,
            source_health: self.state.health.snapshots(),
            paths: self.state.paths.export_at(now_ns),
        }
    }
}

pub fn session_meta_envelope(
    identity: &ExactMarketIdentity,
    generation: u64,
    quantity: Decimal,
    now_ns: u64,
) -> RecordingEnvelope {
    RecordingEnvelope {
        schema_version: RECORDING_SCHEMA_VERSION,
        ticker: identity.ticker.clone(),
        generation,
        source_id: "session".into(),
        source_event_time: None,
        exchange_time: None,
        receipt_time_ns: now_ns,
        sequence: SequenceState::Unsequenced,
        event_kind: "session_meta".into(),
        payload: RecordingPayload::SessionMeta {
            identity: identity.clone(),
            evaluation_quantity: quantity.to_string(),
        },
    }
}

fn payload_kind(payload: &NormalizedPayload) -> &'static str {
    match payload {
        NormalizedPayload::OrderBookSnapshot { .. } => "order_book_snapshot",
        NormalizedPayload::OrderBookDelta { .. } => "order_book_delta",
        NormalizedPayload::Trade { .. } => "trade",
        NormalizedPayload::Ticker { .. } => "ticker",
        NormalizedPayload::Benchmark { .. } => "benchmark",
        NormalizedPayload::NativePrice { .. } => "native_price",
        NormalizedPayload::NativeTrade { .. } => "native_trade",
        NormalizedPayload::Lifecycle { .. } => "lifecycle",
        NormalizedPayload::SourceState { .. } => "source_state",
    }
}

fn envelope_from_event(
    event: &EventEnvelope<NormalizedPayload>,
    event_kind: String,
) -> RecordingEnvelope {
    RecordingEnvelope {
        schema_version: RECORDING_SCHEMA_VERSION,
        ticker: String::new(),
        generation: event.market_generation,
        source_id: event.source_id.0.clone(),
        source_event_time: event.source_event_time.map(|t| t.to_string()),
        exchange_time: event.exchange_time.map(|t| t.to_string()),
        receipt_time_ns: event.local_receive_monotonic_ns,
        sequence: event.sequence.clone(),
        event_kind,
        payload: RecordingPayload::Event {
            payload: event.payload.clone(),
        },
    }
}

fn kinematics_time_ns(
    event: &EventEnvelope<NormalizedPayload>,
    wall_fallback: OffsetDateTime,
) -> u64 {
    for candidate in [
        event
            .source_event_time
            .map(|t| t.unix_timestamp_nanos() as u64),
        event.exchange_time.map(|t| t.unix_timestamp_nanos() as u64),
        Some(event.normalized_monotonic_ns),
        Some(event.local_receive_monotonic_ns),
    ]
    .into_iter()
    .flatten()
    {
        if is_coherent_unix_ns(candidate) {
            return candidate;
        }
    }
    wall_fallback.unix_timestamp_nanos() as u64
}

fn event_wall_time(
    event: &EventEnvelope<NormalizedPayload>,
    fallback: OffsetDateTime,
) -> OffsetDateTime {
    event
        .source_event_time
        .or(event.exchange_time)
        .unwrap_or(fallback)
}

fn window_from(
    settlement: &observer_domain::SettlementState,
    state: &SelectedMarketState,
    bias: observer_domain::DirectionalState,
) -> WindowInterpretation {
    let now_value = settlement
        .official_instantaneous
        .or(settlement.public_replica);
    let target = settlement.opening_reference;
    let provenance = if settlement.official_instantaneous.is_some() {
        "official benchmark"
    } else if settlement.public_replica.is_some() {
        "public venue median proxy"
    } else {
        "unavailable"
    };
    WindowInterpretation {
        bias,
        now_value,
        target,
        delta: now_value.zip(target).map(|(now, open)| now - open),
        time_remaining_ms: settlement.time_remaining_ms,
        accumulated_path_points: {
            let official = state.paths.points_len("official_benchmark");
            let replica = state.paths.points_len("public_replica");
            official.max(replica) as u64
        },
        settlement_sensitivity: settlement.distance_from_reference,
        source_provenance: provenance.into(),
        final_minute_available: settlement.official_instantaneous.is_some()
            && settlement.final_minute_count > 0,
        final_minute_count: if settlement.official_instantaneous.is_some()
            && settlement.final_minute_count > 0
        {
            Some(settlement.final_minute_count)
        } else {
            None
        },
    }
}

fn readiness_of(state: &SelectedMarketState, between_windows: bool) -> SessionReadiness {
    let identity_ok =
        !state.identity.ticker.is_empty() && state.identity.close_time.unix_timestamp() > 0;
    let book_ok = !state.book.yes_bids.is_empty() || !state.book.no_bids.is_empty();
    let essential_stream_ok = state.health.essential_ready();
    if between_windows {
        return SessionReadiness {
            ready: false,
            identity_ok,
            book_ok: false,
            essential_stream_ok: false,
            between_windows: true,
            label: "between windows — waiting for same-asset successor".into(),
        };
    }
    let ready = identity_ok && book_ok && essential_stream_ok;
    SessionReadiness {
        ready,
        identity_ok,
        book_ok,
        essential_stream_ok,
        between_windows: false,
        label: if ready {
            "selected-market streams ready".into()
        } else if !identity_ok {
            "waiting for selected-market identity".into()
        } else if !book_ok {
            "waiting for selected book snapshot".into()
        } else {
            "waiting for essential selected-stream health".into()
        },
    }
}

fn marker_for(snapshot: &ObserverSnapshot, wall: OffsetDateTime) -> Option<CallMarker> {
    let kind = match snapshot.advisory.action {
        AdvisoryAction::YesEntryFavorable | AdvisoryAction::NoEntryFavorable => "entry",
        AdvisoryAction::RideYes | AdvisoryAction::RideNo => "ride",
        AdvisoryAction::TakeYesProfit | AdvisoryAction::TakeNoProfit => "exit",
        AdvisoryAction::PrepareFlipToNo | AdvisoryAction::PrepareFlipToYes => "flip",
        AdvisoryAction::YesLegForming | AdvisoryAction::NoLegForming => "forming",
        _ => return None,
    };
    Some(CallMarker {
        time_unix: wall.unix_timestamp(),
        label: action_label(snapshot.advisory.action),
        kind: kind.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use observer_domain::{OutcomeSide, SequenceState};
    use rust_decimal::Decimal;
    use source_adapters::Level;
    use time::Duration;

    fn identity(ticker: &str, target: Decimal) -> ExactMarketIdentity {
        let mut market = crate::snapshot::empty_identity(ticker);
        market.opening_reference = Some(target);
        market.close_time = OffsetDateTime::now_utc() + Duration::minutes(10);
        market.status = observer_domain::MarketStatus::Open;
        market
    }

    fn book_event(
        generation: u64,
        ticker_ns: u64,
        yes: i64,
        no: i64,
    ) -> EventEnvelope<NormalizedPayload> {
        EventEnvelope {
            source_id: SourceId::new("kalshi.orderbook"),
            market_generation: generation,
            source_event_time: None,
            exchange_time: None,
            local_receive_monotonic_ns: ticker_ns,
            normalized_monotonic_ns: ticker_ns,
            sequence: SequenceState::Snapshot { sequence: 1 },
            payload: NormalizedPayload::OrderBookSnapshot {
                yes_bids: vec![Level {
                    price: Decimal::new(yes, 2),
                    quantity: Decimal::TEN,
                }],
                no_bids: vec![Level {
                    price: Decimal::new(no, 2),
                    quantity: Decimal::TEN,
                }],
            },
        }
    }

    #[test]
    fn placeholder_does_not_copy_target_into_now() {
        let pipeline = SessionPipeline::new(
            1,
            identity("KXHYPE15M-A", Decimal::new(567318, 4)),
            Decimal::TEN,
            SignalThresholds::default(),
            &[750, 3000, 15000, 60000],
            &[0.35, 0.15, 0.06, 0.02],
        );
        let mut pipeline = pipeline;
        let snap = pipeline.snapshot_at(OffsetDateTime::now_utc());
        assert!(snap.advisory.settlement.official_instantaneous.is_none());
        assert!(snap.advisory.settlement.public_replica.is_none());
        assert_eq!(snap.window.source_provenance, "unavailable");
        assert!(!snap.readiness.ready);
        assert!(snap.readiness.label.contains("waiting"));
    }

    #[test]
    fn generation_switch_tape_rejects_late_frames() {
        let now = 1_786_590_000_000_000_000u64;
        let mut a = SessionPipeline::new(
            1,
            identity("KXHYPE15M-A", Decimal::new(10, 0)),
            Decimal::TEN,
            SignalThresholds::default(),
            &[750],
            &[0.35],
        );
        assert!(a
            .apply(book_event(1, now, 55, 44), OffsetDateTime::now_utc())
            .is_some());
        let mut b = SessionPipeline::new(
            2,
            identity("KXBTC15M-B", Decimal::new(20, 0)),
            Decimal::TEN,
            SignalThresholds::default(),
            &[750],
            &[0.35],
        );
        assert!(b
            .apply(book_event(1, now + 1, 10, 80), OffsetDateTime::now_utc())
            .is_none());
        assert!(b
            .apply(book_event(2, now + 2, 40, 59), OffsetDateTime::now_utc())
            .is_some());
        assert_eq!(b.state.identity.ticker, "KXBTC15M-B");
        assert_eq!(
            b.state.identity.opening_reference,
            Some(Decimal::new(20, 0))
        );
        let mut a_again = SessionPipeline::new(
            3,
            identity("KXHYPE15M-A", Decimal::new(11, 0)),
            Decimal::TEN,
            SignalThresholds::default(),
            &[750],
            &[0.35],
        );
        assert!(a_again
            .apply(book_event(2, now + 3, 1, 90), OffsetDateTime::now_utc())
            .is_none());
        let applied = a_again
            .apply(book_event(3, now + 4, 61, 38), OffsetDateTime::now_utc())
            .unwrap();
        assert_eq!(applied.snapshot.generation, 3);
        assert_eq!(applied.snapshot.market.ticker, "KXHYPE15M-A");
        assert_eq!(
            applied.snapshot.market.opening_reference,
            Some(Decimal::new(11, 0))
        );
        assert!(applied.snapshot.paths.contains_key("kalshi_yes_buy"));
    }

    #[test]
    fn independent_no_sample_is_recorded() {
        let now = 1_786_590_000_000_000_000u64;
        let mut pipeline = SessionPipeline::new(
            1,
            identity("KXHYPE15M-A", Decimal::new(10, 0)),
            Decimal::TEN,
            SignalThresholds::default(),
            &[750],
            &[0.35],
        );
        pipeline
            .apply(book_event(1, now, 40, 58), OffsetDateTime::now_utc())
            .unwrap();
        assert_eq!(pipeline.kinematics.no_samples, 1);
        assert_eq!(pipeline.kinematics.yes_samples, 1);
    }

    #[test]
    fn closed_window_does_not_paint_zero_cents() {
        let mut market = identity("KXHYPE15M-A", Decimal::new(10, 0));
        market.close_time = OffsetDateTime::now_utc() - Duration::seconds(1);
        let mut pipeline = SessionPipeline::new(
            1,
            market,
            Decimal::TEN,
            SignalThresholds::default(),
            &[750],
            &[0.35],
        );
        pipeline.set_between_windows(true);
        let snap = pipeline.snapshot_at(OffsetDateTime::now_utc());
        assert!(snap.advisory.executable.yes_buy.average_price.is_none());
        assert!(snap.readiness.between_windows);
        assert!(snap.readiness.label.contains("between windows"));
    }

    #[test]
    fn record_and_replay_same_reducer_preserves_action_order() {
        let now = 1_786_590_000_000_000_000u64;
        let identity = identity("KXHYPE15M-A", Decimal::new(10, 0));
        let events: Vec<_> = (0..12)
            .map(|i| book_event(1, now + i * 250_000_000, 40 + i as i64, 58 - i as i64))
            .collect();
        let mut live = SessionPipeline::new(
            1,
            identity.clone(),
            Decimal::TEN,
            SignalThresholds::default(),
            &[750, 3000, 15000, 60000],
            &[0.35, 0.15, 0.06, 0.02],
        );
        let mut envelopes = vec![session_meta_envelope(&identity, 1, Decimal::TEN, now)];
        let mut live_actions = Vec::new();
        for event in &events {
            let wall =
                OffsetDateTime::from_unix_timestamp_nanos(event.normalized_monotonic_ns as i128)
                    .unwrap();
            let applied = live.apply(event.clone(), wall).unwrap();
            envelopes.push(envelope_from_event(event, "order_book_snapshot".into()));
            if live_actions.last() != Some(&applied.snapshot.advisory.action) {
                live_actions.push(applied.snapshot.advisory.action);
            }
        }
        let replayed = crate::runtime::replay_actions(&envelopes).unwrap();
        assert_eq!(replayed, live_actions);
        assert!(!live_actions.is_empty());
    }

    #[test]
    fn dual_objects_can_disagree() {
        let _ = OutcomeSide::Yes;
        let now = 1_786_590_000_000_000_000u64;
        let mut pipeline = SessionPipeline::new(
            1,
            identity("KXHYPE15M-A", Decimal::new(10, 0)),
            Decimal::TEN,
            SignalThresholds::default(),
            &[750, 3000],
            &[0.35, 0.15],
        );
        for i in 0..6 {
            pipeline
                .apply(
                    book_event(1, now + i * 200_000_000, 40 + i as i64, 58 - i as i64),
                    OffsetDateTime::now_utc(),
                )
                .unwrap();
        }
        let snap = pipeline.snapshot_at(OffsetDateTime::now_utc());
        assert!(!snap.window.source_provenance.is_empty());
        assert!(!snap.advisory.local_micro_thesis.state.is_empty());
        assert_ne!(
            snap.window.source_provenance,
            snap.advisory.local_micro_thesis.state
        );
    }
}
