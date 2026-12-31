//! The single input-to-decision path used by replay, shadow, and live modes.

use dms_domain::{
    ActionKind, ActionProposal, CountMicros, DecisionRecord, EngineMode, LaneHealth, PriceMicros,
    Side, TimestampNs,
};
use dms_math::{MathematicalEngine, Observation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::recorder::{CriticalRecorder, JournalPayload, RecorderError};

/// Explicit market identity carried by a recorded event.
///
/// Replay consumers must not infer this from a selected desktop profile or an
/// opaque source-manifest identifier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventMarketIdentity {
    pub market_ticker: String,
    pub series_ticker: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionSnapshot {
    pub yes: CountMicros,
    pub no: CountMicros,
    pub pending_yes: CountMicros,
    pub pending_no: CountMicros,
    pub maximum_yes: CountMicros,
    pub maximum_no: CountMicros,
    pub maximum_aggregate: CountMicros,
    pub remaining_capital_micros: i64,
}

impl PositionSnapshot {
    pub fn pessimistic_exposure(&self) -> Option<CountMicros> {
        self.yes
            .checked_add(self.no)
            .and_then(|value| value.checked_add(self.pending_yes))
            .and_then(|value| value.checked_add(self.pending_no))
            .ok()
    }

    pub fn remaining_capacity(&self) -> CountMicros {
        self.pessimistic_exposure()
            .and_then(|used| {
                CountMicros::new(
                    self.maximum_aggregate
                        .raw()
                        .checked_sub(used.raw())
                        .unwrap_or_default()
                        .max(0),
                )
                .ok()
            })
            .unwrap_or(CountMicros::ZERO)
    }

    pub fn remaining_side_capacity(&self, side: Side) -> CountMicros {
        let (held, pending, maximum) = match side {
            Side::Yes => (self.yes, self.pending_yes, self.maximum_yes),
            Side::No => (self.no, self.pending_no, self.maximum_no),
        };
        CountMicros::new(
            maximum
                .raw()
                .saturating_sub(held.raw())
                .saturating_sub(pending.raw())
                .max(0),
        )
        .unwrap_or(CountMicros::ZERO)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutableQuotes {
    pub yes_bid: PriceMicros,
    pub yes_ask: PriceMicros,
    pub no_bid: PriceMicros,
    pub no_ask: PriceMicros,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EngineEvent {
    pub event_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    #[serde(default)]
    pub market_identity: Option<EventMarketIdentity>,
    pub features: Vec<(String, f64)>,
    #[serde(default)]
    pub math_observation: Option<Observation>,
    pub quotes: ExecutableQuotes,
    pub lane_health: Vec<LaneHealth>,
    pub source_manifest_id: String,
}

pub trait DecisionSink {
    type Error: std::error::Error + Send + Sync + 'static;

    fn accept(&mut self, decision: &DecisionRecord) -> Result<(), Self::Error>;

    fn authoritative_position(&self) -> Option<PositionSnapshot> {
        None
    }
}

#[derive(Debug, Error)]
pub enum NoWriteSinkError {}

#[derive(Debug, Default)]
pub struct NoWriteSink {
    decisions: Vec<DecisionRecord>,
}

impl NoWriteSink {
    #[must_use]
    pub fn decisions(&self) -> &[DecisionRecord] {
        &self.decisions
    }
}

impl DecisionSink for NoWriteSink {
    type Error = NoWriteSinkError;

    fn accept(&mut self, decision: &DecisionRecord) -> Result<(), Self::Error> {
        self.decisions.push(decision.clone());
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum CoordinatorError {
    #[error("receive sequence is not strictly increasing: previous {previous}, next {next}")]
    NonIncreasingSequence { previous: u64, next: u64 },
    #[error("receive time moved backwards: previous {previous}, next {next}")]
    BackwardReceiveTime { previous: i64, next: i64 },
    #[error("critical decision record failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("decision sink failed: {0}")]
    Sink(Box<dyn std::error::Error + Send + Sync>),
}

pub struct FlagshipCoordinator<M, R, S> {
    strategy_id: String,
    mode: EngineMode,
    config_fingerprint: String,
    _model: M,
    recorder: R,
    sink: S,
    position: PositionSnapshot,
    last_sequence: Option<u64>,
    last_receive_time: Option<TimestampNs>,
}

impl<M, R, S> FlagshipCoordinator<M, R, S>
where
    M: MathematicalEngine,
    R: CriticalRecorder,
    S: DecisionSink,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        strategy_id: String,
        mode: EngineMode,
        config_fingerprint: String,
        model: M,
        recorder: R,
        sink: S,
        position: PositionSnapshot,
    ) -> Self {
        Self {
            strategy_id,
            mode,
            config_fingerprint,
            _model: model,
            recorder,
            sink,
            position,
            last_sequence: None,
            last_receive_time: None,
        }
    }

    pub fn on_event(&mut self, event: &EngineEvent) -> Result<DecisionRecord, CoordinatorError> {
        self.validate_ordering(event)?;
        if let Some(position) = self.sink.authoritative_position() {
            self.position = position;
        }
        // P2 SEAM: dms-swing target tracking will replace this inert action.
        let selected = ActionProposal {
            action: ActionKind::NoAction,
            side: None,
            quantity: CountMicros::ZERO,
            limit_price: None,
            expected_net_value_micros: 0,
            expected_shortfall_micros: 0,
            impulse_ids: Vec::new(),
            reason_codes: Vec::new(),
        };
        let decision_id = deterministic_decision_id(
            &self.strategy_id,
            event.receive_sequence,
            &event.event_id,
            &self.config_fingerprint,
        );
        let decision = DecisionRecord {
            decision_id,
            strategy_id: self.strategy_id.clone(),
            mode: self.mode,
            decided_at: event.received_at,
            input_sequence: event.receive_sequence,
            config_fingerprint: self.config_fingerprint.clone(),
            source_manifest_id: event.source_manifest_id.clone(),
            model_version: "dms-swing-target-tracking-p2-seam".to_owned(),
            lane_health: event.lane_health.clone(),
            evidence: Vec::new(),
            proposals: Vec::new(),
            selected,
            declines: Vec::new(),
        };
        self.recorder.append(
            event.received_at,
            JournalPayload::Decision(Box::new(decision.clone())),
        )?;
        self.sink
            .accept(&decision)
            .map_err(|error| CoordinatorError::Sink(Box::new(error)))?;
        if let Some(position) = self.sink.authoritative_position() {
            self.position = position;
        }
        self.last_sequence = Some(event.receive_sequence);
        self.last_receive_time = Some(event.received_at);
        Ok(decision)
    }

    pub fn set_position(&mut self, position: PositionSnapshot) {
        self.position = position;
    }

    #[must_use]
    pub fn sink(&self) -> &S {
        &self.sink
    }

    pub fn sink_mut(&mut self) -> &mut S {
        &mut self.sink
    }

    fn validate_ordering(&self, event: &EngineEvent) -> Result<(), CoordinatorError> {
        if let Some(previous) = self.last_sequence
            && event.receive_sequence <= previous
        {
            return Err(CoordinatorError::NonIncreasingSequence {
                previous,
                next: event.receive_sequence,
            });
        }
        if let Some(previous) = self.last_receive_time
            && event.received_at < previous
        {
            return Err(CoordinatorError::BackwardReceiveTime {
                previous: previous.raw(),
                next: event.received_at.raw(),
            });
        }
        Ok(())
    }
}

fn deterministic_decision_id(
    strategy_id: &str,
    receive_sequence: u64,
    event_id: &str,
    config_fingerprint: &str,
) -> String {
    let material = format!("{strategy_id}\n{receive_sequence}\n{event_id}\n{config_fingerprint}");
    format!("decision-{:x}", Sha256::digest(material.as_bytes()))
}

#[cfg(test)]
mod tests {
    use dms_domain::{CountMicros, PriceMicros};
    use dms_math::{MathError, MathInput, MathOutput, MathematicalEngine};

    use super::*;
    use crate::recorder::{JournalEnvelope, RecorderError};

    #[derive(Clone)]
    struct DeterministicMath;

    impl MathematicalEngine for DeterministicMath {
        fn evaluate(&mut self, _input: &MathInput) -> Result<MathOutput, MathError> {
            Ok(MathOutput {
                evidence: Vec::new(),
                model_version: "test-model".to_owned(),
                lane_health: Vec::new(),
                declines: Vec::new(),
                uncertainty: dms_domain::UncertaintyBudget::default(),
                fair_state: None,
                valuation: None,
                assessments: Vec::new(),
                dynamics: None,
                model_features: Vec::new(),
                public_trade_features: Vec::new(),
            })
        }
    }

    #[derive(Default)]
    struct MemoryRecorder {
        sequence: u64,
    }

    #[derive(Debug, Default)]
    struct AuthoritativeFullYesSink;

    impl DecisionSink for AuthoritativeFullYesSink {
        type Error = NoWriteSinkError;

        fn accept(&mut self, _decision: &DecisionRecord) -> Result<(), Self::Error> {
            Ok(())
        }

        fn authoritative_position(&self) -> Option<PositionSnapshot> {
            Some(PositionSnapshot {
                yes: CountMicros::new(5_000_000).unwrap(),
                no: CountMicros::ZERO,
                pending_yes: CountMicros::ZERO,
                pending_no: CountMicros::ZERO,
                maximum_yes: CountMicros::new(5_000_000).unwrap(),
                maximum_no: CountMicros::new(5_000_000).unwrap(),
                maximum_aggregate: CountMicros::new(5_000_000).unwrap(),
                remaining_capital_micros: 0,
            })
        }
    }

    impl CriticalRecorder for MemoryRecorder {
        fn append(
            &mut self,
            recorded_at: TimestampNs,
            payload: JournalPayload,
        ) -> Result<JournalEnvelope, RecorderError> {
            let value = JournalEnvelope {
                journal_sequence: self.sequence,
                recorded_at,
                previous_hash: String::new(),
                payload_hash: String::new(),
                payload,
            };
            self.sequence += 1;
            Ok(value)
        }
    }

    fn flat() -> PositionSnapshot {
        PositionSnapshot {
            yes: CountMicros::ZERO,
            no: CountMicros::ZERO,
            pending_yes: CountMicros::ZERO,
            pending_no: CountMicros::ZERO,
            maximum_yes: CountMicros::new(5_000_000).unwrap(),
            maximum_no: CountMicros::new(5_000_000).unwrap(),
            maximum_aggregate: CountMicros::new(5_000_000).unwrap(),
            remaining_capital_micros: 5_000_000,
        }
    }

    fn event(sequence: u64, time: i64) -> EngineEvent {
        EngineEvent {
            event_id: format!("event-{sequence}"),
            receive_sequence: sequence,
            received_at: TimestampNs::new(time).unwrap(),
            market_identity: None,
            features: vec![("driver".to_owned(), sequence as f64)],
            math_observation: None,
            quotes: ExecutableQuotes {
                yes_bid: PriceMicros::new(490_000).unwrap(),
                yes_ask: PriceMicros::new(510_000).unwrap(),
                no_bid: PriceMicros::new(490_000).unwrap(),
                no_ask: PriceMicros::new(510_000).unwrap(),
            },
            lane_health: Vec::new(),
            source_manifest_id: "sources-v1".to_owned(),
        }
    }

    fn coordinator(
        mode: EngineMode,
    ) -> FlagshipCoordinator<DeterministicMath, MemoryRecorder, NoWriteSink> {
        FlagshipCoordinator::new(
            "flagship".to_owned(),
            mode,
            "config".to_owned(),
            DeterministicMath,
            MemoryRecorder::default(),
            NoWriteSink::default(),
            flat(),
        )
    }

    #[test]
    fn replay_shadow_and_live_use_the_same_action_path() {
        let actions = [EngineMode::Replay, EngineMode::Shadow, EngineMode::Live]
            .into_iter()
            .map(|mode| coordinator(mode).on_event(&event(1, 1)).unwrap().selected)
            .collect::<Vec<_>>();
        assert!(actions.windows(2).all(|pair| pair[0] == pair[1]));
    }

    #[test]
    fn future_or_duplicate_events_are_rejected() {
        let mut coordinator = coordinator(EngineMode::Replay);
        coordinator.on_event(&event(2, 2)).unwrap();
        assert!(matches!(
            coordinator.on_event(&event(2, 3)),
            Err(CoordinatorError::NonIncreasingSequence { .. })
        ));
        assert!(matches!(
            coordinator.on_event(&event(3, 1)),
            Err(CoordinatorError::BackwardReceiveTime { .. })
        ));
    }

    #[test]
    fn authoritative_position_is_refreshed_before_the_p2_seam() {
        let mut coordinator = FlagshipCoordinator::new(
            "flagship".to_owned(),
            EngineMode::Live,
            "config".to_owned(),
            DeterministicMath,
            MemoryRecorder::default(),
            AuthoritativeFullYesSink,
            flat(),
        );

        let decision = coordinator.on_event(&event(1, 1)).unwrap();

        assert_eq!(decision.selected.action, dms_domain::ActionKind::NoAction);
        assert_eq!(
            coordinator.position.yes,
            CountMicros::new(5_000_000).unwrap()
        );
    }
}
