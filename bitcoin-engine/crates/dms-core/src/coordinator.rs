//! The single input-to-decision path used by replay, shadow, and live modes.

use dms_domain::{
    CountMicros, DecisionRecord, EngineMode, LaneHealth, PriceMicros, Side, StrategicTarget,
    TimestampNs,
};
use dms_math::{MathInput, MathOutput, MathematicalEngine, Observation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::flagship_strategy::{FlagshipStrategy, StrategyPlan, TargetSizing};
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
    #[serde(default = "zero_count_micros")]
    pub pending_yes_reduction: CountMicros,
    #[serde(default = "zero_count_micros")]
    pub pending_no_reduction: CountMicros,
    pub maximum_yes: CountMicros,
    pub maximum_no: CountMicros,
    pub maximum_aggregate: CountMicros,
    pub remaining_capital_micros: i64,
}

const fn zero_count_micros() -> CountMicros {
    CountMicros::ZERO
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
    /// True only for a heartbeat caused by execution state changing. It lets
    /// the coordinator continue the previously chosen causal target without
    /// teaching the market model from its own orders or fills.
    #[serde(default)]
    pub execution_update: bool,
    #[serde(default)]
    pub market_identity: Option<EventMarketIdentity>,
    pub features: Vec<(String, f64)>,
    #[serde(default)]
    pub math_observation: Option<Observation>,
    #[serde(default)]
    pub quotes: Option<ExecutableQuotes>,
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
    model: M,
    strategy: FlagshipStrategy,
    recorder: R,
    sink: S,
    position: PositionSnapshot,
    last_sequence: Option<u64>,
    last_receive_time: Option<TimestampNs>,
    last_target: Option<StrategicTarget>,
    last_plan: Option<StrategyPlan>,
    last_math_output: Option<MathOutput>,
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
        target_sizing: TargetSizing,
    ) -> Self {
        Self::new_with_sources(
            strategy_id,
            mode,
            config_fingerprint,
            model,
            recorder,
            sink,
            position,
            target_sizing,
            Vec::new(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_sources(
        strategy_id: String,
        mode: EngineMode,
        config_fingerprint: String,
        model: M,
        recorder: R,
        sink: S,
        position: PositionSnapshot,
        target_sizing: TargetSizing,
        source_ids: Vec<String>,
    ) -> Self {
        Self {
            strategy_id,
            mode,
            config_fingerprint,
            model,
            strategy: FlagshipStrategy::new_with_sources(target_sizing, source_ids),
            recorder,
            sink,
            position,
            last_sequence: None,
            last_receive_time: None,
            last_target: None,
            last_plan: None,
            last_math_output: None,
        }
    }

    pub fn on_event(&mut self, event: &EngineEvent) -> Result<DecisionRecord, CoordinatorError> {
        Ok(self
            .on_event_batch(event)?
            .pop()
            .expect("every accepted engine event produces a decision"))
    }

    /// Process one causal event and every synchronously completed residual leg
    /// it unlocks. A close fill can therefore lead directly to the opposite
    /// entry without waiting for unrelated market data to arrive.
    pub fn on_event_batch(
        &mut self,
        event: &EngineEvent,
    ) -> Result<Vec<DecisionRecord>, CoordinatorError> {
        self.validate_ordering(event)?;
        if let Some(position) = self.sink.authoritative_position() {
            self.position = position;
        }
        let reuse_execution_target = event.execution_update && self.last_plan.is_some();
        let (math_output, math_error) = if reuse_execution_target {
            self.last_math_output
                .clone()
                .map_or_else(|| self.evaluate_math(event), |output| (output, None))
        } else {
            self.evaluate_math(event)
        };
        if !reuse_execution_target || self.last_math_output.is_none() {
            self.last_math_output = Some(math_output.clone());
        }
        let mut plan = if reuse_execution_target {
            self.strategy.continue_plan(
                self.last_plan.as_ref().expect("reuse requires a plan"),
                event.quotes.as_ref(),
                &self.position,
            )
        } else {
            self.strategy.plan(
                event.received_at.raw(),
                event.math_observation.as_ref(),
                &event.features,
                event.quotes.as_ref(),
                &math_output,
                &self.position,
            )
        };
        let mut decisions = Vec::new();
        let mut seen_positions = vec![self.position.clone()];
        let mut residual_ordinal = 0_u64;
        loop {
            if let Some(error) = math_error.as_ref() {
                plan.selected
                    .reason_codes
                    .push(format!("legacy_math_degraded={error}"));
            }
            let selected = plan.selected.clone();
            let decision_id = deterministic_decision_id(
                &self.strategy_id,
                event.receive_sequence,
                &event.event_id,
                &self.config_fingerprint,
                residual_ordinal,
            );
            let decision = DecisionRecord {
                decision_id,
                strategy_id: self.strategy_id.clone(),
                mode: self.mode,
                decided_at: event.received_at,
                input_sequence: event.receive_sequence,
                config_fingerprint: self.config_fingerprint.clone(),
                source_manifest_id: event.source_manifest_id.clone(),
                model_version: format!("{}+dms-swing-live-target-v1", math_output.model_version),
                lane_health: if math_output.lane_health.is_empty() {
                    event.lane_health.clone()
                } else {
                    math_output.lane_health.clone()
                },
                evidence: math_output.evidence.clone(),
                strategic_target: Some(plan.strategic_target.clone()),
                proposals: vec![selected.clone()],
                selected,
                declines: math_output.declines.clone(),
            };
            self.recorder.append(
                event.received_at,
                JournalPayload::Decision(Box::new(decision.clone())),
            )?;
            let position_before = self.position.clone();
            self.sink
                .accept(&decision)
                .map_err(|error| CoordinatorError::Sink(Box::new(error)))?;
            if let Some(position) = self.sink.authoritative_position() {
                self.position = position;
            }
            self.last_target = Some(plan.strategic_target.clone());
            self.last_plan = Some(plan.clone());
            decisions.push(decision);

            if self.position == position_before || seen_positions.contains(&self.position) {
                break;
            }
            seen_positions.push(self.position.clone());
            let continuation =
                self.strategy
                    .continue_plan(&plan, event.quotes.as_ref(), &self.position);
            self.last_target = Some(continuation.strategic_target.clone());
            self.last_plan = Some(continuation.clone());
            plan = continuation;
            residual_ordinal = residual_ordinal.saturating_add(1);
        }
        self.last_sequence = Some(event.receive_sequence);
        self.last_receive_time = Some(event.received_at);
        Ok(decisions)
    }

    fn evaluate_math(&mut self, event: &EngineEvent) -> (MathOutput, Option<String>) {
        let math_input = MathInput {
            receive_sequence: event.receive_sequence,
            receive_time_ns: event.received_at.raw(),
            observation: event.math_observation.clone(),
        };
        match self.model.evaluate(&math_input) {
            Ok(output) => (output, None),
            Err(error) => (
                MathOutput {
                    evidence: Vec::new(),
                    model_version: "dms-math-degraded-but-active".to_owned(),
                    lane_health: event.lane_health.clone(),
                    declines: Vec::new(),
                    uncertainty: dms_domain::UncertaintyBudget {
                        feed: 1.0,
                        retrieval: 1.0,
                        pair: 1.0,
                        spacing: 1.0,
                        active_set: 1.0,
                        forecast: 1.0,
                    },
                    fair_state: None,
                    valuation: None,
                    assessments: Vec::new(),
                    dynamics: None,
                    model_features: Vec::new(),
                    public_trade_features: Vec::new(),
                },
                Some(error.to_string()),
            ),
        }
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

    #[must_use]
    pub fn last_target(&self) -> Option<&StrategicTarget> {
        self.last_target.as_ref()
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
    residual_ordinal: u64,
) -> String {
    let residual_suffix = if residual_ordinal == 0 {
        String::new()
    } else {
        format!("\nresidual:{residual_ordinal}")
    };
    let material = format!(
        "{strategy_id}\n{receive_sequence}\n{event_id}\n{config_fingerprint}{residual_suffix}"
    );
    format!("decision-{:x}", Sha256::digest(material.as_bytes()))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use dms_domain::{
        ActionKind, ActionProposal, CountMicros, ExecutionPreference, PriceMicros, Side,
    };
    use dms_math::{MathError, MathInput, MathOutput, MathematicalEngine};
    use dms_swing::{Expression, FlipIntent, LANE_COUNT, LaneReading, TargetOutput};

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
                pending_yes_reduction: CountMicros::ZERO,
                pending_no_reduction: CountMicros::ZERO,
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
            pending_yes_reduction: CountMicros::ZERO,
            pending_no_reduction: CountMicros::ZERO,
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
            execution_update: false,
            market_identity: None,
            features: vec![("driver".to_owned(), sequence as f64)],
            math_observation: None,
            quotes: Some(ExecutableQuotes {
                yes_bid: PriceMicros::new(490_000).unwrap(),
                yes_ask: PriceMicros::new(510_000).unwrap(),
                no_bid: PriceMicros::new(490_000).unwrap(),
                no_ask: PriceMicros::new(510_000).unwrap(),
            }),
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
            TargetSizing {
                preferred_full_scale_funds_micros: 100_000,
                minimum_order: CountMicros::new(10_000).unwrap(),
                maximum_order: CountMicros::new(5_000_000).unwrap(),
                quantity_increment: CountMicros::new(10_000).unwrap(),
            },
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
            TargetSizing {
                preferred_full_scale_funds_micros: 100_000,
                minimum_order: CountMicros::new(10_000).unwrap(),
                maximum_order: CountMicros::new(5_000_000).unwrap(),
                quantity_increment: CountMicros::new(10_000).unwrap(),
            },
        );

        let decision = coordinator.on_event(&event(1, 1)).unwrap();

        assert_eq!(decision.selected.action, dms_domain::ActionKind::ReduceYes);
        assert_eq!(
            coordinator.position.yes,
            CountMicros::new(5_000_000).unwrap()
        );
    }

    #[derive(Debug)]
    struct ScriptedReversalSink {
        position: PositionSnapshot,
        exit_fills: VecDeque<i64>,
        pending_only: bool,
        accepted: Vec<(ActionKind, i64, String)>,
    }

    impl DecisionSink for ScriptedReversalSink {
        type Error = NoWriteSinkError;

        fn accept(&mut self, decision: &DecisionRecord) -> Result<(), Self::Error> {
            self.accepted.push((
                decision.selected.action,
                decision.selected.quantity.raw(),
                decision.decision_id.clone(),
            ));
            match decision.selected.action {
                ActionKind::ExitYes => {
                    if self.pending_only {
                        self.position.pending_yes_reduction = decision.selected.quantity;
                    } else {
                        let requested = decision.selected.quantity.raw();
                        let filled = self.exit_fills.pop_front().unwrap_or(requested);
                        self.position.yes =
                            CountMicros::new(self.position.yes.raw().saturating_sub(filled).max(0))
                                .unwrap();
                    }
                }
                ActionKind::BuyNoTaker => {
                    self.position.no = self
                        .position
                        .no
                        .checked_add(decision.selected.quantity)
                        .unwrap();
                }
                _ => {}
            }
            Ok(())
        }

        fn authoritative_position(&self) -> Option<PositionSnapshot> {
            Some(self.position.clone())
        }
    }

    fn reversal_position() -> PositionSnapshot {
        let mut position = flat();
        position.yes = CountMicros::new(100_000).unwrap();
        position
    }

    fn reversal_plan() -> StrategyPlan {
        let target = StrategicTarget {
            signed_scale: -1.0,
            side: Side::No,
            desired_signed_count_micros: -200_000,
            actual_signed_count_micros: 100_000,
            residual_signed_count_micros: -300_000,
            turn_probability: 0.99,
            uncertainty: 0.1,
            expression: ExecutionPreference::Taker,
            contract_clock: None,
            active_source_count: 2,
            source_voices: Vec::new(),
        };
        StrategyPlan {
            strategic_target: target,
            swing_output: TargetOutput {
                q_target: -1.0,
                side: -1,
                p_turn: 0.99,
                lambda: 10.0,
                expression: Expression::Taker,
                flip: Some(FlipIntent {
                    to_side: -1,
                    stop_flip: true,
                }),
                lanes: [LaneReading::default(); LANE_COUNT],
                friction_margin: 2.0,
            },
            selected: ActionProposal {
                action: ActionKind::ExitYes,
                side: Some(Side::Yes),
                quantity: CountMicros::new(100_000).unwrap(),
                limit_price: Some(PriceMicros::new(490_000).unwrap()),
                expected_net_value_micros: 1,
                expected_shortfall_micros: 1,
                impulse_ids: vec!["false-bottom".to_owned()],
                reason_codes: vec!["fixture".to_owned()],
            },
        }
    }

    fn reversal_event() -> EngineEvent {
        let mut event = event(1, 1);
        event.execution_update = true;
        event
    }

    fn reversal_coordinator(
        exit_fills: VecDeque<i64>,
        pending_only: bool,
    ) -> FlagshipCoordinator<DeterministicMath, MemoryRecorder, ScriptedReversalSink> {
        let position = reversal_position();
        let sink = ScriptedReversalSink {
            position: position.clone(),
            exit_fills,
            pending_only,
            accepted: Vec::new(),
        };
        let mut coordinator = FlagshipCoordinator::new(
            "flagship".to_owned(),
            EngineMode::Live,
            "config".to_owned(),
            DeterministicMath,
            MemoryRecorder::default(),
            sink,
            position,
            TargetSizing {
                preferred_full_scale_funds_micros: 100_000,
                minimum_order: CountMicros::new(10_000).unwrap(),
                maximum_order: CountMicros::new(5_000_000).unwrap(),
                quantity_increment: CountMicros::new(10_000).unwrap(),
            },
        );
        coordinator.last_plan = Some(reversal_plan());
        coordinator
    }

    #[test]
    fn synchronous_false_bottom_exit_then_opposite_taker_entry() {
        let mut coordinator = reversal_coordinator(VecDeque::new(), false);
        let decisions = coordinator.on_event_batch(&reversal_event()).unwrap();
        let actions = decisions
            .iter()
            .map(|decision| decision.selected.action)
            .collect::<Vec<_>>();
        assert_eq!(
            actions,
            vec![
                ActionKind::ExitYes,
                ActionKind::BuyNoTaker,
                ActionKind::Hold
            ]
        );
        assert_eq!(coordinator.position.yes, CountMicros::ZERO);
        assert_eq!(coordinator.position.no, CountMicros::new(200_000).unwrap());
        let target = coordinator.last_target().unwrap();
        assert_eq!(target.actual_signed_count_micros, -200_000);
        assert_eq!(target.residual_signed_count_micros, 0);
        assert!(
            decisions[1]
                .selected
                .reason_codes
                .iter()
                .any(|reason| { reason == "synchronous_authoritative_residual_continuation" })
        );
    }

    #[test]
    fn partial_synchronous_exit_drains_before_opposite_entry() {
        let mut coordinator = reversal_coordinator(VecDeque::from([40_000, 60_000]), false);
        let decisions = coordinator.on_event_batch(&reversal_event()).unwrap();
        let legs = decisions
            .iter()
            .map(|decision| (decision.selected.action, decision.selected.quantity.raw()))
            .collect::<Vec<_>>();
        assert_eq!(
            legs,
            vec![
                (ActionKind::ExitYes, 100_000),
                (ActionKind::ExitYes, 60_000),
                (ActionKind::BuyNoTaker, 200_000),
                (ActionKind::Hold, 0),
            ]
        );
    }

    #[test]
    fn synchronous_nonprogress_stops_without_duplicate_submit() {
        let mut coordinator = reversal_coordinator(VecDeque::from([0]), false);
        let decisions = coordinator.on_event_batch(&reversal_event()).unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].selected.action, ActionKind::ExitYes);
    }

    #[test]
    fn synchronous_pending_reduction_waits_without_opposite_entry() {
        let mut coordinator = reversal_coordinator(VecDeque::new(), true);
        let decisions = coordinator.on_event_batch(&reversal_event()).unwrap();
        assert_eq!(decisions.len(), 2);
        assert_eq!(decisions[0].selected.action, ActionKind::ExitYes);
        assert_eq!(decisions[1].selected.action, ActionKind::Hold);
        assert!(
            !decisions
                .iter()
                .any(|decision| decision.selected.action == ActionKind::BuyNoTaker)
        );
    }

    #[test]
    fn continuation_ids_are_unique_deterministic_and_keep_taker_urgency() {
        let run = || {
            let mut coordinator = reversal_coordinator(VecDeque::new(), false);
            coordinator
                .on_event_batch(&reversal_event())
                .unwrap()
                .into_iter()
                .map(|decision| (decision.decision_id, decision.selected.action))
                .collect::<Vec<_>>()
        };
        let first = run();
        let second = run();
        assert_eq!(first, second);
        assert_ne!(first[0].0, first[1].0);
        assert_ne!(first[1].0, first[2].0);
        assert_eq!(first[1].1, ActionKind::BuyNoTaker);
    }
}
