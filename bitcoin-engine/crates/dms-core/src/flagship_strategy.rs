//! Active data fusion, 10 ms experts, and signed target tracking.
//!
//! This module deliberately separates strategic intent from exchange
//! capability. Every configured source keeps a positive reliability floor;
//! missing quotes can stop order expression for that instant, but cannot erase
//! the signed target or the source's learned state.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use dms_domain::{
    ActionKind, ActionProposal, ContractClock, ContractPhase, CountMicros, ExecutionPreference,
    HealthStatus, HorizonVoice, LaneHealth, PriceMicros, Side, SourceVoice, StrategicTarget,
};
use dms_math::settlement::SettlementComparison;
use dms_math::{MathOutput, Observation, PredictionDirection, PublicTradeDirection};
use dms_swing::{Bounds, Expression, Flow, Snapshot, SwingCore, TargetOutput};

use crate::coordinator::{ExecutableQuotes, PositionSnapshot};

const NANOS_PER_SECOND: f64 = 1_000_000_000.0;
const FAST_WINDOW_NS: i64 = 10_000_000;
const LEVEL_BASIS_PAIR_MAX_AGE_NS: i64 = 2_000_000_000;
const LEVEL_BASIS_HALF_LIFE_NS: f64 = 300_000_000_000.0;
const RELIABILITY_FLOOR: f64 = 0.05;
const ORIENTATION_FLOOR: f64 = 0.05;
const DEFAULT_CONTRACT_SECONDS: f64 = 900.0;
const HORIZONS_NS: [i64; 7] = [
    10_000_000,
    20_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VoiceKind {
    Level,
    Probability,
    Flow,
}

#[derive(Debug, Clone)]
struct SourceExpert {
    kind: VoiceKind,
    /// Local causal receipt/processing clock. All 10 ms features use this.
    last_at_ns: i64,
    /// Newest source/effective timestamp seen. This is only an age diagnostic.
    last_effective_at_ns: i64,
    observed: bool,
    last_value: Option<f64>,
    signed_voice: f64,
    orientation_correlation: f64,
    quality: f64,
    interval_width: f64,
    burst_10ms: f64,
    same_receive_10ms: f64,
    prefer_direct: bool,
    event_times: VecDeque<i64>,
    value_history: VecDeque<(i64, f64)>,
}

impl SourceExpert {
    fn new(kind: VoiceKind, at_ns: i64) -> Self {
        Self {
            kind,
            last_at_ns: at_ns,
            last_effective_at_ns: 0,
            observed: false,
            last_value: None,
            signed_voice: 0.0,
            orientation_correlation: 0.0,
            quality: 1.0,
            interval_width: 1.0,
            burst_10ms: 0.0,
            same_receive_10ms: 0.0,
            prefer_direct: true,
            event_times: VecDeque::new(),
            value_history: VecDeque::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn observe(
        &mut self,
        received_at_ns: i64,
        effective_at_ns: i64,
        value: Option<f64>,
        explicit_direction: Option<f64>,
        interval_width: f64,
        quality: f64,
        force_event: bool,
    ) -> bool {
        let finite_value = value.filter(|current| current.is_finite());
        if self.observed
            && received_at_ns == self.last_at_ns
            && effective_at_ns == self.last_effective_at_ns
            && !force_event
            && finite_value == self.last_value
            && explicit_direction.is_none()
        {
            return false;
        }
        let gap_ns = received_at_ns.saturating_sub(self.last_at_ns).max(0);
        let burst = f64::from(self.observed && gap_ns > 0 && gap_ns <= FAST_WINDOW_NS);
        let same_receive = f64::from(self.observed && gap_ns == 0);
        self.burst_10ms = 0.95_f64.mul_add(self.burst_10ms, 0.05 * burst);
        self.same_receive_10ms = 0.95_f64.mul_add(self.same_receive_10ms, 0.05 * same_receive);
        self.last_at_ns = self.last_at_ns.max(received_at_ns);
        self.last_effective_at_ns = self.last_effective_at_ns.max(effective_at_ns);
        self.observed = true;
        let source_age_s =
            received_at_ns.saturating_sub(effective_at_ns).max(0) as f64 / NANOS_PER_SECOND;
        let event_age_quality = (-source_age_s / 5.0).exp();
        self.quality = (quality.clamp(RELIABILITY_FLOOR, 1.0) * event_age_quality)
            .clamp(RELIABILITY_FLOOR, 1.0);
        self.interval_width = interval_width.clamp(0.0, 1.0);
        self.event_times.push_back(received_at_ns);
        while self
            .event_times
            .front()
            .is_some_and(|oldest| received_at_ns.saturating_sub(*oldest) > FAST_WINDOW_NS)
        {
            self.event_times.pop_front();
        }

        let value_direction = finite_value.and_then(|current| {
            self.last_value.and_then(|previous| {
                if !current.is_finite() || !previous.is_finite() {
                    return None;
                }
                let raw = match self.kind {
                    VoiceKind::Probability => (current - previous) / 0.01,
                    VoiceKind::Level | VoiceKind::Flow => {
                        if current > 0.0 && previous > 0.0 {
                            (current / previous).ln() / 0.0002
                        } else {
                            current - previous
                        }
                    }
                };
                Some(raw.tanh())
            })
        });
        let initial_probability_voice = (self.kind == VoiceKind::Probability
            && self.last_value.is_none())
        .then(|| {
            finite_value.map(|current| {
                ((2.0 * current.clamp(0.0, 1.0) - 1.0) * (1.0 - self.interval_width))
                    .clamp(-1.0, 1.0)
            })
        })
        .flatten();
        if let Some(current) = finite_value {
            self.last_value = Some(current);
            self.value_history.push_back((received_at_ns, current));
            while self
                .value_history
                .front()
                .is_some_and(|(oldest, _)| received_at_ns.saturating_sub(*oldest) > 2_000_000_000)
            {
                self.value_history.pop_front();
            }
        }
        let raw_voice = match (explicit_direction, value_direction) {
            (Some(explicit), Some(delta)) => {
                0.7_f64.mul_add(explicit.clamp(-1.0, 1.0), 0.3 * delta)
            }
            (Some(explicit), None) => explicit.clamp(-1.0, 1.0),
            (None, Some(delta)) => delta,
            (None, None) => match initial_probability_voice {
                Some(initial) => initial,
                None => return true,
            },
        };
        self.signed_voice = 0.72_f64.mul_add(self.signed_voice, 0.28 * raw_voice);
        true
    }

    fn intensity_10ms(&self, now_ns: i64) -> f64 {
        let event_count = self
            .event_times
            .iter()
            .filter(|event_at| {
                let age = now_ns.saturating_sub(**event_at);
                (0..=FAST_WINDOW_NS).contains(&age)
            })
            .count();
        ((1.0 + event_count as f64).ln() / 4.0_f64.ln()).tanh()
    }

    fn reliability(&self, now_ns: i64) -> f64 {
        if !self.observed {
            return RELIABILITY_FLOOR;
        }
        let age_s =
            now_ns.saturating_sub(self.last_effective_at_ns).max(0) as f64 / NANOS_PER_SECOND;
        let freshness = (-age_s / 5.0).exp();
        let interval_information = (1.0 - 0.75 * self.interval_width).clamp(0.1, 1.0);
        (RELIABILITY_FLOOR
            + (1.0 - RELIABILITY_FLOOR) * freshness * self.quality * interval_information)
            .clamp(RELIABILITY_FLOOR, 1.0)
    }

    fn oriented_scores(&self) -> (f64, f64, f64, f64, f64) {
        // A positive direct prior prevents an uncorrelated direct/inverse pair
        // from algebraically deleting its source. Both experts retain a fixed
        // positive share and can win weight as causal evidence accumulates.
        let direct_weight = (ORIENTATION_FLOOR
            + (1.0 - 2.0 * ORIENTATION_FLOOR)
                * (1.0 / (1.0 + (-1.0 - 4.0 * self.orientation_correlation).exp())))
        .clamp(ORIENTATION_FLOOR, 1.0 - ORIENTATION_FLOOR);
        let inverse_weight = 1.0 - direct_weight;
        (
            direct_weight * self.signed_voice,
            inverse_weight * -self.signed_voice,
            if self.prefer_direct {
                direct_weight * self.signed_voice
            } else {
                inverse_weight * -self.signed_voice
            },
            direct_weight,
            inverse_weight,
        )
    }

    fn horizon_voices(&self, direct_weight: f64, inverse_weight: f64) -> Vec<HorizonVoice> {
        let Some((latest_at, latest)) = self.value_history.back().copied() else {
            return HORIZONS_NS
                .into_iter()
                .map(|horizon_ns| HorizonVoice {
                    horizon_ns,
                    direct_score: direct_weight * self.signed_voice,
                    inverse_score: inverse_weight * -self.signed_voice,
                    direct_weight,
                    inverse_weight,
                })
                .collect();
        };
        HORIZONS_NS
            .into_iter()
            .map(|horizon_ns| {
                let cutoff = latest_at.saturating_sub(horizon_ns);
                let prior = self
                    .value_history
                    .iter()
                    .rev()
                    .find(|(at, _)| *at <= cutoff)
                    .map(|(_, value)| *value)
                    .or_else(|| self.value_history.front().map(|(_, value)| *value));
                let raw = prior.map_or(self.signed_voice, |prior| {
                    let delta = match self.kind {
                        VoiceKind::Probability => (latest - prior) / 0.01,
                        VoiceKind::Level | VoiceKind::Flow if latest > 0.0 && prior > 0.0 => {
                            (latest / prior).ln() / 0.0002
                        }
                        VoiceKind::Level | VoiceKind::Flow => latest - prior,
                    };
                    delta.tanh()
                });
                HorizonVoice {
                    horizon_ns,
                    direct_score: direct_weight * raw,
                    inverse_score: inverse_weight * -raw,
                    direct_weight,
                    inverse_weight,
                }
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy)]
struct ContractFrame {
    start_ns: Option<i64>,
    end_ns: i64,
    averaging_ns: i64,
    expected_determination_ns: Option<i64>,
    latest_determination_ns: Option<i64>,
    formal_expiration_ns: Option<i64>,
    settlement_timer_ns: Option<i64>,
    target_micros: i64,
    comparison: SettlementComparison,
    final_open_observation_count: u32,
    observed_open_observation_count: u32,
    last_open_effective_ns: Option<i64>,
    final_close_observation_count: u32,
    observed_close_observation_count: u32,
    result_received_ns: Option<i64>,
}

#[derive(Debug, Clone, Copy)]
struct LevelBasis {
    offset: f64,
    updated_at_ns: i64,
}

#[derive(Debug, Default)]
struct FusionState {
    sources: BTreeMap<String, SourceExpert>,
    source_family_by_id: BTreeMap<String, String>,
    level_basis_by_source: BTreeMap<String, LevelBasis>,
    official_level_anchor: Option<(i64, f64)>,
    contract: Option<ContractFrame>,
    last_quotes: Option<ExecutableQuotes>,
    last_consensus_direction: f64,
    last_primary_level: Option<f64>,
    last_jump_ns: Option<i64>,
    pending_underlying_sample_at_ns: Option<i64>,
    pending_kalshi_crowd_sample_at_ns: Option<i64>,
    pending_external_crowd_sample_at_ns: Option<i64>,
    last_gamma_pair: Option<(f64, f64)>,
    measured_points_per_unit: Option<f64>,
    measured_gamma_samples: u32,
}

#[derive(Debug)]
struct FusionSnapshot {
    swing: Snapshot,
    voices: Vec<SourceVoice>,
    uncertainty: f64,
    contract_clock: Option<ContractClock>,
}

impl FusionState {
    fn with_sources(source_ids: impl IntoIterator<Item = String>) -> Self {
        let mut state = Self::default();
        for source_id in source_ids {
            if let Some(tag) = source_id
                .strip_prefix("prediction:")
                .and_then(|value| value.strip_suffix(":configured-family"))
            {
                state
                    .source_family_by_id
                    .insert(source_id.clone(), format!("prediction-family:{tag}"));
            }
            let kind = if source_id.starts_with("kalshi:")
                || source_id.starts_with("prediction:")
                || source_id.starts_with("model:settlement")
            {
                VoiceKind::Probability
            } else if source_id.starts_with("trade:")
                || source_id.starts_with("model:flow")
                || source_id == "model:turning"
            {
                VoiceKind::Flow
            } else {
                VoiceKind::Level
            };
            state
                .sources
                .entry(source_id)
                .or_insert_with(|| SourceExpert::new(kind, 0));
        }
        state
    }

    fn ingest_health(&mut self, lane_health: &[LaneHealth]) {
        let mut quality_by_source = BTreeMap::<String, (f64, i64)>::new();
        for health in lane_health {
            let Some(source_id) = health.source_id.as_deref() else {
                continue;
            };
            let quality = match health.status {
                HealthStatus::Healthy => 1.0,
                HealthStatus::Recovering => 0.60,
                HealthStatus::Degraded => 0.35,
                HealthStatus::Excluded | HealthStatus::HardFault => RELIABILITY_FLOOR,
            };
            let age_ns = health.age_ns.unwrap_or(i64::MAX).max(0);
            for candidate in [
                source_id.to_owned(),
                format!("mesh:{source_id}"),
                format!("trade:{source_id}"),
                format!("model:flow:{source_id}"),
                format!("leader:{source_id}"),
            ] {
                quality_by_source
                    .entry(candidate)
                    .and_modify(|(best_quality, youngest_age)| {
                        if quality > *best_quality {
                            *best_quality = quality;
                            *youngest_age = age_ns;
                        } else if quality == *best_quality {
                            *youngest_age = (*youngest_age).min(age_ns);
                        }
                    })
                    .or_insert((quality, age_ns));
            }
        }
        for (source_id, (quality, age_ns)) in quality_by_source {
            if let Some(expert) = self.sources.get_mut(&source_id) {
                expert.quality = quality;
                expert.interval_width = expert
                    .interval_width
                    .max((age_ns as f64 / 5_000_000_000.0).tanh());
            }
        }
    }

    fn ingest_math(&mut self, math: &MathOutput, at_ns: i64, observation: Option<&Observation>) {
        if let Some(fair) = math.fair_state {
            let signal = (2.0 * fair.fair_probability - 1.0).clamp(-1.0, 1.0);
            self.blend_signal(
                "model:settlement-fair",
                VoiceKind::Probability,
                at_ns,
                None,
                signal,
                0.85,
            );
        }

        if !math.model_features.is_empty() {
            let signal = math
                .model_features
                .iter()
                .map(|feature| {
                    let side = if feature.side == Side::Yes { 1.0 } else { -1.0 };
                    let turning = &feature.turning;
                    side * (0.22 * turning.gap.tanh()
                        + 0.15 * turning.fisher_gap.tanh()
                        + 0.16 * turning.fair_velocity.tanh()
                        + 0.10 * turning.market_velocity.tanh()
                        + 0.10 * turning.fair_acceleration.tanh()
                        + 0.12 * turning.prediction_market_turning.tanh()
                        + 0.08 * turning.leader_acceleration.tanh()
                        + 0.07 * turning.leader_depth_flow.tanh())
                })
                .sum::<f64>()
                / math.model_features.len() as f64;
            self.blend_signal(
                "model:turning",
                VoiceKind::Flow,
                at_ns,
                None,
                signal.tanh(),
                0.75,
            );
        }

        let observed_trade_source = match observation {
            Some(Observation::PublicTrade { source, .. }) => Some(source.as_str()),
            _ => None,
        };
        for feature in math
            .public_trade_features
            .iter()
            .filter(|feature| observed_trade_source == Some(feature.source.as_str()))
        {
            let signal = if feature.directional {
                0.45 * feature.signed_imbalance
                    + 0.20
                        * feature.acceleration_per_second2.tanh()
                        * feature.signed_imbalance.signum()
                    + 0.20 * feature.sweep
                    + 0.15 * feature.cross_venue_arrival_order
            } else {
                0.0
            };
            self.blend_signal(
                &format!("model:flow:{}", feature.source),
                VoiceKind::Flow,
                at_ns,
                Some(at_ns.saturating_sub(feature.age_ns.max(0))),
                signal.tanh(),
                0.70,
            );
        }
    }

    fn blend_signal(
        &mut self,
        source: &str,
        kind: VoiceKind,
        at_ns: i64,
        effective_at_ns: Option<i64>,
        signal: f64,
        quality: f64,
    ) {
        if !signal.is_finite() {
            return;
        }
        let expert = self
            .sources
            .entry(source.to_owned())
            .or_insert_with(|| SourceExpert::new(kind, at_ns));
        let has_effective_frontier = effective_at_ns.is_some();
        let effective_at_ns = effective_at_ns.unwrap_or(at_ns);
        let already_consumed = if has_effective_frontier {
            expert.observed && effective_at_ns <= expert.last_effective_at_ns
        } else {
            expert.observed && expert.last_value == Some(signal)
        };
        if already_consumed {
            return;
        }
        expert.last_at_ns = expert.last_at_ns.max(at_ns);
        expert.last_effective_at_ns = expert.last_effective_at_ns.max(effective_at_ns);
        expert.observed = true;
        expert.last_value = Some(signal);
        let source_age_s = at_ns.saturating_sub(effective_at_ns).max(0) as f64 / NANOS_PER_SECOND;
        expert.quality = (quality.clamp(RELIABILITY_FLOOR, 1.0) * (-source_age_s / 5.0).exp())
            .clamp(RELIABILITY_FLOOR, 1.0);
        expert.interval_width = expert.interval_width.min(0.25);
        expert.signed_voice = 0.80_f64.mul_add(expert.signed_voice, 0.20 * signal);
    }

    fn ingest(&mut self, observation: Option<&Observation>, at_ns: i64) {
        let Some(observation) = observation else {
            return;
        };
        let before = self
            .sources
            .iter()
            .map(|(source_id, source)| {
                (
                    source_id.clone(),
                    (
                        source.last_at_ns,
                        source.last_effective_at_ns,
                        source.last_value,
                        source.signed_voice,
                        source.event_times.len(),
                    ),
                )
            })
            .collect::<BTreeMap<_, _>>();
        self.ingest_one(observation, at_ns);
        let advanced_sources = self
            .sources
            .iter()
            .filter_map(|(source_id, source)| {
                let current = (
                    source.last_at_ns,
                    source.last_effective_at_ns,
                    source.last_value,
                    source.signed_voice,
                    source.event_times.len(),
                );
                (before.get(source_id) != Some(&current)).then(|| source_id.clone())
            })
            .collect::<Vec<_>>();
        if advanced_sources.is_empty() {
            return;
        }
        let consensus = self.consensus_direction(at_ns);
        if consensus.abs() > 1e-9 {
            let contract = self.contract;
            for source_id in advanced_sources {
                let source = self
                    .sources
                    .get_mut(&source_id)
                    .expect("advanced source remains present");
                let translated_voice =
                    source.signed_voice * static_source_payoff_sign(contract, source_id.as_str());
                let agreement = translated_voice * consensus.signum();
                source.orientation_correlation =
                    0.97_f64.mul_add(source.orientation_correlation, 0.03 * agreement);
                if source.orientation_correlation >= 0.05 {
                    source.prefer_direct = true;
                } else if source.orientation_correlation <= -0.05 {
                    source.prefer_direct = false;
                }
            }
            self.last_consensus_direction = consensus;
        }
    }

    fn ingest_one(&mut self, observation: &Observation, at_ns: i64) {
        match observation {
            Observation::Batch { observations } => {
                for observation in observations {
                    self.ingest_one(observation, at_ns);
                }
            }
            Observation::MarketWindow {
                start_ns,
                end_ns,
                averaging_ns,
                expected_determination_ns,
                latest_determination_ns,
                formal_expiration_ns,
                settlement_timer_ns,
                target_micros,
                final_observation_count,
                comparison,
            } => {
                let retained_open = self
                    .contract
                    .filter(|existing| {
                        existing.end_ns == *end_ns
                            && existing.target_micros == *target_micros
                            && existing.comparison == *comparison
                    })
                    .map_or((0, None), |existing| {
                        (
                            existing.observed_open_observation_count,
                            existing.last_open_effective_ns,
                        )
                    });
                self.contract = Some(ContractFrame {
                    start_ns: *start_ns,
                    end_ns: *end_ns,
                    averaging_ns: *averaging_ns,
                    expected_determination_ns: *expected_determination_ns,
                    latest_determination_ns: *latest_determination_ns,
                    formal_expiration_ns: *formal_expiration_ns,
                    settlement_timer_ns: *settlement_timer_ns,
                    target_micros: *target_micros,
                    comparison: *comparison,
                    final_open_observation_count: *final_observation_count,
                    observed_open_observation_count: retained_open.0,
                    last_open_effective_ns: retained_open.1,
                    final_close_observation_count: *final_observation_count,
                    observed_close_observation_count: 0,
                    result_received_ns: None,
                });
            }
            Observation::MarketResult { result_received_ns } => {
                if let Some(contract) = self.contract.as_mut() {
                    contract.result_received_ns = Some(
                        contract
                            .result_received_ns
                            .map_or(*result_received_ns, |old| old.min(*result_received_ns)),
                    );
                }
            }
            Observation::OfficialRelay {
                value_micros,
                effective_time_ns,
                accumulator,
            } => {
                let effective_at = effective_time_ns.unwrap_or(at_ns);
                self.observe_times(
                    "official:brti",
                    VoiceKind::Level,
                    at_ns,
                    effective_at,
                    Some(*value_micros as f64 / 1_000_000.0),
                    None,
                );
                if let (Some(contract), Some(accumulator)) = (self.contract.as_mut(), accumulator) {
                    contract.observed_close_observation_count = contract
                        .observed_close_observation_count
                        .max(accumulator.count)
                        .min(contract.final_close_observation_count);
                }
                if let Some(contract) = self.contract.as_mut()
                    && let Some(start_ns) = contract.start_ns
                    && effective_at >= start_ns
                    && effective_at < start_ns.saturating_add(contract.averaging_ns)
                    && contract
                        .last_open_effective_ns
                        .is_none_or(|previous| effective_at > previous)
                {
                    contract.observed_open_observation_count = contract
                        .observed_open_observation_count
                        .saturating_add(1)
                        .min(contract.final_open_observation_count);
                    contract.last_open_effective_ns = Some(effective_at);
                }
            }
            Observation::ConstituentMesh { books } => {
                for book in books {
                    let best_bid = book.bids.iter().map(|level| level.price).reduce(f64::max);
                    let best_ask = book.asks.iter().map(|level| level.price).reduce(f64::min);
                    let (value, interval_width, quality) = match (best_bid, best_ask) {
                        (Some(bid), Some(ask)) if bid > 0.0 && ask > 0.0 => {
                            let mid = bid.midpoint(ask);
                            let width = ((ask - bid).abs() / mid.max(f64::EPSILON) / 0.01).tanh();
                            (Some(mid), width, 1.0)
                        }
                        (Some(bid), None) => (Some(bid), 0.75, 0.50),
                        (None, Some(ask)) => (Some(ask), 0.75, 0.50),
                        (Some(bid), Some(ask)) => (Some(bid.midpoint(ask)), 1.0, RELIABILITY_FLOOR),
                        (None, None) => (None, 1.0, RELIABILITY_FLOOR),
                    };
                    self.observe_interval(
                        &format!("mesh:{}", book.venue),
                        VoiceKind::Level,
                        book.received_at_ns
                            .unwrap_or_else(|| at_ns.saturating_sub(book.age_ns.max(0))),
                        book.source_time_ns.unwrap_or_else(|| {
                            book.received_at_ns
                                .unwrap_or_else(|| at_ns.saturating_sub(book.age_ns.max(0)))
                        }),
                        value,
                        None,
                        interval_width,
                        quality,
                        false,
                    );
                }
            }
            Observation::KalshiBook {
                yes_bids,
                no_bids,
                received_at_ns,
                source_time_ns,
            } => {
                let yes_bid = yes_bids
                    .first()
                    .map(|level| level.price.raw() as f64 / 1_000_000.0);
                let yes_ask = no_bids
                    .first()
                    .map(|level| 1.0 - level.price.raw() as f64 / 1_000_000.0);
                let lower = yes_bid.unwrap_or(0.0).clamp(0.0, 1.0);
                let upper = yes_ask.unwrap_or(1.0).clamp(0.0, 1.0);
                let interval_width = (upper - lower).abs().clamp(0.0, 1.0);
                self.observe_interval(
                    "kalshi:belief",
                    VoiceKind::Probability,
                    received_at_ns.unwrap_or(at_ns),
                    source_time_ns.or(*received_at_ns).unwrap_or(at_ns),
                    Some(lower.midpoint(upper)),
                    None,
                    interval_width,
                    (1.0 - 0.65 * interval_width).clamp(RELIABILITY_FLOOR, 1.0),
                    false,
                );
                self.pending_kalshi_crowd_sample_at_ns = Some(received_at_ns.unwrap_or(at_ns));
            }
            Observation::LeaderQuote {
                source,
                received_at_ns,
                source_time_ns,
                bid_price_micros,
                ask_price_micros,
                mid_price_micros,
                ..
            } => {
                let interval_width = match (bid_price_micros, ask_price_micros) {
                    (Some(bid), Some(ask)) if *mid_price_micros > 0 => {
                        ((*ask - *bid).abs() as f64 / *mid_price_micros as f64 / 0.01).tanh()
                    }
                    (Some(_), None) | (None, Some(_)) => 0.75,
                    (Some(_), Some(_)) => 1.0,
                    (None, None) => 1.0,
                };
                self.observe_interval(
                    &format!("leader:{source}"),
                    VoiceKind::Level,
                    *received_at_ns,
                    source_time_ns.unwrap_or(*received_at_ns),
                    Some(*mid_price_micros as f64 / 1_000_000.0),
                    None,
                    interval_width,
                    (1.0 - 0.65 * interval_width).clamp(RELIABILITY_FLOOR, 1.0),
                    false,
                );
            }
            Observation::PredictedOfficialState {
                source,
                predicted_value_micros,
                source_time_ns,
                ..
            } => {
                self.observe_times(
                    &format!("predicted-official:{source}"),
                    VoiceKind::Level,
                    at_ns,
                    source_time_ns.unwrap_or(at_ns),
                    Some(*predicted_value_micros as f64 / 1_000_000.0),
                    None,
                );
            }
            Observation::PredictionMarketBook {
                source,
                correlation_tag,
                instrument,
                received_at_ns,
                source_time_ns,
                direction,
                bid_probability_micros,
                ask_probability_micros,
                ..
            } => {
                let lower = bid_probability_micros.map_or(0.0_f64, |bid| bid as f64 / 1_000_000.0);
                let upper = ask_probability_micros.map_or(1.0_f64, |ask| ask as f64 / 1_000_000.0);
                let (lower, upper) = match direction {
                    PredictionDirection::Up => (lower, upper),
                    PredictionDirection::Down => (1.0 - upper, 1.0 - lower),
                };
                let interval_width = (upper - lower).abs().clamp(0.0, 1.0);
                let source_id = format!("prediction:{source}:{instrument}");
                let correlation_tag = if correlation_tag.trim().is_empty() {
                    source.as_str()
                } else {
                    correlation_tag.as_str()
                };
                let configured_placeholder =
                    format!("prediction:{correlation_tag}:configured-family");
                self.sources.remove(&configured_placeholder);
                self.source_family_by_id.remove(&configured_placeholder);
                self.source_family_by_id.insert(
                    source_id.clone(),
                    format!("prediction-family:{correlation_tag}"),
                );
                self.observe_interval(
                    &source_id,
                    VoiceKind::Probability,
                    *received_at_ns,
                    source_time_ns.unwrap_or(*received_at_ns),
                    Some(lower.midpoint(upper)),
                    None,
                    interval_width,
                    (1.0 - 0.65 * interval_width).clamp(RELIABILITY_FLOOR, 1.0),
                    false,
                );
                self.pending_external_crowd_sample_at_ns = Some(*received_at_ns);
            }
            Observation::PublicTrade {
                source,
                received_at_ns,
                price_micros,
                direction,
                source_time_ns,
                ..
            } => {
                let explicit = match direction {
                    PublicTradeDirection::Buy => Some(1.0),
                    PublicTradeDirection::Sell => Some(-1.0),
                    PublicTradeDirection::Unknown => None,
                };
                self.observe_interval(
                    &format!("trade:{source}"),
                    VoiceKind::Flow,
                    *received_at_ns,
                    source_time_ns.unwrap_or(*received_at_ns),
                    Some(*price_micros as f64 / 1_000_000.0),
                    explicit,
                    0.0,
                    1.0,
                    true,
                );
            }
            Observation::PublicTradeStatus { source, complete } => {
                let key = format!("trade:{source}");
                if let Some(expert) = self.sources.get_mut(&key) {
                    expert.quality = if *complete { 1.0 } else { 0.35 };
                }
            }
            Observation::Inventory { .. } => {}
        }
    }

    fn observe_times(
        &mut self,
        source: &str,
        kind: VoiceKind,
        received_at_ns: i64,
        effective_at_ns: i64,
        value: Option<f64>,
        explicit_direction: Option<f64>,
    ) {
        self.observe_interval(
            source,
            kind,
            received_at_ns,
            effective_at_ns,
            value,
            explicit_direction,
            0.0,
            1.0,
            false,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn observe_interval(
        &mut self,
        source: &str,
        kind: VoiceKind,
        received_at_ns: i64,
        effective_at_ns: i64,
        value: Option<f64>,
        explicit_direction: Option<f64>,
        interval_width: f64,
        quality: f64,
        force_event: bool,
    ) {
        let observed = self
            .sources
            .entry(source.to_owned())
            .or_insert_with(|| SourceExpert::new(kind, received_at_ns))
            .observe(
                received_at_ns,
                effective_at_ns,
                value,
                explicit_direction,
                interval_width,
                quality,
                force_event,
            );
        if observed
            && kind == VoiceKind::Level
            && let Some(level) = value.filter(|level| level.is_finite() && *level > 0.0)
        {
            self.update_level_basis(source, received_at_ns, level);
            if !source.starts_with("predicted-official:") {
                self.pending_underlying_sample_at_ns = Some(received_at_ns);
            }
        }
    }

    fn update_level_basis(&mut self, source: &str, received_at_ns: i64, level: f64) {
        if source == "official:brti" {
            self.official_level_anchor = Some((received_at_ns, level));
            let candidates = self
                .sources
                .iter()
                .filter(|(source_id, expert)| {
                    *source_id != source
                        && expert.kind == VoiceKind::Level
                        && !source_id.starts_with("predicted-official:")
                        && expert.last_value.is_some_and(|value| value > 0.0)
                        && received_at_ns
                            .saturating_sub(expert.last_at_ns)
                            .unsigned_abs()
                            <= LEVEL_BASIS_PAIR_MAX_AGE_NS as u64
                })
                .map(|(source_id, expert)| {
                    (
                        source_id.clone(),
                        expert.last_at_ns,
                        expert.last_value.expect("candidate has a value"),
                    )
                })
                .collect::<Vec<_>>();
            for (source_id, source_at_ns, source_level) in candidates {
                self.update_one_level_basis(
                    &source_id,
                    received_at_ns.max(source_at_ns),
                    level - source_level,
                );
            }
        } else if !source.starts_with("predicted-official:")
            && let Some((anchor_at_ns, anchor_level)) = self.official_level_anchor
            && received_at_ns.saturating_sub(anchor_at_ns).unsigned_abs()
                <= LEVEL_BASIS_PAIR_MAX_AGE_NS as u64
        {
            self.update_one_level_basis(source, received_at_ns, anchor_level - level);
        }
    }

    fn update_one_level_basis(&mut self, source: &str, at_ns: i64, observed_offset: f64) {
        self.level_basis_by_source
            .entry(source.to_owned())
            .and_modify(|basis| {
                let elapsed = at_ns.saturating_sub(basis.updated_at_ns).max(0) as f64;
                let alpha = (1.0 - (-elapsed / LEVEL_BASIS_HALF_LIFE_NS).exp()).clamp(0.0, 1.0);
                basis.offset = alpha.mul_add(observed_offset, (1.0 - alpha) * basis.offset);
                basis.updated_at_ns = basis.updated_at_ns.max(at_ns);
            })
            .or_insert(LevelBasis {
                offset: observed_offset,
                updated_at_ns: at_ns,
            });
    }

    fn corrected_level(&self, source: &str, level: f64) -> f64 {
        self.level_basis_by_source
            .get(source)
            .map_or(level, |basis| level + basis.offset)
    }

    fn consensus_direction(&self, at_ns: i64) -> f64 {
        let contract = self.contract;
        let effective_reliability = self.effective_reliabilities(at_ns);
        let (weighted, weight) =
            self.sources
                .iter()
                .fold((0.0, 0.0), |(sum, w), (source_id, source)| {
                    let reliability = effective_reliability[source_id];
                    let translated = source.signed_voice
                        * static_source_payoff_sign(contract, source_id.as_str());
                    (sum + reliability * translated, w + reliability)
                });
        if weight > 0.0 {
            (weighted / weight).clamp(-1.0, 1.0)
        } else {
            self.last_consensus_direction
        }
    }

    /// Give each shared-cause family one reliability budget while retaining a
    /// strictly positive share for every instrument/source inside the family.
    fn effective_reliabilities(&self, at_ns: i64) -> BTreeMap<String, f64> {
        let raw = self
            .sources
            .iter()
            .map(|(source_id, source)| (source_id.clone(), source.reliability(at_ns)))
            .collect::<BTreeMap<_, _>>();
        let mut family_totals = BTreeMap::<String, (f64, f64)>::new();
        for (source_id, reliability) in &raw {
            let family = self.source_family_by_id.get(source_id).unwrap_or(source_id);
            let entry = family_totals.entry(family.clone()).or_default();
            entry.0 += reliability;
            entry.1 = entry.1.max(*reliability);
        }
        raw.into_iter()
            .map(|(source_id, reliability)| {
                let family = self
                    .source_family_by_id
                    .get(&source_id)
                    .unwrap_or(&source_id);
                let (total, budget) = family_totals[family];
                let effective = if total > 0.0 {
                    reliability * budget / total
                } else {
                    RELIABILITY_FLOOR
                };
                (source_id, effective.max(f64::MIN_POSITIVE))
            })
            .collect()
    }

    fn snapshot(
        &mut self,
        at_ns: i64,
        features: &[(String, f64)],
        quotes: Option<&ExecutableQuotes>,
        math: &MathOutput,
    ) -> FusionSnapshot {
        if let Some(quotes) = quotes {
            self.last_quotes = Some(quotes.clone());
        }
        let mut voices = Vec::with_capacity(self.sources.len());
        let mut weighted_score = 0.0;
        let mut weight = 0.0;
        let mut disagreement = 0.0;
        let mut fast_burst = 0.0;
        let mut fast_same = 0.0;
        let mut fast_intensity = 0.0;
        let mut level_sum = 0.0;
        let mut level_weight = 0.0;
        let mut probability_sum = 0.0;
        let mut probability_weight = 0.0;
        let mut flow_sum = 0.0;
        let mut flow_weight = 0.0;
        let contract = self.contract;
        let contract_clock = contract.map(|frame| contract_clock(frame, at_ns));
        let effective_reliability = self.effective_reliabilities(at_ns);
        for (source_id, source) in &self.sources {
            let reliability = effective_reliability[source_id];
            let (raw_direct, raw_inverse, raw_oriented, direct_weight, inverse_weight) =
                source.oriented_scores();
            let raw_horizons = source.horizon_voices(direct_weight, inverse_weight);
            let horizon_oriented = if raw_horizons.is_empty() {
                raw_oriented
            } else {
                raw_horizons
                    .iter()
                    .enumerate()
                    .map(|(index, horizon)| {
                        let recency_weight = 1.0 / (1.0 + index as f64);
                        recency_weight
                            * if source.prefer_direct {
                                horizon.direct_score
                            } else {
                                horizon.inverse_score
                            }
                    })
                    .sum::<f64>()
                    / raw_horizons
                        .iter()
                        .enumerate()
                        .map(|(index, _)| 1.0 / (1.0 + index as f64))
                        .sum::<f64>()
            };
            let source_payoff_sign = static_source_payoff_sign(contract, source_id);
            let direct_score = source_payoff_sign * raw_direct;
            let inverse_score = source_payoff_sign * raw_inverse;
            let oriented =
                source_payoff_sign * 0.60_f64.mul_add(raw_oriented, 0.40 * horizon_oriented);
            let intensity = source.intensity_10ms(at_ns);
            let fast_multiplier = 1.0 + 0.25 * intensity + 0.10 * source.burst_10ms;
            let clock_multiplier = clock_expert_multiplier(contract_clock.as_ref(), source.kind);
            weighted_score += reliability * oriented * fast_multiplier * clock_multiplier;
            weight += reliability;
            disagreement += reliability * (oriented - self.last_consensus_direction).powi(2);
            fast_burst += reliability * source.burst_10ms;
            fast_same += reliability * source.same_receive_10ms;
            fast_intensity += reliability * intensity;
            match (source.kind, source.last_value) {
                (VoiceKind::Level, Some(level))
                    if level > 0.0 && !source_id.starts_with("predicted-official:") =>
                {
                    level_sum += reliability * self.corrected_level(source_id, level);
                    level_weight += reliability;
                }
                (VoiceKind::Probability, Some(probability))
                    if source_id.starts_with("prediction:") =>
                {
                    let probability = if source_payoff_sign > 0.0 {
                        probability
                    } else {
                        1.0 - probability
                    };
                    probability_sum += reliability * probability.clamp(0.0, 1.0);
                    probability_weight += reliability;
                }
                (VoiceKind::Flow, _) => {
                    flow_sum += reliability * oriented * clock_multiplier;
                    flow_weight += reliability;
                }
                _ => {}
            }
            voices.push(SourceVoice {
                source_id: source_id.clone(),
                direct_score,
                inverse_score,
                direct_weight,
                inverse_weight,
                reliability,
                age_ns: if source.observed {
                    at_ns.saturating_sub(source.last_effective_at_ns).max(0)
                } else {
                    i64::MAX
                },
                interval_width: source.interval_width,
                burst_10ms: source.burst_10ms,
                same_receive_10ms: source.same_receive_10ms,
                intensity_10ms: intensity,
                horizon_voices: raw_horizons
                    .into_iter()
                    .map(|mut horizon| {
                        horizon.direct_score *= source_payoff_sign;
                        horizon.inverse_score *= source_payoff_sign;
                        horizon
                    })
                    .collect(),
            });
        }
        voices.sort_by(|left, right| left.source_id.cmp(&right.source_id));
        let score = if weight > 0.0 {
            weighted_score / weight
        } else {
            self.last_consensus_direction
        };
        self.last_consensus_direction = score;
        let disagreement = if weight > 0.0 {
            (disagreement / weight).sqrt().clamp(0.0, 2.0)
        } else {
            1.0
        };
        let family_count = self
            .sources
            .keys()
            .map(|source_id| self.source_family_by_id.get(source_id).unwrap_or(source_id))
            .collect::<BTreeSet<_>>()
            .len();
        let missingness = if family_count == 0 {
            1.0
        } else {
            (1.0 - effective_reliability.values().sum::<f64>() / family_count as f64)
                .clamp(0.0, 1.0)
        };
        let model_uncertainty = math.uncertainty.total_variance().sqrt();
        let uncertainty =
            (0.45 * disagreement + 0.35 * missingness + 0.20 * model_uncertainty).clamp(0.0, 4.0);

        let primary_level = if level_weight > 0.0 {
            Some(level_sum / level_weight)
        } else {
            feature_level(features)
        };
        if let (Some(previous), Some(current)) = (self.last_primary_level, primary_level)
            && previous > 0.0
            && current > 0.0
            && (current / previous).ln().abs() >= 0.0005
        {
            self.last_jump_ns = Some(at_ns);
        }
        if primary_level.is_some() {
            self.last_primary_level = primary_level;
        }
        let remaining_s = contract.map_or(DEFAULT_CONTRACT_SECONDS, |frame| {
            (frame.end_ns.saturating_sub(at_ns) as f64 / NANOS_PER_SECOND).max(0.0)
        });
        let total_s = contract.map_or(DEFAULT_CONTRACT_SECONDS, |frame| {
            frame.start_ns.map_or(DEFAULT_CONTRACT_SECONDS, |start| {
                frame.end_ns.saturating_sub(start).max(1) as f64 / NANOS_PER_SECOND
            })
        });
        let current_quotes = quotes.or(self.last_quotes.as_ref());
        let kalshi_probability = current_quotes.map_or(f64::NAN, |book| {
            (book.yes_bid.raw() + book.yes_ask.raw()) as f64 / 2_000_000.0
        });
        // The swing engine's U path is a basis-corrected BTC level in level
        // units, not a settlement classifier score. Reflect inverse contracts
        // around their strike so increasing U always means increasing YES
        // value while retaining dollar-scale amplitudes and jet units.
        let underlying_coordinate = primary_level.map_or(f64::NAN, |level| {
            contract.map_or(level, |frame| {
                if frame.comparison.yes_is_upside() {
                    level
                } else {
                    let target = frame.target_micros as f64 / 1_000_000.0;
                    2.0 * target - level
                }
            })
        });
        let points_per_unit = self.local_points_per_unit(
            primary_level,
            kalshi_probability,
            contract,
            remaining_s,
            math,
        );
        let external_probability = if probability_weight > 0.0 {
            probability_sum / probability_weight
        } else {
            math.fair_state
                .map_or(f64::NAN, |fair| fair.fair_probability)
        };
        let flow = if flow_weight > 0.0 {
            flow_sum / flow_weight
        } else {
            score
        };
        let incorporation = if kalshi_probability.is_finite() && external_probability.is_finite() {
            (1.0 - (kalshi_probability - external_probability).abs() * 2.0).clamp(0.0, 1.0)
        } else {
            (1.0 - disagreement).clamp(0.0, 1.0)
        };
        let friction_points = quotes.map_or(0.02, |book| {
            (book.yes_ask.raw() - book.yes_bid.raw()).max(0) as f64 / 1_000_000.0
        });
        let seconds_since_jump = self.last_jump_ns.map_or(10_000.0, |jump| {
            at_ns.saturating_sub(jump).max(0) as f64 / NANOS_PER_SECOND
        });
        let denominator = weight.max(RELIABILITY_FLOOR);
        let burst = fast_burst / denominator;
        let same = fast_same / denominator;
        let intensity = fast_intensity / denominator;
        let fast_clock = contract_clock.as_ref().map_or(1.0, |clock| {
            0.75 + 0.5 * clock.elapsed_fraction
                + 0.25
                    * observation_progress(
                        clock.observed_close_observation_count,
                        clock.final_close_observation_count,
                    )
        });
        let fast_direction = (score * fast_clock * (1.0 + intensity + 0.5 * burst)).tanh();
        let fade = (1.0 + flow.abs() - score.abs()).clamp(0.05, 4.0);
        let u_sample_at_ns = self.pending_underlying_sample_at_ns.take();
        let k_sample_at_ns = self.pending_kalshi_crowd_sample_at_ns.take();
        let g_sample_at_ns = self.pending_external_crowd_sample_at_ns.take();

        FusionSnapshot {
            swing: Snapshot {
                t_ns: at_ns,
                u: underlying_coordinate,
                u_sample_at_ns,
                k_prob: kalshi_probability,
                k_sample_at_ns,
                g_prob: external_probability,
                g_sample_at_ns,
                flow: Flow {
                    signed_1s: flow,
                    fade,
                },
                fast_direction,
                burst_10ms: burst,
                same_receive_10ms: same,
                intensity_10ms: intensity,
                uncertainty,
                seconds_since_jump,
                hawkes_branching: (0.85 * intensity + 0.15 * burst).clamp(0.0, 0.99),
                incorporation,
                points_per_unit,
                friction_points,
                remaining_s,
                total_s,
                bounds: Bounds {
                    execution_available: quotes.is_some(),
                    budget_frac: 1.0,
                },
            },
            voices,
            uncertainty,
            contract_clock,
        }
    }

    fn local_points_per_unit(
        &mut self,
        primary_level: Option<f64>,
        kalshi_probability: f64,
        contract: Option<ContractFrame>,
        remaining_s: f64,
        math: &MathOutput,
    ) -> f64 {
        let formula_gamma = primary_level
            .zip(contract)
            .filter(|(level, frame)| *level > 0.0 && frame.target_micros > 0)
            .map_or(1.0e-4, |(level, frame)| {
                let target = frame.target_micros as f64 / 1_000_000.0;
                let sigma_relative_per_root_second =
                    math.dynamics
                        .map_or(0.0025 / DEFAULT_CONTRACT_SECONDS.sqrt(), |dynamics| {
                            dynamics.effective_volatility_per_root_second.abs()
                                / target.max(f64::EPSILON)
                        });
                let width =
                    (sigma_relative_per_root_second * remaining_s.max(0.001).sqrt()).max(1e-8);
                let z = (level / target).ln() / width;
                standard_normal_density(z) / (level * width)
            })
            .clamp(1.0e-9, 0.05);

        if self.pending_kalshi_crowd_sample_at_ns.is_some()
            && let Some(level) = primary_level.filter(|level| *level > 0.0)
            && kalshi_probability.is_finite()
        {
            if let Some((previous_level, previous_probability)) = self.last_gamma_pair {
                let level_move = (level - previous_level).abs();
                if level_move >= 0.01 {
                    let observed = ((kalshi_probability - previous_probability).abs() / level_move)
                        .clamp(1.0e-9, 0.05);
                    self.measured_points_per_unit =
                        Some(self.measured_points_per_unit.map_or(observed, |previous| {
                            0.85_f64.mul_add(previous, 0.15 * observed)
                        }));
                    self.measured_gamma_samples = self.measured_gamma_samples.saturating_add(1);
                }
            }
            self.last_gamma_pair = Some((level, kalshi_probability));
        }
        self.measured_points_per_unit
            .map_or(formula_gamma, |measured| {
                let measured_share =
                    (f64::from(self.measured_gamma_samples) / 20.0).clamp(0.0, 1.0);
                measured_share.mul_add(measured, (1.0 - measured_share) * formula_gamma)
            })
    }
}

fn standard_normal_density(value: f64) -> f64 {
    (-0.5 * value * value).exp() / (2.0 * std::f64::consts::PI).sqrt()
}

fn static_source_payoff_sign(contract: Option<ContractFrame>, source_id: &str) -> f64 {
    if source_id == "kalshi:belief"
        || source_id.starts_with("model:settlement")
        || source_id == "model:turning"
        || source_id.starts_with("model:flow:kalshi-public")
        || source_id.starts_with("trade:kalshi-public")
    {
        1.0
    } else {
        contract.map_or(1.0, |frame| {
            if frame.comparison.yes_is_upside() {
                1.0
            } else {
                -1.0
            }
        })
    }
}

fn contract_clock(frame: ContractFrame, at_ns: i64) -> ContractClock {
    let opening_average_start_ns = frame.start_ns;
    let opening_average_end_ns = frame
        .start_ns
        .map(|start| start.saturating_add(frame.averaging_ns));
    let closing_average_start_ns = frame.end_ns.saturating_sub(frame.averaging_ns);
    let pre_close_average_start_ns = closing_average_start_ns.saturating_sub(frame.averaging_ns);
    let phase = if frame
        .formal_expiration_ns
        .is_some_and(|expiration| at_ns >= expiration)
    {
        ContractPhase::FormallyExpired
    } else if frame
        .result_received_ns
        .is_some_and(|result_received| at_ns >= result_received)
    {
        ContractPhase::Resolved
    } else if at_ns >= frame.end_ns {
        ContractPhase::AwaitingResult
    } else if at_ns >= closing_average_start_ns {
        ContractPhase::ClosingAverage
    } else if at_ns >= pre_close_average_start_ns {
        ContractPhase::PreCloseAverage
    } else if frame.start_ns.is_some_and(|start| at_ns < start) {
        ContractPhase::PreOpen
    } else if opening_average_end_ns.is_some_and(|end| at_ns < end) {
        ContractPhase::OpeningReference
    } else {
        ContractPhase::Path
    };
    let elapsed_ns = frame
        .start_ns
        .map_or(0, |start| at_ns.saturating_sub(start).max(0));
    let elapsed_fraction = frame.start_ns.map_or(0.0, |start| {
        let duration_ns = frame.end_ns.saturating_sub(start).max(1) as f64;
        (elapsed_ns as f64 / duration_ns).clamp(0.0, 1.0)
    });
    ContractClock {
        start_ns: frame.start_ns,
        opening_average_start_ns,
        opening_average_end_ns,
        closing_average_start_ns,
        closing_average_end_ns: frame.end_ns,
        trade_close_ns: frame.end_ns,
        expected_determination_ns: frame.expected_determination_ns,
        latest_determination_ns: frame.latest_determination_ns,
        formal_expiration_ns: frame.formal_expiration_ns,
        settlement_timer_ns: frame.settlement_timer_ns,
        result_received_ns: frame.result_received_ns,
        phase,
        tau_trade_ns: frame.end_ns.saturating_sub(at_ns).max(0),
        tau_average_start_ns: closing_average_start_ns.saturating_sub(at_ns),
        tau_average_end_ns: frame.end_ns.saturating_sub(at_ns),
        tau_determine_ns: frame
            .expected_determination_ns
            .map(|expected| expected.saturating_sub(at_ns)),
        tau_expire_ns: frame
            .formal_expiration_ns
            .map(|expiration| expiration.saturating_sub(at_ns)),
        elapsed_ns,
        elapsed_fraction,
        remaining_to_close_ns: frame.end_ns.saturating_sub(at_ns).max(0),
        final_open_observation_count: frame.final_open_observation_count,
        observed_open_observation_count: frame.observed_open_observation_count,
        open_observations_left: frame
            .final_open_observation_count
            .saturating_sub(frame.observed_open_observation_count),
        final_close_observation_count: frame.final_close_observation_count,
        observed_close_observation_count: frame.observed_close_observation_count,
        close_observations_left: frame
            .final_close_observation_count
            .saturating_sub(frame.observed_close_observation_count),
    }
}

fn observation_progress(observed: u32, final_count: u32) -> f64 {
    if final_count == 0 {
        0.0
    } else {
        (f64::from(observed.min(final_count)) / f64::from(final_count)).clamp(0.0, 1.0)
    }
}

/// Smooth lifecycle interactions for every expert. These are multipliers, not
/// permissions: no clock value can turn a source off or make its weight zero.
fn clock_expert_multiplier(clock: Option<&ContractClock>, kind: VoiceKind) -> f64 {
    let Some(clock) = clock else {
        return 1.0;
    };
    let elapsed = clock.elapsed_fraction;
    let close_progress = observation_progress(
        clock.observed_close_observation_count,
        clock.final_close_observation_count,
    );
    match kind {
        VoiceKind::Level => 0.75 + 0.50 * elapsed + 0.25 * close_progress,
        VoiceKind::Probability => 0.85 + 0.30 * elapsed + 0.35 * close_progress,
        VoiceKind::Flow => 1.15 - 0.25 * elapsed + 0.15 * close_progress,
    }
}

fn feature_level(features: &[(String, f64)]) -> Option<f64> {
    [
        "kalshi_pyth_btc_usd",
        "public_mesh_simple_mid",
        "official_brti",
    ]
    .into_iter()
    .find_map(|wanted| {
        features
            .iter()
            .find(|(name, value)| name == wanted && value.is_finite() && *value > 0.0)
            .map(|(_, value)| *value)
    })
    .or_else(|| {
        features
            .iter()
            .find(|(name, value)| {
                name.starts_with("leader_")
                    && name.ends_with("_mid")
                    && value.is_finite()
                    && *value > 0.0
            })
            .map(|(_, value)| *value)
    })
}

#[derive(Debug, Clone, Copy)]
pub struct TargetSizing {
    pub preferred_full_scale_funds_micros: i64,
    pub minimum_order: CountMicros,
    pub maximum_order: CountMicros,
    pub quantity_increment: CountMicros,
}

#[derive(Debug, Clone)]
pub struct StrategyPlan {
    pub strategic_target: StrategicTarget,
    pub swing_output: TargetOutput,
    pub selected: ActionProposal,
}

pub struct FlagshipStrategy {
    swing: SwingCore,
    fusion: FusionState,
    sizing: TargetSizing,
}

impl FlagshipStrategy {
    pub fn new(sizing: TargetSizing) -> Self {
        Self::new_with_sources(sizing, Vec::new())
    }

    pub fn new_with_sources(sizing: TargetSizing, source_ids: Vec<String>) -> Self {
        Self {
            swing: SwingCore::new(dms_swing::Config::default()),
            fusion: FusionState::with_sources(source_ids),
            sizing,
        }
    }

    pub fn plan(
        &mut self,
        at_ns: i64,
        observation: Option<&Observation>,
        features: &[(String, f64)],
        quotes: Option<&ExecutableQuotes>,
        math: &MathOutput,
        position: &PositionSnapshot,
    ) -> StrategyPlan {
        self.fusion.ingest_health(&math.lane_health);
        self.fusion.ingest(observation, at_ns);
        if observation.is_some() {
            self.fusion.ingest_math(math, at_ns, observation);
        }
        let fused = self.fusion.snapshot(at_ns, features, quotes, math);
        let swing_output = self.swing.step(&fused.swing);
        let side = if swing_output.side >= 0 {
            Side::Yes
        } else {
            Side::No
        };
        let reference_price = entry_price(side, quotes.or(self.fusion.last_quotes.as_ref()))
            .unwrap_or_else(|| PriceMicros::new(500_000).expect("midpoint price is valid"));
        let desired_abs = desired_quantity(
            swing_output.q_target.abs(),
            self.sizing.preferred_full_scale_funds_micros,
            reference_price,
            self.sizing.minimum_order,
            self.sizing.quantity_increment,
        );
        let desired_signed = match side {
            Side::Yes => desired_abs.raw(),
            Side::No => desired_abs.raw().saturating_neg(),
        };
        let actual_signed = position.yes.raw().saturating_sub(position.no.raw());
        let residual_signed = desired_signed.saturating_sub(actual_signed);
        let expression = match swing_output.expression {
            Expression::Maker => ExecutionPreference::Maker,
            Expression::Taker => ExecutionPreference::Taker,
        };
        let strategic_target = StrategicTarget {
            signed_scale: swing_output.q_target,
            side,
            desired_signed_count_micros: desired_signed,
            actual_signed_count_micros: actual_signed,
            residual_signed_count_micros: residual_signed,
            turn_probability: swing_output.p_turn,
            uncertainty: fused.uncertainty,
            expression,
            contract_clock: fused.contract_clock,
            active_source_count: fused.voices.len() as u32,
            source_voices: fused.voices,
        };
        let selected = select_residual_action(
            &strategic_target,
            &swing_output,
            quotes,
            position,
            self.sizing,
        );
        StrategyPlan {
            strategic_target,
            swing_output,
            selected,
        }
    }

    /// Continue executing an already-made strategic decision after an order,
    /// fill, cancellation, or position update. This deliberately does not
    /// advance fusion or the swing engine: execution feedback changes only
    /// the residual needed to reach the causal target that produced the
    /// reversal.
    #[must_use]
    pub fn continue_plan(
        &self,
        prior: &StrategyPlan,
        quotes: Option<&ExecutableQuotes>,
        position: &PositionSnapshot,
    ) -> StrategyPlan {
        let mut strategic_target = prior.strategic_target.clone();
        strategic_target.actual_signed_count_micros =
            position.yes.raw().saturating_sub(position.no.raw());
        strategic_target.residual_signed_count_micros = strategic_target
            .desired_signed_count_micros
            .saturating_sub(strategic_target.actual_signed_count_micros);
        let mut swing_output = prior.swing_output.clone();
        // The urgency/expression belongs to the original flip, but a residual
        // continuation is not a second independent flip.
        swing_output.flip = None;
        let mut selected = select_residual_action(
            &strategic_target,
            &swing_output,
            quotes.or(self.fusion.last_quotes.as_ref()),
            position,
            self.sizing,
        );
        selected
            .reason_codes
            .push("synchronous_authoritative_residual_continuation".to_owned());
        StrategyPlan {
            strategic_target,
            swing_output,
            selected,
        }
    }
}

fn desired_quantity(
    scale: f64,
    preferred_funds_micros: i64,
    price: PriceMicros,
    minimum: CountMicros,
    increment: CountMicros,
) -> CountMicros {
    if !scale.is_finite() || scale <= 0.0 || preferred_funds_micros <= 0 {
        return CountMicros::ZERO;
    }
    let unrounded = scale * preferred_funds_micros as f64 * 1_000_000.0 / price.raw().max(1) as f64;
    let increment_raw = increment.raw().max(1);
    let units = (unrounded / increment_raw as f64).round().max(1.0);
    let raw = (units * increment_raw as f64).min(i64::MAX as f64).round() as i64;
    CountMicros::new(raw.max(minimum.raw())).unwrap_or(minimum)
}

fn entry_price(side: Side, quotes: Option<&ExecutableQuotes>) -> Option<PriceMicros> {
    quotes.map(|quotes| match side {
        Side::Yes => quotes.yes_ask,
        Side::No => quotes.no_ask,
    })
}

fn select_residual_action(
    target: &StrategicTarget,
    swing: &TargetOutput,
    quotes: Option<&ExecutableQuotes>,
    position: &PositionSnapshot,
    sizing: TargetSizing,
) -> ActionProposal {
    let target_abs = target.desired_signed_count_micros.saturating_abs();
    let revision = format!("target:{:?}:{target_abs}", target.side).to_ascii_lowercase();
    let mut reasons = vec![
        format!("signed_scale={:.6}", target.signed_scale),
        format!(
            "desired_signed_count_micros={}",
            target.desired_signed_count_micros
        ),
        format!(
            "residual_signed_count_micros={}",
            target.residual_signed_count_micros
        ),
        format!("active_sources={}", target.active_source_count),
        format!("uncertainty={:.6}", target.uncertainty),
        format!("p_turn={:.6}", target.turn_probability),
    ];
    if swing.flip.is_some_and(|flip| flip.stop_flip) {
        reasons.push("direct_adverse_stop_flip".to_owned());
    } else if swing.flip.is_some() {
        reasons.push("multi_lane_turn_flip".to_owned());
    }
    let hold = |reason: &str, mut reasons: Vec<String>| {
        reasons.push(reason.to_owned());
        ActionProposal {
            action: ActionKind::Hold,
            side: Some(target.side),
            quantity: CountMicros::ZERO,
            limit_price: None,
            expected_net_value_micros: 0,
            expected_shortfall_micros: 0,
            impulse_ids: vec![revision.clone()],
            reason_codes: reasons,
        }
    };
    let Some(quotes) = quotes else {
        return hold("execution_book_unavailable_target_retained", reasons);
    };

    let (
        same_held,
        same_pending,
        same_pending_reduction,
        wrong_held,
        wrong_pending,
        wrong_pending_reduction,
        entry_bid,
        entry_ask,
        same_exit_bid,
        wrong_exit_bid,
    ) = match target.side {
        Side::Yes => (
            position.yes,
            position.pending_yes,
            position.pending_yes_reduction,
            position.no,
            position.pending_no,
            position.pending_no_reduction,
            quotes.yes_bid,
            quotes.yes_ask,
            quotes.yes_bid,
            quotes.no_bid,
        ),
        Side::No => (
            position.no,
            position.pending_no,
            position.pending_no_reduction,
            position.yes,
            position.pending_yes,
            position.pending_yes_reduction,
            quotes.no_bid,
            quotes.no_ask,
            quotes.no_bid,
            quotes.yes_bid,
        ),
    };
    let wrong_close_residual = wrong_held
        .raw()
        .saturating_sub(wrong_pending_reduction.raw());
    if wrong_close_residual > 0 {
        let quantity = CountMicros::new(wrong_close_residual.min(sizing.maximum_order.raw()))
            .unwrap_or(CountMicros::ZERO);
        let (action, side) = match target.side {
            Side::Yes => (ActionKind::ExitNo, Side::No),
            Side::No => (ActionKind::ExitYes, Side::Yes),
        };
        reasons.push("paired_transition_close_wrong_side".to_owned());
        return proposal(
            action,
            side,
            quantity,
            wrong_exit_bid,
            &revision,
            reasons,
            target,
        );
    }
    if !wrong_pending_reduction.is_zero() {
        return hold("wrong_side_close_already_working", reasons);
    }
    if !wrong_pending.is_zero() {
        return hold("cancel_wrong_side_pending_before_open", reasons);
    }

    let desired = target_abs;
    let effective_same_held = same_held.raw().saturating_sub(same_pending_reduction.raw());
    if effective_same_held > desired {
        let excess = effective_same_held
            .saturating_sub(desired)
            .min(sizing.maximum_order.raw());
        let quantity = CountMicros::new(excess).unwrap_or(CountMicros::ZERO);
        let action = match target.side {
            Side::Yes => ActionKind::ReduceYes,
            Side::No => ActionKind::ReduceNo,
        };
        reasons.push("target_residual_reduce".to_owned());
        return proposal(
            action,
            target.side,
            quantity,
            same_exit_bid,
            &revision,
            reasons,
            target,
        );
    }
    if !same_pending_reduction.is_zero() {
        return hold("same_side_reduction_already_working", reasons);
    }
    let committed = effective_same_held.saturating_add(same_pending.raw());
    if committed > desired {
        return hold("cancel_excess_pending_target_order", reasons);
    }
    let residual = desired.saturating_sub(committed);
    if residual < sizing.minimum_order.raw() {
        return hold("target_residual_satisfied", reasons);
    }
    let capacity = position
        .remaining_side_capacity(target.side)
        .raw()
        .min(position.remaining_capacity().raw());
    let quantity_raw = residual.min(sizing.maximum_order.raw()).min(capacity)
        / sizing.quantity_increment.raw().max(1)
        * sizing.quantity_increment.raw().max(1);
    if quantity_raw < sizing.minimum_order.raw() || position.remaining_capital_micros <= 0 {
        return hold("exchange_capacity_residual_retained", reasons);
    }
    let quantity = CountMicros::new(quantity_raw).unwrap_or(CountMicros::ZERO);
    let maker = swing.expression == Expression::Maker && entry_bid.raw() > 0;
    let (action, price) = match (target.side, maker) {
        (Side::Yes, true) => (ActionKind::PostYesMaker, entry_bid),
        (Side::No, true) => (ActionKind::PostNoMaker, entry_bid),
        (Side::Yes, false) => (ActionKind::BuyYesTaker, entry_ask),
        (Side::No, false) => (ActionKind::BuyNoTaker, entry_ask),
    };
    reasons.push(
        if maker {
            "maker_first_target_residual"
        } else {
            "urgent_taker_target_residual"
        }
        .to_owned(),
    );
    proposal(
        action,
        target.side,
        quantity,
        price,
        &revision,
        reasons,
        target,
    )
}

fn proposal(
    action: ActionKind,
    side: Side,
    quantity: CountMicros,
    price: PriceMicros,
    revision: &str,
    reasons: Vec<String>,
    target: &StrategicTarget,
) -> ActionProposal {
    ActionProposal {
        action,
        side: Some(side),
        quantity,
        limit_price: Some(price),
        expected_net_value_micros: (target.signed_scale.abs() * 10_000.0).round() as i64,
        expected_shortfall_micros: (target.uncertainty * 10_000.0).round() as i64,
        impulse_ids: vec![revision.to_owned()],
        reason_codes: reasons,
    }
}

#[cfg(test)]
mod tests {
    use dms_domain::{CountMicros, PriceMicros};
    use dms_math::evidence::InventoryState;
    use dms_math::{MathOutput, PublicTradeDirection, PublicTradeFeatureSnapshot};

    use super::*;

    fn position() -> PositionSnapshot {
        PositionSnapshot {
            yes: CountMicros::ZERO,
            no: CountMicros::ZERO,
            pending_yes: CountMicros::ZERO,
            pending_no: CountMicros::ZERO,
            pending_yes_reduction: CountMicros::ZERO,
            pending_no_reduction: CountMicros::ZERO,
            maximum_yes: CountMicros::new(10_000_000).unwrap(),
            maximum_no: CountMicros::new(10_000_000).unwrap(),
            maximum_aggregate: CountMicros::new(10_000_000).unwrap(),
            remaining_capital_micros: 10_000_000,
        }
    }

    fn quotes() -> ExecutableQuotes {
        ExecutableQuotes {
            yes_bid: PriceMicros::new(490_000).unwrap(),
            yes_ask: PriceMicros::new(510_000).unwrap(),
            no_bid: PriceMicros::new(490_000).unwrap(),
            no_ask: PriceMicros::new(510_000).unwrap(),
        }
    }

    fn math() -> MathOutput {
        MathOutput {
            evidence: Vec::new(),
            model_version: "test".to_owned(),
            lane_health: Vec::new(),
            declines: Vec::new(),
            uncertainty: dms_domain::UncertaintyBudget::default(),
            fair_state: None,
            valuation: None,
            assessments: Vec::new(),
            dynamics: None,
            model_features: Vec::new(),
            public_trade_features: Vec::new(),
        }
    }

    #[test]
    fn ten_cent_dial_scales_quantity_instead_of_rejecting_it() {
        let sizing = TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        };
        let low = desired_quantity(
            0.5,
            sizing.preferred_full_scale_funds_micros,
            PriceMicros::new(500_000).unwrap(),
            sizing.minimum_order,
            sizing.quantity_increment,
        );
        let high = desired_quantity(
            1.5,
            sizing.preferred_full_scale_funds_micros,
            PriceMicros::new(500_000).unwrap(),
            sizing.minimum_order,
            sizing.quantity_increment,
        );
        assert_eq!(low.raw(), 100_000);
        assert_eq!(high.raw(), 300_000);
    }

    #[test]
    fn missing_book_retains_signed_target_and_source_voice() {
        let mut strategy = FlagshipStrategy::new(TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        });
        let window = Observation::MarketWindow {
            start_ns: Some(0),
            end_ns: 900_000_000_000,
            averaging_ns: 60_000_000_000,
            expected_determination_ns: Some(900_000_000_000),
            latest_determination_ns: None,
            formal_expiration_ns: None,
            settlement_timer_ns: None,
            target_micros: 100_000_000_000,
            final_observation_count: 60,
            comparison: dms_math::settlement::SettlementComparison::GreaterOrEqual,
        };
        strategy.plan(1, Some(&window), &[], None, &math(), &position());
        let trade = Observation::PublicTrade {
            source: "fast".to_owned(),
            trade_id: "1".to_owned(),
            received_at_ns: 2,
            price_micros: 100_100_000_000,
            quantity_micros: 1_000_000,
            direction: PublicTradeDirection::Buy,
            source_time_ns: None,
        };
        let plan = strategy.plan(2, Some(&trade), &[], None, &math(), &position());
        assert_ne!(plan.strategic_target.signed_scale, 0.0);
        assert_eq!(plan.strategic_target.active_source_count, 1);
        assert_eq!(plan.selected.action, ActionKind::Hold);
        assert!(
            plan.selected
                .reason_codes
                .iter()
                .any(|reason| { reason == "execution_book_unavailable_target_retained" })
        );
    }

    #[test]
    fn wrong_side_is_closed_before_opposite_entry() {
        let target = StrategicTarget {
            signed_scale: 1.0,
            side: Side::No,
            desired_signed_count_micros: -200_000,
            actual_signed_count_micros: 100_000,
            residual_signed_count_micros: -300_000,
            turn_probability: 0.9,
            uncertainty: 0.1,
            expression: ExecutionPreference::Taker,
            contract_clock: None,
            active_source_count: 1,
            source_voices: Vec::new(),
        };
        let mut held = position();
        held.yes = CountMicros::new(100_000).unwrap();
        let output = TargetOutput {
            q_target: -1.0,
            side: -1,
            p_turn: 0.9,
            lambda: 2.0,
            expression: Expression::Taker,
            flip: None,
            lanes: [dms_swing::LaneReading::default(); dms_swing::LANE_COUNT],
            friction_margin: 1.0,
        };
        let action = select_residual_action(
            &target,
            &output,
            Some(&quotes()),
            &held,
            TargetSizing {
                preferred_full_scale_funds_micros: 100_000,
                minimum_order: CountMicros::new(10_000).unwrap(),
                maximum_order: CountMicros::new(5_000_000).unwrap(),
                quantity_increment: CountMicros::new(10_000).unwrap(),
            },
        );
        assert_eq!(action.action, ActionKind::ExitYes);
        assert_eq!(action.quantity.raw(), 100_000);

        held.yes = CountMicros::ZERO;
        let continuation = select_residual_action(
            &target,
            &output,
            Some(&quotes()),
            &held,
            TargetSizing {
                preferred_full_scale_funds_micros: 100_000,
                minimum_order: CountMicros::new(10_000).unwrap(),
                maximum_order: CountMicros::new(5_000_000).unwrap(),
                quantity_increment: CountMicros::new(10_000).unwrap(),
            },
        );
        assert_eq!(continuation.action, ActionKind::BuyNoTaker);
        assert_eq!(continuation.quantity.raw(), 200_000);

        held.yes = CountMicros::new(100_000).unwrap();
        held.pending_yes_reduction = CountMicros::new(100_000).unwrap();
        let close_already_working = select_residual_action(
            &target,
            &output,
            Some(&quotes()),
            &held,
            TargetSizing {
                preferred_full_scale_funds_micros: 100_000,
                minimum_order: CountMicros::new(10_000).unwrap(),
                maximum_order: CountMicros::new(5_000_000).unwrap(),
                quantity_increment: CountMicros::new(10_000).unwrap(),
            },
        );
        assert_eq!(close_already_working.action, ActionKind::Hold);
        assert!(
            close_already_working
                .reason_codes
                .iter()
                .any(|reason| reason == "wrong_side_close_already_working")
        );
    }

    #[test]
    fn same_side_scale_down_uses_that_side_executable_bid() {
        let asymmetric = ExecutableQuotes {
            yes_bid: PriceMicros::new(400_000).unwrap(),
            yes_ask: PriceMicros::new(420_000).unwrap(),
            no_bid: PriceMicros::new(580_000).unwrap(),
            no_ask: PriceMicros::new(600_000).unwrap(),
        };
        let sizing = TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        };
        for (side, expected_action, expected_bid) in [
            (Side::Yes, ActionKind::ReduceYes, asymmetric.yes_bid),
            (Side::No, ActionKind::ReduceNo, asymmetric.no_bid),
        ] {
            let signed = if side == Side::Yes { 100_000 } else { -100_000 };
            let target = StrategicTarget {
                signed_scale: if side == Side::Yes { 1.0 } else { -1.0 },
                side,
                desired_signed_count_micros: signed,
                actual_signed_count_micros: signed.saturating_mul(2),
                residual_signed_count_micros: signed.saturating_neg(),
                turn_probability: 0.2,
                uncertainty: 0.1,
                expression: ExecutionPreference::Taker,
                contract_clock: None,
                active_source_count: 1,
                source_voices: Vec::new(),
            };
            let output = TargetOutput {
                q_target: target.signed_scale,
                side: if side == Side::Yes { 1 } else { -1 },
                p_turn: 0.2,
                lambda: 1.0,
                expression: Expression::Taker,
                flip: None,
                lanes: [dms_swing::LaneReading::default(); dms_swing::LANE_COUNT],
                friction_margin: 1.0,
            };
            let mut held = position();
            if side == Side::Yes {
                held.yes = CountMicros::new(200_000).unwrap();
            } else {
                held.no = CountMicros::new(200_000).unwrap();
            }
            let action = select_residual_action(&target, &output, Some(&asymmetric), &held, sizing);
            assert_eq!(action.action, expected_action);
            assert_eq!(action.limit_price, Some(expected_bid));
        }
    }

    #[test]
    fn configured_sources_and_exact_fast_bank_remain_active() {
        let sizing = TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        };
        let mut strategy = FlagshipStrategy::new_with_sources(
            sizing,
            vec!["mesh:never-connected".to_owned(), "trade:fast".to_owned()],
        );
        for (trade_id, at, price) in [
            ("a", 20_000_000, 100_000_000_000),
            ("b", 25_000_000, 100_020_000_000),
            ("c", 25_000_000, 100_030_000_000),
        ] {
            let trade = Observation::PublicTrade {
                source: "fast".to_owned(),
                trade_id: trade_id.to_owned(),
                received_at_ns: at,
                price_micros: price,
                quantity_micros: 1_000_000,
                direction: PublicTradeDirection::Buy,
                source_time_ns: None,
            };
            strategy.plan(at, Some(&trade), &[], None, &math(), &position());
        }
        let plan = strategy.plan(26_000_000, None, &[], None, &math(), &position());
        assert_eq!(plan.strategic_target.active_source_count, 2);
        let missing = plan
            .strategic_target
            .source_voices
            .iter()
            .find(|voice| voice.source_id == "mesh:never-connected")
            .unwrap();
        assert!(missing.reliability >= RELIABILITY_FLOOR);
        let fast = plan
            .strategic_target
            .source_voices
            .iter()
            .find(|voice| voice.source_id == "trade:fast")
            .unwrap();
        assert!(fast.burst_10ms > 0.0);
        assert!(fast.same_receive_10ms > 0.0);
        assert!(fast.intensity_10ms > 0.0);
        assert_eq!(
            fast.horizon_voices
                .iter()
                .map(|voice| voice.horizon_ns)
                .collect::<Vec<_>>(),
            HORIZONS_NS
        );
        assert!(fast.direct_weight >= ORIENTATION_FLOOR);
        assert!(fast.inverse_weight >= ORIENTATION_FLOOR);
        assert_ne!(fast.direct_score + fast.inverse_score, 0.0);
    }

    #[test]
    fn heartbeat_ages_cached_math_without_relearning_or_refreshing_it() {
        let mut strategy = FlagshipStrategy::new(TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        });
        let mut output = math();
        output.public_trade_features = vec![PublicTradeFeatureSnapshot {
            source: "fast".to_owned(),
            correlation_tag: "fast".to_owned(),
            directional: true,
            age_ns: 0,
            signed_imbalance: 1.0,
            intensity_per_second: 2.0,
            acceleration_per_second2: 1.0,
            sweep: 0.5,
            cross_venue_arrival_order: 0.25,
        }];
        let trade = Observation::PublicTrade {
            source: "fast".to_owned(),
            trade_id: "first".to_owned(),
            received_at_ns: 100,
            price_micros: 100_000_000_000,
            quantity_micros: 1_000_000,
            direction: PublicTradeDirection::Buy,
            source_time_ns: Some(100),
        };
        strategy.plan(100, Some(&trade), &[], None, &output, &position());
        let before = strategy.fusion.sources["model:flow:fast"].clone();

        let unrelated = Observation::Inventory {
            inventory: InventoryState::FLAT,
        };
        let heartbeat = strategy.plan(200, Some(&unrelated), &[], None, &output, &position());
        let after = &strategy.fusion.sources["model:flow:fast"];
        assert_eq!(after.last_effective_at_ns, 100);
        assert_eq!(after.signed_voice, before.signed_voice);
        assert_eq!(
            after.orientation_correlation,
            before.orientation_correlation
        );
        let published = heartbeat
            .strategic_target
            .source_voices
            .iter()
            .find(|voice| voice.source_id == "model:flow:fast")
            .unwrap();
        assert_eq!(published.age_ns, 100);
    }

    #[test]
    fn unsigned_trade_cadence_cannot_manufacture_directional_flow() {
        let mut strategy = FlagshipStrategy::new(TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        });
        let mut output = math();
        output.public_trade_features = vec![PublicTradeFeatureSnapshot {
            source: "unsigned".to_owned(),
            correlation_tag: "unsigned".to_owned(),
            directional: false,
            age_ns: 0,
            signed_imbalance: 0.0,
            intensity_per_second: 12.0,
            acceleration_per_second2: 9.0,
            sweep: 0.0,
            cross_venue_arrival_order: 0.0,
        }];
        let trade = Observation::PublicTrade {
            source: "unsigned".to_owned(),
            trade_id: "unknown-side".to_owned(),
            received_at_ns: 100,
            price_micros: 100_000_000_000,
            quantity_micros: 1_000_000,
            direction: PublicTradeDirection::Unknown,
            source_time_ns: Some(100),
        };
        strategy.plan(100, Some(&trade), &[], None, &output, &position());
        let flow = &strategy.fusion.sources["model:flow:unsigned"];
        assert_eq!(flow.signed_voice, 0.0);
        assert!(flow.observed);
    }

    #[test]
    fn kalshi_native_flow_and_underlying_flow_keep_distinct_contract_orientation() {
        let mut fusion = FusionState {
            contract: Some(ContractFrame {
                start_ns: Some(0),
                end_ns: 900_000_000_000,
                averaging_ns: 60_000_000_000,
                expected_determination_ns: None,
                latest_determination_ns: None,
                formal_expiration_ns: None,
                settlement_timer_ns: None,
                target_micros: 100_000_000_000,
                comparison: SettlementComparison::LessOrEqual,
                final_open_observation_count: 60,
                observed_open_observation_count: 0,
                last_open_effective_ns: None,
                final_close_observation_count: 60,
                observed_close_observation_count: 0,
                result_received_ns: None,
            }),
            ..FusionState::default()
        };
        let feature = |source: &str| PublicTradeFeatureSnapshot {
            source: source.to_owned(),
            correlation_tag: source.to_owned(),
            directional: true,
            age_ns: 0,
            signed_imbalance: 1.0,
            intensity_per_second: 1.0,
            acceleration_per_second2: 0.0,
            sweep: 0.0,
            cross_venue_arrival_order: 0.0,
        };
        let mut output = math();
        output.public_trade_features = vec![feature("external"), feature("kalshi-public")];
        let trade = |source: &str, at_ns| Observation::PublicTrade {
            source: source.to_owned(),
            trade_id: format!("{source}-{at_ns}"),
            received_at_ns: at_ns,
            price_micros: 100_000_000_000,
            quantity_micros: 1_000_000,
            direction: PublicTradeDirection::Buy,
            source_time_ns: Some(at_ns),
        };
        let external = trade("external", 100);
        fusion.ingest_math(&output, 100, Some(&external));
        let kalshi = trade("kalshi-public", 101);
        fusion.ingest_math(&output, 101, Some(&kalshi));

        let snapshot = fusion.snapshot(101, &[], None, &math());
        let external = snapshot
            .voices
            .iter()
            .find(|voice| voice.source_id == "model:flow:external")
            .unwrap();
        let kalshi = snapshot
            .voices
            .iter()
            .find(|voice| voice.source_id == "model:flow:kalshi-public")
            .unwrap();
        assert!(external.direct_score < 0.0);
        assert!(kalshi.direct_score > 0.0);
        assert!((external.direct_score + kalshi.direct_score).abs() < 1e-12);
    }

    #[test]
    fn real_level_and_crowd_samples_are_consumed_once_per_event() {
        let mut fusion = FusionState::default();
        let leader = Observation::LeaderQuote {
            source: "leader-a".to_owned(),
            received_at_ns: 100,
            source_time_ns: Some(90),
            bid_price_micros: Some(99_999_000_000),
            ask_price_micros: Some(100_001_000_000),
            bid_quantity_micros: Some(1_000_000),
            ask_quantity_micros: Some(1_000_000),
            mid_price_micros: 100_000_000_000,
        };
        fusion.ingest_one(&leader, 100);
        let first = fusion.snapshot(100, &[], None, &math());
        assert_eq!(first.swing.u_sample_at_ns, Some(100));
        let cached = fusion.snapshot(101, &[], None, &math());
        assert_eq!(cached.swing.u_sample_at_ns, None);

        let kalshi = Observation::KalshiBook {
            yes_bids: vec![dms_math::BookLadderLevel {
                price: PriceMicros::new(490_000).unwrap(),
                quantity: CountMicros::new(1_000_000).unwrap(),
            }],
            no_bids: vec![dms_math::BookLadderLevel {
                price: PriceMicros::new(490_000).unwrap(),
                quantity: CountMicros::new(1_000_000).unwrap(),
            }],
            received_at_ns: Some(200),
            source_time_ns: Some(190),
        };
        fusion.ingest_one(&kalshi, 200);
        let crowd = fusion.snapshot(200, &[], Some(&quotes()), &math());
        assert_eq!(crowd.swing.k_sample_at_ns, Some(200));
        let unrelated = fusion.snapshot(201, &[], Some(&quotes()), &math());
        assert_eq!(unrelated.swing.k_sample_at_ns, None);

        fusion.ingest_one(&kalshi, 200);
        let second_real_frame = fusion.snapshot(202, &[], Some(&quotes()), &math());
        assert_eq!(second_real_frame.swing.k_sample_at_ns, Some(200));

        let prediction = Observation::PredictionMarketBook {
            source: "gemini".to_owned(),
            correlation_tag: "gemini-prediction".to_owned(),
            instrument: "btc-up".to_owned(),
            received_at_ns: 300,
            direction: PredictionDirection::Up,
            horizon_ns: 900_000_000_000,
            expiry_ns: 900_000_000_000,
            strike_micros: None,
            bid_probability_micros: Some(510_000),
            ask_probability_micros: Some(530_000),
            bid_quantity_micros: None,
            ask_quantity_micros: None,
            source_time_ns: Some(290),
        };
        fusion.ingest_one(&prediction, 300);
        let external = fusion.snapshot(300, &[], Some(&quotes()), &math());
        assert_eq!(external.swing.g_sample_at_ns, Some(300));
        let external_cached = fusion.snapshot(301, &[], Some(&quotes()), &math());
        assert_eq!(external_cached.swing.g_sample_at_ns, None);
    }

    #[test]
    fn direct_and_inverse_hypotheses_select_instead_of_cancel() {
        let mut expert = SourceExpert::new(VoiceKind::Flow, 0);
        expert.observed = true;
        expert.signed_voice = 0.8;
        expert.orientation_correlation = -0.25;
        expert.prefer_direct = false;

        let (_, _, selected, direct_weight, inverse_weight) = expert.oriented_scores();
        assert!(direct_weight > 0.0);
        assert!(inverse_weight > 0.0);
        assert!(selected < 0.0);
        assert_ne!(selected, 0.0);

        let horizons = expert.horizon_voices(direct_weight, inverse_weight);
        assert!(horizons.iter().all(|horizon| horizon.inverse_score < 0.0));
    }

    #[test]
    fn first_prediction_sample_speaks_and_shared_family_gets_one_positive_budget() {
        let mut fusion = FusionState::with_sources(vec![
            "prediction:gemini-prediction:configured-family".to_owned(),
        ]);
        for instrument in ["btc-up-5m", "btc-up-15m"] {
            fusion.ingest_one(
                &Observation::PredictionMarketBook {
                    source: "gemini".to_owned(),
                    correlation_tag: "gemini-prediction".to_owned(),
                    instrument: instrument.to_owned(),
                    received_at_ns: 100,
                    direction: PredictionDirection::Up,
                    horizon_ns: 900_000_000_000,
                    expiry_ns: 900_000_000_000,
                    strike_micros: None,
                    bid_probability_micros: Some(790_000),
                    ask_probability_micros: Some(810_000),
                    bid_quantity_micros: None,
                    ask_quantity_micros: None,
                    source_time_ns: Some(100),
                },
                100,
            );
        }

        assert!(
            !fusion
                .sources
                .contains_key("prediction:gemini-prediction:configured-family")
        );
        assert!(
            fusion
                .sources
                .values()
                .all(|source| source.signed_voice > 0.0)
        );
        let effective = fusion.effective_reliabilities(100);
        let family = effective
            .iter()
            .filter(|(source_id, _)| source_id.starts_with("prediction:gemini:"))
            .map(|(_, weight)| *weight)
            .collect::<Vec<_>>();
        assert_eq!(family.len(), 2);
        assert!(family.iter().all(|weight| *weight > 0.0));
        let raw_max = fusion
            .sources
            .values()
            .map(|source| source.reliability(100))
            .fold(0.0_f64, f64::max);
        assert!((family.iter().sum::<f64>() - raw_max).abs() < 1e-12);

        let mut single = FusionState::with_sources(vec![
            "prediction:gemini-prediction:configured-family".to_owned(),
        ]);
        single.ingest_one(
            &Observation::PredictionMarketBook {
                source: "gemini".to_owned(),
                correlation_tag: "gemini-prediction".to_owned(),
                instrument: "btc-up-5m".to_owned(),
                received_at_ns: 100,
                direction: PredictionDirection::Up,
                horizon_ns: 900_000_000_000,
                expiry_ns: 900_000_000_000,
                strike_micros: None,
                bid_probability_micros: Some(790_000),
                ask_probability_micros: Some(810_000),
                bid_quantity_micros: None,
                ask_quantity_micros: None,
                source_time_ns: Some(100),
            },
            100,
        );
        assert!((single.consensus_direction(100) - fusion.consensus_direction(100)).abs() < 1e-12);
        let single_uncertainty = single.snapshot(100, &[], None, &math()).uncertainty;
        let duplicated_uncertainty = fusion.snapshot(100, &[], None, &math()).uncertainty;
        assert!((single_uncertainty - duplicated_uncertainty).abs() < 1e-12);
    }

    #[test]
    fn underlying_path_stays_in_basis_corrected_level_units_with_local_gamma() {
        let mut fusion = FusionState::default();
        fusion.ingest_one(
            &Observation::MarketWindow {
                start_ns: Some(0),
                end_ns: 900_000_000_000,
                averaging_ns: 60_000_000_000,
                expected_determination_ns: None,
                latest_determination_ns: None,
                formal_expiration_ns: None,
                settlement_timer_ns: None,
                target_micros: 100_000_000_000,
                final_observation_count: 60,
                comparison: SettlementComparison::GreaterOrEqual,
            },
            1,
        );
        fusion.ingest_one(
            &Observation::OfficialRelay {
                value_micros: 100_000_000_000,
                effective_time_ns: Some(100),
                accumulator: None,
            },
            100,
        );
        let leader = |level_micros| Observation::LeaderQuote {
            source: "venue".to_owned(),
            received_at_ns: 100,
            source_time_ns: Some(100),
            bid_price_micros: Some(level_micros - 1_000_000),
            ask_price_micros: Some(level_micros + 1_000_000),
            bid_quantity_micros: Some(1_000_000),
            ask_quantity_micros: Some(1_000_000),
            mid_price_micros: level_micros,
        };
        fusion.ingest_one(&leader(100_010_000_000), 100);
        let aligned = fusion.snapshot(100, &[], None, &math());
        assert!((aligned.swing.u - 100_000.0).abs() < 1e-9);
        assert!(aligned.swing.points_per_unit > 0.0);
        assert!(aligned.swing.points_per_unit < 0.05);
        assert!((fusion.level_basis_by_source["leader:venue"].offset + 10.0).abs() < 1e-9);

        fusion.ingest_one(&leader(100_020_000_000), 101);
        let moved = fusion.snapshot(101, &[], None, &math());
        assert!(moved.swing.u > aligned.swing.u);
        assert!(moved.swing.u > 100_004.0 && moved.swing.u < 100_006.0);
    }

    #[test]
    fn ten_millisecond_features_use_receipt_clock_while_age_uses_source_clock() {
        let mut strategy = FlagshipStrategy::new(TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        });
        for (trade_id, source_time_ns) in [("first", 5_000_000), ("delayed", 4_000_000)] {
            let trade = Observation::PublicTrade {
                source: "clocked".to_owned(),
                trade_id: trade_id.to_owned(),
                received_at_ns: 20_000_000,
                price_micros: 100_000_000_000,
                quantity_micros: 1_000_000,
                direction: PublicTradeDirection::Buy,
                source_time_ns: Some(source_time_ns),
            };
            strategy.plan(20_000_000, Some(&trade), &[], None, &math(), &position());
        }
        let plan = strategy.plan(20_000_000, None, &[], None, &math(), &position());
        let voice = plan
            .strategic_target
            .source_voices
            .iter()
            .find(|voice| voice.source_id == "trade:clocked")
            .unwrap();
        assert!(voice.same_receive_10ms > 0.0);
        assert_eq!(voice.age_ns, 15_000_000);
        assert!(voice.direct_score > 0.0);
        assert!(voice.reliability >= RELIABILITY_FLOOR);
    }

    #[test]
    fn already_yes_oriented_turning_model_is_not_inverted_twice() {
        let mut fusion = FusionState {
            contract: Some(ContractFrame {
                start_ns: Some(0),
                end_ns: 900_000_000_000,
                averaging_ns: 60_000_000_000,
                expected_determination_ns: None,
                latest_determination_ns: None,
                formal_expiration_ns: None,
                settlement_timer_ns: None,
                target_micros: 100_000_000_000,
                comparison: SettlementComparison::LessOrEqual,
                final_open_observation_count: 60,
                observed_open_observation_count: 60,
                last_open_effective_ns: Some(59_000_000_000),
                final_close_observation_count: 60,
                observed_close_observation_count: 0,
                result_received_ns: None,
            }),
            ..FusionState::default()
        };
        fusion.blend_signal("model:turning", VoiceKind::Flow, 1, None, 0.8, 1.0);
        let snapshot = fusion.snapshot(1, &[], None, &math());
        let turning = snapshot
            .voices
            .iter()
            .find(|voice| voice.source_id == "model:turning")
            .unwrap();
        assert!(turning.direct_score > 0.0);
    }

    #[test]
    fn full_nine_hundred_second_contract_clock_has_all_required_slices() {
        const SECOND: i64 = 1_000_000_000;
        let frame = ContractFrame {
            start_ns: Some(0),
            end_ns: 900 * SECOND,
            averaging_ns: 60 * SECOND,
            expected_determination_ns: Some(902 * SECOND),
            latest_determination_ns: Some(950 * SECOND),
            formal_expiration_ns: Some(960 * SECOND),
            settlement_timer_ns: Some(30 * SECOND),
            target_micros: 100_000_000_000,
            comparison: SettlementComparison::GreaterOrEqual,
            final_open_observation_count: 60,
            observed_open_observation_count: 60,
            last_open_effective_ns: Some(59 * SECOND),
            final_close_observation_count: 60,
            observed_close_observation_count: 17,
            result_received_ns: None,
        };

        assert_eq!(contract_clock(frame, -1).phase, ContractPhase::PreOpen);
        assert_eq!(
            contract_clock(frame, 0).phase,
            ContractPhase::OpeningReference
        );
        assert_eq!(
            contract_clock(frame, 60 * SECOND).phase,
            ContractPhase::Path
        );
        for (elapsed, remaining) in [(300, 600), (600, 300), (720, 180)] {
            let clock = contract_clock(frame, elapsed * SECOND);
            assert_eq!(clock.phase, ContractPhase::Path);
            assert_eq!(clock.tau_trade_ns, remaining * SECOND);
        }
        assert_eq!(
            contract_clock(frame, 780 * SECOND).phase,
            ContractPhase::PreCloseAverage
        );
        let closing = contract_clock(frame, 840 * SECOND);
        assert_eq!(closing.phase, ContractPhase::ClosingAverage);
        assert_eq!(closing.tau_trade_ns, 60 * SECOND);
        assert_eq!(closing.close_observations_left, 43);
        let close = contract_clock(frame, 900 * SECOND);
        assert_eq!(close.phase, ContractPhase::AwaitingResult);
        assert_eq!(close.tau_trade_ns, 0);
        assert_eq!(
            contract_clock(frame, 902 * SECOND).tau_determine_ns,
            Some(0)
        );

        let resolved = ContractFrame {
            result_received_ns: Some(905 * SECOND),
            ..frame
        };
        assert_eq!(
            contract_clock(resolved, 905 * SECOND).phase,
            ContractPhase::Resolved
        );
        assert_eq!(
            contract_clock(resolved, 960 * SECOND).phase,
            ContractPhase::FormallyExpired
        );
    }

    #[test]
    fn inverse_contract_reflects_the_underlying_path_without_changing_units() {
        let run = |comparison| {
            let mut fusion = FusionState::default();
            let window = Observation::MarketWindow {
                start_ns: Some(0),
                end_ns: 900_000_000_000,
                averaging_ns: 60_000_000_000,
                expected_determination_ns: Some(900_000_000_000),
                latest_determination_ns: None,
                formal_expiration_ns: None,
                settlement_timer_ns: None,
                target_micros: 100_000_000_000,
                final_observation_count: 60,
                comparison,
            };
            fusion.ingest_one(&window, 1);
            let official = Observation::OfficialRelay {
                value_micros: 101_000_000_000,
                effective_time_ns: Some(2),
                accumulator: None,
            };
            fusion.ingest_one(&official, 2);
            fusion.snapshot(2, &[], None, &math()).swing.u
        };
        let direct = run(SettlementComparison::GreaterOrEqual);
        let inverse = run(SettlementComparison::LessOrEqual);
        assert_eq!(direct, 101_000.0);
        assert_eq!(inverse, 99_000.0);
        assert_eq!(direct - 100_000.0, 100_000.0 - inverse);
    }

    #[test]
    fn one_sided_kalshi_book_is_an_interval_voice() {
        let mut strategy = FlagshipStrategy::new(TargetSizing {
            preferred_full_scale_funds_micros: 100_000,
            minimum_order: CountMicros::new(10_000).unwrap(),
            maximum_order: CountMicros::new(5_000_000).unwrap(),
            quantity_increment: CountMicros::new(10_000).unwrap(),
        });
        let book = Observation::KalshiBook {
            yes_bids: vec![dms_math::BookLadderLevel {
                price: PriceMicros::new(420_000).unwrap(),
                quantity: CountMicros::new(1_000_000).unwrap(),
            }],
            no_bids: Vec::new(),
            received_at_ns: None,
            source_time_ns: None,
        };
        let plan = strategy.plan(1, Some(&book), &[], None, &math(), &position());
        let voice = plan
            .strategic_target
            .source_voices
            .iter()
            .find(|voice| voice.source_id == "kalshi:belief")
            .unwrap();
        assert!(voice.interval_width > 0.0);
        assert!(voice.reliability >= RELIABILITY_FLOOR);
        assert_ne!(plan.strategic_target.signed_scale, 0.0);
    }
}
