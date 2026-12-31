//! Transparent causal turn-model primitives.
//!
//! This module contains only event-time causal calculations. Hindsight labels
//! may be supplied to the offline calibration/evaluation functions, but no
//! type here can publish a target, order, fill, or mutation into live state.

use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::order_book::{ExecutableMarketState, ExecutablePath, ExecutionTier};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausalSample {
    pub receive_ns: u64,
    pub source_ns: Option<u64>,
    pub raw_value: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RobustEstimatorConfig {
    pub window_ns: u64,
    pub half_life_ns: u64,
    pub minimum_samples: usize,
    pub huber_delta: f64,
    pub maximum_condition_number: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CausalStateEstimate {
    pub level: Option<Decimal>,
    pub slope_per_second: Option<Decimal>,
    pub acceleration_per_second_squared: Option<Decimal>,
    pub covariance: Option<[[Decimal; 3]; 3]>,
    pub effective_samples: Decimal,
    pub condition_number: Option<Decimal>,
    pub oldest_age_ns: Option<u64>,
    pub newest_age_ns: Option<u64>,
    pub estimator_delay_ns: Option<u64>,
    pub valid: bool,
    pub invalid_reason: Option<String>,
}

impl CausalStateEstimate {
    fn invalid(
        reason: impl Into<String>,
        sample_count: usize,
        oldest_age_ns: Option<u64>,
        newest_age_ns: Option<u64>,
    ) -> Self {
        Self {
            level: None,
            slope_per_second: None,
            acceleration_per_second_squared: None,
            covariance: None,
            effective_samples: Decimal::from(sample_count),
            condition_number: None,
            oldest_age_ns,
            newest_age_ns,
            estimator_delay_ns: None,
            valid: false,
            invalid_reason: Some(reason.into()),
        }
    }
}

pub fn robust_irregular_estimate(
    samples: &[CausalSample],
    now_receive_ns: u64,
    config: &RobustEstimatorConfig,
) -> CausalStateEstimate {
    let cutoff = now_receive_ns.saturating_sub(config.window_ns);
    let mut causal: Vec<_> = samples
        .iter()
        .filter(|sample| sample.receive_ns <= now_receive_ns && sample.receive_ns >= cutoff)
        .collect();
    causal.sort_by_key(|sample| sample.receive_ns);
    let oldest_age = causal
        .first()
        .map(|sample| now_receive_ns.saturating_sub(sample.receive_ns));
    let newest_age = causal
        .last()
        .map(|sample| now_receive_ns.saturating_sub(sample.receive_ns));
    if causal.len() < config.minimum_samples.max(3) {
        return CausalStateEstimate::invalid(
            "insufficient causal samples",
            causal.len(),
            oldest_age,
            newest_age,
        );
    }
    if config.half_life_ns == 0 || !config.huber_delta.is_finite() || config.huber_delta <= 0.0 {
        return CausalStateEstimate::invalid(
            "invalid estimator configuration",
            causal.len(),
            oldest_age,
            newest_age,
        );
    }
    let latest_ns = causal.last().expect("causal set is nonempty").receive_ns;
    if causal
        .windows(2)
        .all(|pair| pair[0].receive_ns == pair[1].receive_ns)
    {
        return CausalStateEstimate::invalid(
            "no time support",
            causal.len(),
            oldest_age,
            newest_age,
        );
    }

    let rows: Vec<_> = causal
        .iter()
        .filter_map(|sample| {
            let value = sample.raw_value.to_f64()?;
            let seconds = (sample.receive_ns as f64 - latest_ns as f64) / 1_000_000_000.0;
            let age_ns = latest_ns.saturating_sub(sample.receive_ns);
            let base_weight = 0.5_f64.powf(age_ns as f64 / config.half_life_ns as f64);
            Some(([1.0, seconds, 0.5 * seconds * seconds], value, base_weight))
        })
        .collect();
    if rows.len() != causal.len() {
        return CausalStateEstimate::invalid(
            "sample cannot be represented numerically",
            causal.len(),
            oldest_age,
            newest_age,
        );
    }

    let mut weights: Vec<f64> = rows.iter().map(|row| row.2).collect();
    let mut solved = None;
    for _ in 0..5 {
        let (normal, rhs) = normal_equations(&rows, &weights);
        let Some(coefficients) = solve_3x3(normal, rhs) else {
            return CausalStateEstimate::invalid(
                "singular causal fit",
                causal.len(),
                oldest_age,
                newest_age,
            );
        };
        solved = Some((coefficients, normal));
        let residuals: Vec<f64> = rows
            .iter()
            .map(|(basis, value, _)| value - dot(*basis, coefficients))
            .collect();
        let scale = robust_scale(&residuals).max(1e-12);
        for (index, residual) in residuals.iter().enumerate() {
            let normalized = residual.abs() / scale;
            let huber_weight = if normalized <= config.huber_delta {
                1.0
            } else {
                config.huber_delta / normalized
            };
            weights[index] = rows[index].2 * huber_weight;
        }
    }
    let (coefficients, normal) = solved.expect("at least one fit iteration");
    let condition = diagonal_condition(normal);
    if !condition.is_finite() || condition > config.maximum_condition_number {
        return CausalStateEstimate::invalid(
            "ill-conditioned causal fit",
            causal.len(),
            oldest_age,
            newest_age,
        );
    }
    let Some(inverse) = inverse_3x3(normal) else {
        return CausalStateEstimate::invalid(
            "covariance unavailable",
            causal.len(),
            oldest_age,
            newest_age,
        );
    };
    let weighted_error: f64 = rows
        .iter()
        .zip(&weights)
        .map(|((basis, value, _), weight)| weight * (value - dot(*basis, coefficients)).powi(2))
        .sum();
    let weight_sum: f64 = weights.iter().sum();
    let weight_square_sum: f64 = weights.iter().map(|weight| weight * weight).sum();
    let effective = if weight_square_sum > 0.0 {
        weight_sum * weight_sum / weight_square_sum
    } else {
        0.0
    };
    let variance = weighted_error / (effective - 3.0).max(1.0);
    let covariance = inverse.map(|row| row.map(|value| decimal_or_zero(value * variance)));
    let weighted_age = rows
        .iter()
        .zip(&weights)
        .map(|((basis, _, _), weight)| -basis[1] * 1_000_000_000.0 * weight)
        .sum::<f64>()
        / weight_sum.max(1e-12);

    let (
        Some(level),
        Some(slope),
        Some(acceleration),
        Some(condition_number),
        Some(effective_samples),
    ) = (
        Decimal::from_f64(coefficients[0]),
        Decimal::from_f64(coefficients[1]),
        Decimal::from_f64(coefficients[2]),
        Decimal::from_f64(condition),
        Decimal::from_f64(effective),
    )
    else {
        return CausalStateEstimate::invalid(
            "fit output cannot be represented",
            causal.len(),
            oldest_age,
            newest_age,
        );
    };
    CausalStateEstimate {
        level: Some(level),
        slope_per_second: Some(slope),
        acceleration_per_second_squared: Some(acceleration),
        covariance: Some(covariance),
        effective_samples,
        condition_number: Some(condition_number),
        oldest_age_ns: oldest_age,
        newest_age_ns: newest_age,
        estimator_delay_ns: Some(weighted_age.max(0.0).round() as u64),
        valid: true,
        invalid_reason: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CoordinateKind {
    RawCents,
    FisherAngle,
    BoundedLogOdds,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordinateCandidate {
    pub version: String,
    pub kind: CoordinateKind,
    pub enabled: bool,
    pub boundary_epsilon: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordinateValue {
    pub raw_executable_price: Decimal,
    pub transformed: Option<Decimal>,
    pub valid: bool,
    pub reason: Option<String>,
}

pub fn transform_executable_price(
    raw_executable_price: Decimal,
    candidate: &CoordinateCandidate,
) -> CoordinateValue {
    if !candidate.enabled {
        return CoordinateValue {
            raw_executable_price,
            transformed: None,
            valid: false,
            reason: Some("coordinate candidate disabled".into()),
        };
    }
    let Some(probability) = raw_executable_price.to_f64() else {
        return invalid_coordinate(raw_executable_price, "price is not representable");
    };
    let Some(epsilon) = candidate.boundary_epsilon.to_f64() else {
        return invalid_coordinate(raw_executable_price, "epsilon is not representable");
    };
    let transformed = match candidate.kind {
        CoordinateKind::RawCents => Some(probability * 100.0),
        CoordinateKind::FisherAngle if probability > epsilon && probability < 1.0 - epsilon => {
            Some(2.0 * probability.sqrt().asin())
        }
        CoordinateKind::BoundedLogOdds if probability > epsilon && probability < 1.0 - epsilon => {
            Some((probability / (1.0 - probability)).ln())
        }
        CoordinateKind::FisherAngle | CoordinateKind::BoundedLogOdds => None,
    };
    match transformed.and_then(Decimal::from_f64) {
        Some(value) => CoordinateValue {
            raw_executable_price,
            transformed: Some(value),
            valid: true,
            reason: None,
        },
        None => invalid_coordinate(
            raw_executable_price,
            "open-interval boundary rejected without clipping",
        ),
    }
}

fn invalid_coordinate(raw_executable_price: Decimal, reason: &str) -> CoordinateValue {
    CoordinateValue {
        raw_executable_price,
        transformed: None,
        valid: false,
        reason: Some(reason.into()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnDirection {
    Uninitialized,
    Up,
    Down,
}

impl TurnDirection {
    fn opposite(self) -> Self {
        match self {
            Self::Uninitialized => Self::Uninitialized,
            Self::Up => Self::Down,
            Self::Down => Self::Up,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LegPhase {
    Impulse,
    Mature,
    Exhausting,
    Paused,
    ReversalAttempt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeatureAttribution {
    pub source_group: String,
    pub feature: String,
    pub event_id: String,
    pub contribution: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CausalExtremum {
    pub observed_at_ns: u64,
    pub raw_executable_price: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReversalAttempt {
    pub attempted_direction: TurnDirection,
    pub began_at_ns: u64,
    pub target_version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScaleLegState {
    pub scale_id: String,
    pub leg_id: String,
    pub parent_leg_id: Option<String>,
    pub direction: TurnDirection,
    pub phase: LegPhase,
    pub began_at_ns: u64,
    pub age_ns: u64,
    pub last_extremum: Option<CausalExtremum>,
    pub reversal_attempt: Option<ReversalAttempt>,
    pub attribution: Vec<FeatureAttribution>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScaleTransition {
    pub at_ns: u64,
    pub evidence_direction: TurnDirection,
    pub phase: LegPhase,
    pub target_version: Option<u64>,
    pub confirm_reversal: bool,
    pub parent_leg_id: Option<String>,
    pub extremum: Option<CausalExtremum>,
    pub attribution: Vec<FeatureAttribution>,
}

#[derive(Debug, Clone)]
pub struct CausalScaleEngine {
    scale_id: String,
    state: Option<ScaleLegState>,
}

impl CausalScaleEngine {
    pub fn new(scale_id: impl Into<String>) -> Self {
        Self {
            scale_id: scale_id.into(),
            state: None,
        }
    }

    pub fn state(&self) -> Option<&ScaleLegState> {
        self.state.as_ref()
    }

    pub fn update(
        &mut self,
        transition: ScaleTransition,
    ) -> Result<&ScaleLegState, TurnEngineError> {
        if transition.evidence_direction == TurnDirection::Uninitialized {
            return Err(TurnEngineError::ImpossibleTransition(
                "uninitialized evidence cannot create a leg".into(),
            ));
        }
        let next = match self.state.take() {
            None => {
                if !matches!(transition.phase, LegPhase::Impulse | LegPhase::Mature) {
                    return Err(TurnEngineError::ImpossibleTransition(
                        "a new leg must initialize as impulse or mature".into(),
                    ));
                }
                new_leg(&self.scale_id, &transition, transition.evidence_direction)
            }
            Some(mut current) => {
                if transition.at_ns < current.began_at_ns {
                    return Err(TurnEngineError::ImpossibleTransition(
                        "causal time moved backward".into(),
                    ));
                }
                if transition.phase == LegPhase::ReversalAttempt {
                    if transition.evidence_direction != current.direction.opposite() {
                        return Err(TurnEngineError::ImpossibleTransition(
                            "reversal attempt must oppose the active leg".into(),
                        ));
                    }
                    let Some(target_version) = transition.target_version else {
                        return Err(TurnEngineError::ImpossibleTransition(
                            "reversal attempt requires a target version".into(),
                        ));
                    };
                    current.phase = LegPhase::ReversalAttempt;
                    current.reversal_attempt = Some(ReversalAttempt {
                        attempted_direction: transition.evidence_direction,
                        began_at_ns: transition.at_ns,
                        target_version,
                    });
                } else if transition.evidence_direction != current.direction {
                    let valid_attempt = current.reversal_attempt.as_ref().is_some_and(|attempt| {
                        attempt.attempted_direction == transition.evidence_direction
                            && transition.target_version == Some(attempt.target_version)
                    });
                    if !transition.confirm_reversal || !valid_attempt {
                        return Err(TurnEngineError::ImpossibleTransition(
                            "direction change requires the matching versioned reversal attempt"
                                .into(),
                        ));
                    }
                    current = new_leg(&self.scale_id, &transition, transition.evidence_direction);
                } else {
                    current.phase = transition.phase;
                }
                current.age_ns = transition.at_ns.saturating_sub(current.began_at_ns);
                current.parent_leg_id = transition.parent_leg_id.or(current.parent_leg_id);
                current.last_extremum = transition.extremum.or(current.last_extremum);
                current.attribution.extend(transition.attribution);
                current
            }
        };
        self.state = Some(next);
        Ok(self.state.as_ref().expect("state was just assigned"))
    }

    pub fn classify_continuation(
        &mut self,
        observed_direction: TurnDirection,
        target_version: Option<u64>,
    ) -> ContinuationClass {
        let Some(state) = self.state.as_mut() else {
            return ContinuationClass::Ordinary;
        };
        let Some(attempt) = state.reversal_attempt.as_ref() else {
            return ContinuationClass::Ordinary;
        };
        if observed_direction != state.direction || target_version != Some(attempt.target_version) {
            return ContinuationClass::Ordinary;
        }
        let version = attempt.target_version;
        state.reversal_attempt = None;
        state.phase = LegPhase::Impulse;
        match state.direction {
            TurnDirection::Up => ContinuationClass::ResumedUp {
                target_version: version,
            },
            TurnDirection::Down => ContinuationClass::ResumedDown {
                target_version: version,
            },
            TurnDirection::Uninitialized => ContinuationClass::Ordinary,
        }
    }
}

fn new_leg(
    scale_id: &str,
    transition: &ScaleTransition,
    direction: TurnDirection,
) -> ScaleLegState {
    let direction_text = match direction {
        TurnDirection::Uninitialized => "uninitialized",
        TurnDirection::Up => "up",
        TurnDirection::Down => "down",
    };
    ScaleLegState {
        scale_id: scale_id.into(),
        leg_id: stable_hash(&[
            scale_id,
            direction_text,
            &transition.at_ns.to_string(),
            transition.parent_leg_id.as_deref().unwrap_or("root"),
        ]),
        parent_leg_id: transition.parent_leg_id.clone(),
        direction,
        phase: transition.phase,
        began_at_ns: transition.at_ns,
        age_ns: 0,
        last_extremum: transition.extremum.clone(),
        reversal_attempt: None,
        attribution: transition.attribution.clone(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContinuationClass {
    Ordinary,
    ResumedUp { target_version: u64 },
    ResumedDown { target_version: u64 },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DurationPrior {
    None,
    PiecewiseLogHazard { knots: Vec<DurationKnot> },
}

impl DurationPrior {
    pub fn log_hazard(&self, age_ns: u64) -> f64 {
        match self {
            Self::None => 0.0,
            Self::PiecewiseLogHazard { knots } => knots
                .iter()
                .rfind(|knot| age_ns >= knot.age_ns)
                .map_or(0.0, |knot| knot.log_hazard),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DurationKnot {
    pub age_ns: u64,
    pub log_hazard: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HazardConfig {
    pub base_log_odds: f64,
    pub turn_probability_threshold: f64,
    pub evidence_decay: f64,
    pub duration_prior: DurationPrior,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HazardInput {
    pub receive_ns: u64,
    pub leg_age_ns: u64,
    pub turn_up_log_likelihood_ratio: f64,
    pub turn_down_log_likelihood_ratio: f64,
    pub raw_executable_price: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HazardSnapshot {
    pub receive_ns: u64,
    pub turn_up_probability: Decimal,
    pub turn_down_probability: Decimal,
    pub called_direction: Option<TurnDirection>,
    pub causal_delay_ns: Option<u64>,
    pub duration_log_hazard: Decimal,
}

#[derive(Debug, Clone)]
pub struct SequentialTurnHazard {
    config: HazardConfig,
    up_log_lr: f64,
    down_log_lr: f64,
    up_started_ns: Option<u64>,
    down_started_ns: Option<u64>,
}

impl SequentialTurnHazard {
    pub fn new(config: HazardConfig) -> Self {
        Self {
            config,
            up_log_lr: 0.0,
            down_log_lr: 0.0,
            up_started_ns: None,
            down_started_ns: None,
        }
    }

    pub fn update(&mut self, input: &HazardInput) -> HazardSnapshot {
        self.up_log_lr =
            self.up_log_lr * self.config.evidence_decay + input.turn_up_log_likelihood_ratio;
        self.down_log_lr =
            self.down_log_lr * self.config.evidence_decay + input.turn_down_log_likelihood_ratio;
        update_start(
            &mut self.up_started_ns,
            self.up_log_lr,
            input.turn_up_log_likelihood_ratio,
            input.receive_ns,
        );
        update_start(
            &mut self.down_started_ns,
            self.down_log_lr,
            input.turn_down_log_likelihood_ratio,
            input.receive_ns,
        );
        let duration = self.config.duration_prior.log_hazard(input.leg_age_ns);
        let up_probability = logistic(self.config.base_log_odds + duration + self.up_log_lr);
        let down_probability = logistic(self.config.base_log_odds + duration + self.down_log_lr);
        let called_direction = if self.up_log_lr > 0.0
            && up_probability >= self.config.turn_probability_threshold
            && up_probability > down_probability
        {
            Some(TurnDirection::Up)
        } else if self.down_log_lr > 0.0
            && down_probability >= self.config.turn_probability_threshold
            && down_probability > up_probability
        {
            Some(TurnDirection::Down)
        } else {
            None
        };
        let causal_delay_ns = match called_direction {
            Some(TurnDirection::Up) => self
                .up_started_ns
                .map(|start| input.receive_ns.saturating_sub(start)),
            Some(TurnDirection::Down) => self
                .down_started_ns
                .map(|start| input.receive_ns.saturating_sub(start)),
            _ => None,
        };
        HazardSnapshot {
            receive_ns: input.receive_ns,
            turn_up_probability: decimal_or_zero(up_probability),
            turn_down_probability: decimal_or_zero(down_probability),
            called_direction,
            causal_delay_ns,
            duration_log_hazard: decimal_or_zero(duration),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HazardFrontierReport {
    pub calls: u64,
    pub false_calls: u64,
    pub missed_turns: u64,
    pub surrendered_excursion: Decimal,
    pub causal_delays_ns: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabeledHazardPoint {
    pub input: HazardInput,
    pub expected_turn: Option<TurnDirection>,
    pub surrendered_excursion_if_missed: Decimal,
}

pub fn evaluate_hazard_frontier(
    config: HazardConfig,
    points: &[LabeledHazardPoint],
) -> HazardFrontierReport {
    let mut engine = SequentialTurnHazard::new(config);
    let mut report = HazardFrontierReport {
        calls: 0,
        false_calls: 0,
        missed_turns: 0,
        surrendered_excursion: Decimal::ZERO,
        causal_delays_ns: Vec::new(),
    };
    for point in points {
        let snapshot = engine.update(&point.input);
        if snapshot.called_direction.is_some() {
            report.calls += 1;
        }
        match (point.expected_turn, snapshot.called_direction) {
            (Some(expected), Some(called)) if expected == called => {
                if let Some(delay) = snapshot.causal_delay_ns {
                    report.causal_delays_ns.push(delay);
                }
            }
            (Some(_), _) => {
                report.missed_turns += 1;
                report.surrendered_excursion += point.surrendered_excursion_if_missed;
            }
            (None, Some(_)) => report.false_calls += 1,
            (None, None) => {}
        }
    }
    report
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiNativeFeatures {
    pub executable_motion: Decimal,
    pub aggressive_flow_impact: Decimal,
    pub spread_change: Decimal,
    pub depth_change: Decimal,
    pub withdrawal: Decimal,
    pub replenishment: Decimal,
    pub turn_up_evidence: Decimal,
    pub turn_down_evidence: Decimal,
}

pub fn kalshi_native_features(
    previous: &ExecutableMarketState,
    current: &ExecutableMarketState,
    tier: ExecutionTier,
    aggressive_signed_quantity: Decimal,
) -> Result<KalshiNativeFeatures, TurnEngineError> {
    if previous.market_ticker != current.market_ticker {
        return Err(TurnEngineError::MarketIdentityChanged);
    }
    let previous_price = previous
        .quote(ExecutablePath::YesBuy, tier)
        .map_err(|error| TurnEngineError::ExecutableQuote(error.to_string()))?
        .average_price
        .ok_or(TurnEngineError::InsufficientDepth)?;
    let current_price = current
        .quote(ExecutablePath::YesBuy, tier)
        .map_err(|error| TurnEngineError::ExecutableQuote(error.to_string()))?
        .average_price
        .ok_or(TurnEngineError::InsufficientDepth)?;
    let executable_motion = current_price - previous_price;
    let previous_spread = previous.microstructure.yes.spread.unwrap_or(Decimal::ZERO);
    let current_spread = current.microstructure.yes.spread.unwrap_or(Decimal::ZERO);
    let spread_change = current_spread - previous_spread;
    let previous_depth =
        previous.microstructure.yes.bid_depth + previous.microstructure.yes.ask_depth;
    let current_depth = current.microstructure.yes.bid_depth + current.microstructure.yes.ask_depth;
    let depth_change = current_depth - previous_depth;
    let withdrawal: Decimal = current
        .microstructure
        .depleted_by_path
        .values()
        .copied()
        .sum();
    let replenishment: Decimal = current
        .microstructure
        .replenished_by_path
        .values()
        .copied()
        .sum();
    let aggressive_flow_impact = aggressive_signed_quantity * executable_motion;
    let turn_up_evidence = executable_motion.max(Decimal::ZERO)
        + (-spread_change).max(Decimal::ZERO)
        + replenishment / Decimal::from(100u32);
    let turn_down_evidence = (-executable_motion).max(Decimal::ZERO)
        + spread_change.max(Decimal::ZERO)
        + withdrawal / Decimal::from(100u32);
    Ok(KalshiNativeFeatures {
        executable_motion,
        aggressive_flow_impact,
        spread_change,
        depth_change,
        withdrawal,
        replenishment,
        turn_up_evidence,
        turn_down_evidence,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceFeatureGroup {
    Kalshi,
    NativeSpot,
    NativePerpetual,
    Constituent,
    OfficialBenchmark,
    BenchmarkReplica,
    IndependentProbability,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedSourceFeature {
    pub source_group: SourceFeatureGroup,
    pub source_id: String,
    pub feature_name: String,
    pub normalized_value: Decimal,
    pub uncertainty: Decimal,
    pub effective_samples: Decimal,
    pub age_ns: u64,
    pub valid: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypedInteraction {
    pub version: String,
    pub left_group: SourceFeatureGroup,
    pub right_group: SourceFeatureGroup,
    pub normalized_product: Option<Decimal>,
    pub uncertainty: Decimal,
}

pub fn typed_interaction(
    version: impl Into<String>,
    left: &NormalizedSourceFeature,
    right: &NormalizedSourceFeature,
) -> TypedInteraction {
    let valid = left.valid && right.valid;
    TypedInteraction {
        version: version.into(),
        left_group: left.source_group,
        right_group: right.source_group,
        normalized_product: valid.then_some(left.normalized_value * right.normalized_value),
        uncertainty: if valid {
            (left.uncertainty + right.uncertainty).min(Decimal::ONE)
        } else {
            Decimal::ONE
        },
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypedFeatureFrame {
    pub by_group: BTreeMap<SourceFeatureGroup, Vec<NormalizedSourceFeature>>,
    pub interactions: Vec<TypedInteraction>,
    pub baseline_available: bool,
    pub aggregate_uncertainty: Decimal,
}

pub fn assemble_typed_features(
    features: Vec<NormalizedSourceFeature>,
    interactions: Vec<TypedInteraction>,
) -> TypedFeatureFrame {
    let mut by_group = BTreeMap::<_, Vec<_>>::new();
    for feature in features {
        by_group
            .entry(feature.source_group)
            .or_default()
            .push(feature);
    }
    let baseline_available = by_group
        .get(&SourceFeatureGroup::Kalshi)
        .is_some_and(|values| values.iter().any(|feature| feature.valid));
    let expected_optional = [
        SourceFeatureGroup::NativeSpot,
        SourceFeatureGroup::NativePerpetual,
        SourceFeatureGroup::Constituent,
        SourceFeatureGroup::OfficialBenchmark,
    ];
    let missing = expected_optional
        .iter()
        .filter(|group| {
            !by_group
                .get(group)
                .is_some_and(|values| values.iter().any(|feature| feature.valid))
        })
        .count();
    let observed_uncertainty: Decimal = by_group
        .values()
        .flatten()
        .map(|feature| feature.uncertainty)
        .sum();
    let observed_count = by_group.values().map(Vec::len).sum::<usize>().max(1);
    let aggregate_uncertainty = (observed_uncertainty / Decimal::from(observed_count)
        + Decimal::from(missing) / Decimal::from(expected_optional.len()))
    .min(Decimal::ONE);
    TypedFeatureFrame {
        by_group,
        interactions,
        baseline_available,
        aggregate_uncertainty,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OfflinePartition {
    Train,
    Calibration,
    Test,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineDataset {
    pub dataset_version: String,
    pub markets: Vec<OfflineMarket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineMarket {
    pub market_id: String,
    pub market_day: String,
    pub partition: OfflinePartition,
    pub observations: Vec<OfflineObservation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfflineObservation {
    pub event_id: String,
    pub receive_ns: u64,
    pub eligible: bool,
    pub direction: Option<TurnDirection>,
    pub score: Decimal,
    pub oracle_net_value: Decimal,
    pub matched_net_value: Decimal,
    pub causal_delay_ns: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CalibrationPlan {
    pub feature_versions: Vec<String>,
    pub prior_version: String,
    pub threshold_candidates: Vec<Decimal>,
    pub coordinate_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CalibrationArtifact {
    pub manifest_sha256: String,
    pub dataset_version: String,
    pub feature_versions: Vec<String>,
    pub prior_version: String,
    pub selected_threshold: Decimal,
    pub threshold_candidates: Vec<Decimal>,
    pub coordinate_version: String,
    pub training_market_ids: Vec<String>,
    pub calibration_market_ids: Vec<String>,
    pub data_interval_start_ns: u64,
    pub data_interval_end_ns: u64,
    pub measured_causal_delay_ns: u64,
    pub artifact_sha256: String,
}

pub fn calibrate_transparent_baseline(
    dataset: &OfflineDataset,
    manifest_sha256: &str,
    plan: &CalibrationPlan,
) -> Result<CalibrationArtifact, TurnEngineError> {
    if plan.threshold_candidates.is_empty() {
        return Err(TurnEngineError::InvalidCalibration(
            "no bounded threshold candidates".into(),
        ));
    }
    let training: Vec<_> = dataset
        .markets
        .iter()
        .filter(|market| market.partition == OfflinePartition::Train)
        .collect();
    let calibration: Vec<_> = dataset
        .markets
        .iter()
        .filter(|market| market.partition == OfflinePartition::Calibration)
        .collect();
    if training.is_empty() || calibration.is_empty() {
        return Err(TurnEngineError::InvalidCalibration(
            "train and calibration partitions are required".into(),
        ));
    }
    let mut best = None::<(Decimal, Decimal)>;
    for threshold in &plan.threshold_candidates {
        let score = calibration_f1(&calibration, *threshold);
        if best.is_none_or(|(best_score, best_threshold)| {
            score > best_score || (score == best_score && *threshold < best_threshold)
        }) {
            best = Some((score, *threshold));
        }
    }
    let selected_threshold = best.expect("candidate list is nonempty").1;
    let fitted_markets: Vec<_> = training.iter().chain(&calibration).copied().collect();
    let observations: Vec<_> = fitted_markets
        .iter()
        .flat_map(|market| &market.observations)
        .collect();
    let start = observations
        .iter()
        .map(|observation| observation.receive_ns)
        .min()
        .ok_or_else(|| TurnEngineError::InvalidCalibration("empty fitted interval".into()))?;
    let end = observations
        .iter()
        .map(|observation| observation.receive_ns)
        .max()
        .expect("nonempty fitted interval");
    let delays: Vec<_> = observations
        .iter()
        .filter_map(|observation| observation.causal_delay_ns)
        .collect();
    let measured_causal_delay_ns = if delays.is_empty() {
        0
    } else {
        delays.iter().sum::<u64>() / delays.len() as u64
    };
    let core = CalibrationArtifactCore {
        manifest_sha256: manifest_sha256.into(),
        dataset_version: dataset.dataset_version.clone(),
        feature_versions: plan.feature_versions.clone(),
        prior_version: plan.prior_version.clone(),
        selected_threshold,
        threshold_candidates: plan.threshold_candidates.clone(),
        coordinate_version: plan.coordinate_version.clone(),
        training_market_ids: training
            .iter()
            .map(|market| market.market_id.clone())
            .collect(),
        calibration_market_ids: calibration
            .iter()
            .map(|market| market.market_id.clone())
            .collect(),
        data_interval_start_ns: start,
        data_interval_end_ns: end,
        measured_causal_delay_ns,
    };
    let artifact_sha256 = hash_serializable(&core);
    Ok(CalibrationArtifact {
        manifest_sha256: core.manifest_sha256,
        dataset_version: core.dataset_version,
        feature_versions: core.feature_versions,
        prior_version: core.prior_version,
        selected_threshold: core.selected_threshold,
        threshold_candidates: core.threshold_candidates,
        coordinate_version: core.coordinate_version,
        training_market_ids: core.training_market_ids,
        calibration_market_ids: core.calibration_market_ids,
        data_interval_start_ns: core.data_interval_start_ns,
        data_interval_end_ns: core.data_interval_end_ns,
        measured_causal_delay_ns: core.measured_causal_delay_ns,
        artifact_sha256,
    })
}

#[derive(Debug, Serialize)]
struct CalibrationArtifactCore {
    manifest_sha256: String,
    dataset_version: String,
    feature_versions: Vec<String>,
    prior_version: String,
    selected_threshold: Decimal,
    threshold_candidates: Vec<Decimal>,
    coordinate_version: String,
    training_market_ids: Vec<String>,
    calibration_market_ids: Vec<String>,
    data_interval_start_ns: u64,
    data_interval_end_ns: u64,
    measured_causal_delay_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcceptanceRule {
    pub net_capture_ratio_minimum: Decimal,
    pub turn_recall_minimum: Decimal,
    pub false_calls_maximum: u64,
    pub mean_causal_delay_ns_maximum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EligibleTurnEvaluation {
    pub event_id: String,
    pub expected_direction: TurnDirection,
    pub called_direction: Option<TurnDirection>,
    pub oracle_net_value: Decimal,
    pub captured_net_value: Decimal,
    pub causal_delay_ns: Option<u64>,
    pub detected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UntouchedTestReport {
    pub manifest_sha256: String,
    pub calibration_artifact_sha256: String,
    pub test_market_ids: Vec<String>,
    pub every_eligible_turn: Vec<EligibleTurnEvaluation>,
    pub oracle_net_positive_value: Decimal,
    pub matched_net_value: Decimal,
    pub net_capture_ratio: Decimal,
    pub turn_recall: Decimal,
    pub false_calls: u64,
    pub false_call_loss: Decimal,
    pub mean_causal_delay_ns: u64,
    pub accepted: bool,
    pub decision: String,
    pub report_sha256: String,
}

pub fn evaluate_untouched_test_once(
    dataset: &OfflineDataset,
    artifact: &CalibrationArtifact,
    rule: &AcceptanceRule,
) -> Result<UntouchedTestReport, TurnEngineError> {
    let test_markets: Vec<_> = dataset
        .markets
        .iter()
        .filter(|market| market.partition == OfflinePartition::Test)
        .collect();
    if test_markets.is_empty() {
        return Err(TurnEngineError::InvalidCalibration(
            "untouched test partition is empty".into(),
        ));
    }
    let mut eligible = Vec::new();
    let mut false_calls = 0;
    let mut false_call_loss = Decimal::ZERO;
    let mut delays = Vec::new();
    for observation in test_markets.iter().flat_map(|market| &market.observations) {
        let called = if observation.score.abs() >= artifact.selected_threshold {
            Some(if observation.score > Decimal::ZERO {
                TurnDirection::Up
            } else {
                TurnDirection::Down
            })
        } else {
            None
        };
        if observation.eligible {
            let expected = observation.direction.ok_or_else(|| {
                TurnEngineError::InvalidCalibration(
                    "eligible observation lacks turn direction".into(),
                )
            })?;
            let detected = called == Some(expected);
            if detected {
                if let Some(delay) = observation.causal_delay_ns {
                    delays.push(delay);
                }
            }
            eligible.push(EligibleTurnEvaluation {
                event_id: observation.event_id.clone(),
                expected_direction: expected,
                called_direction: called,
                oracle_net_value: observation.oracle_net_value,
                captured_net_value: if detected {
                    observation.matched_net_value
                } else {
                    Decimal::ZERO
                },
                causal_delay_ns: detected.then_some(observation.causal_delay_ns).flatten(),
                detected,
            });
        } else if called.is_some() {
            false_calls += 1;
            false_call_loss += (-observation.matched_net_value).max(Decimal::ZERO);
        }
    }
    let oracle_net_positive_value: Decimal = eligible
        .iter()
        .map(|turn| turn.oracle_net_value.max(Decimal::ZERO))
        .sum();
    let matched_net_value: Decimal = eligible.iter().map(|turn| turn.captured_net_value).sum();
    let net_capture_ratio = if oracle_net_positive_value > Decimal::ZERO {
        matched_net_value / oracle_net_positive_value
    } else {
        Decimal::ZERO
    };
    let detected_count = eligible.iter().filter(|turn| turn.detected).count();
    let turn_recall = if eligible.is_empty() {
        Decimal::ZERO
    } else {
        Decimal::from(detected_count) / Decimal::from(eligible.len())
    };
    let mean_causal_delay_ns = if delays.is_empty() {
        0
    } else {
        delays.iter().sum::<u64>() / delays.len() as u64
    };
    let accepted = net_capture_ratio >= rule.net_capture_ratio_minimum
        && turn_recall >= rule.turn_recall_minimum
        && false_calls <= rule.false_calls_maximum
        && mean_causal_delay_ns <= rule.mean_causal_delay_ns_maximum;
    let core = UntouchedReportCore {
        manifest_sha256: artifact.manifest_sha256.clone(),
        calibration_artifact_sha256: artifact.artifact_sha256.clone(),
        test_market_ids: test_markets
            .iter()
            .map(|market| market.market_id.clone())
            .collect(),
        every_eligible_turn: eligible,
        oracle_net_positive_value,
        matched_net_value,
        net_capture_ratio,
        turn_recall,
        false_calls,
        false_call_loss,
        mean_causal_delay_ns,
        accepted,
        decision: if accepted {
            "promote_preregistered_transparent_baseline"
        } else {
            "archive_without_retuning"
        }
        .into(),
    };
    let report_sha256 = hash_serializable(&core);
    Ok(UntouchedTestReport {
        manifest_sha256: core.manifest_sha256,
        calibration_artifact_sha256: core.calibration_artifact_sha256,
        test_market_ids: core.test_market_ids,
        every_eligible_turn: core.every_eligible_turn,
        oracle_net_positive_value: core.oracle_net_positive_value,
        matched_net_value: core.matched_net_value,
        net_capture_ratio: core.net_capture_ratio,
        turn_recall: core.turn_recall,
        false_calls: core.false_calls,
        false_call_loss: core.false_call_loss,
        mean_causal_delay_ns: core.mean_causal_delay_ns,
        accepted: core.accepted,
        decision: core.decision,
        report_sha256,
    })
}

#[derive(Debug, Serialize)]
struct UntouchedReportCore {
    manifest_sha256: String,
    calibration_artifact_sha256: String,
    test_market_ids: Vec<String>,
    every_eligible_turn: Vec<EligibleTurnEvaluation>,
    oracle_net_positive_value: Decimal,
    matched_net_value: Decimal,
    net_capture_ratio: Decimal,
    turn_recall: Decimal,
    false_calls: u64,
    false_call_loss: Decimal,
    mean_causal_delay_ns: u64,
    accepted: bool,
    decision: String,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum TurnEngineError {
    #[error("impossible scale transition: {0}")]
    ImpossibleTransition(String),
    #[error("executable market identity changed")]
    MarketIdentityChanged,
    #[error("executable quote failed: {0}")]
    ExecutableQuote(String),
    #[error("requested execution tier has insufficient depth")]
    InsufficientDepth,
    #[error("invalid calibration: {0}")]
    InvalidCalibration(String),
}

fn calibration_f1(markets: &[&OfflineMarket], threshold: Decimal) -> Decimal {
    let mut true_positive = 0u64;
    let mut false_positive = 0u64;
    let mut false_negative = 0u64;
    for observation in markets.iter().flat_map(|market| &market.observations) {
        let called = observation.score.abs() >= threshold;
        match (observation.eligible, called) {
            (true, true) => true_positive += 1,
            (false, true) => false_positive += 1,
            (true, false) => false_negative += 1,
            (false, false) => {}
        }
    }
    let denominator = 2 * true_positive + false_positive + false_negative;
    if denominator == 0 {
        Decimal::ZERO
    } else {
        Decimal::from(2 * true_positive) / Decimal::from(denominator)
    }
}

fn normal_equations(rows: &[([f64; 3], f64, f64)], weights: &[f64]) -> ([[f64; 3]; 3], [f64; 3]) {
    let mut normal = [[0.0; 3]; 3];
    let mut rhs = [0.0; 3];
    for ((basis, value, _), weight) in rows.iter().zip(weights) {
        for row in 0..3 {
            rhs[row] += weight * basis[row] * value;
            for column in 0..3 {
                normal[row][column] += weight * basis[row] * basis[column];
            }
        }
    }
    (normal, rhs)
}

fn solve_3x3(mut matrix: [[f64; 3]; 3], mut rhs: [f64; 3]) -> Option<[f64; 3]> {
    for pivot in 0..3 {
        let best = (pivot..3).max_by(|left, right| {
            matrix[*left][pivot]
                .abs()
                .total_cmp(&matrix[*right][pivot].abs())
        })?;
        if matrix[best][pivot].abs() < 1e-12 {
            return None;
        }
        matrix.swap(pivot, best);
        rhs.swap(pivot, best);
        let denominator = matrix[pivot][pivot];
        for value in &mut matrix[pivot][pivot..] {
            *value /= denominator;
        }
        rhs[pivot] /= denominator;
        for row in 0..3 {
            if row == pivot {
                continue;
            }
            let factor = matrix[row][pivot];
            let pivot_values = matrix[pivot];
            for (column, value) in matrix[row].iter_mut().enumerate().skip(pivot) {
                *value -= factor * pivot_values[column];
            }
            rhs[row] -= factor * rhs[pivot];
        }
    }
    Some(rhs)
}

fn inverse_3x3(matrix: [[f64; 3]; 3]) -> Option<[[f64; 3]; 3]> {
    let mut inverse = [[0.0; 3]; 3];
    for column in 0..3 {
        let mut unit = [0.0; 3];
        unit[column] = 1.0;
        let solved = solve_3x3(matrix, unit)?;
        for row in 0..3 {
            inverse[row][column] = solved[row];
        }
    }
    Some(inverse)
}

fn diagonal_condition(matrix: [[f64; 3]; 3]) -> f64 {
    let diagonal = [matrix[0][0].abs(), matrix[1][1].abs(), matrix[2][2].abs()];
    let maximum = diagonal.into_iter().fold(0.0_f64, f64::max);
    let minimum = diagonal.into_iter().fold(f64::INFINITY, f64::min);
    maximum / minimum.max(1e-15)
}

fn robust_scale(residuals: &[f64]) -> f64 {
    let mut ordered = residuals.to_vec();
    ordered.sort_by(f64::total_cmp);
    let median = ordered[ordered.len() / 2];
    let mut deviations: Vec<_> = residuals
        .iter()
        .map(|residual| (residual - median).abs())
        .collect();
    deviations.sort_by(f64::total_cmp);
    (1.4826 * deviations[deviations.len() / 2]).max(1e-12)
}

fn dot(left: [f64; 3], right: [f64; 3]) -> f64 {
    left[0] * right[0] + left[1] * right[1] + left[2] * right[2]
}

fn logistic(value: f64) -> f64 {
    1.0 / (1.0 + (-value).exp())
}

fn update_start(start: &mut Option<u64>, accumulated: f64, increment: f64, now_ns: u64) {
    if accumulated <= 0.0 {
        *start = None;
    } else if increment > 0.0 && start.is_none() {
        *start = Some(now_ns);
    }
}

fn decimal_or_zero(value: f64) -> Decimal {
    Decimal::from_f64(value).unwrap_or(Decimal::ZERO)
}

fn stable_hash(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    format!("{:x}", hasher.finalize())
}

fn hash_serializable(value: &impl Serialize) -> String {
    let bytes = serde_json::to_vec(value).expect("serializable Phase 6 artifact");
    format!("{:x}", Sha256::digest(bytes))
}

pub fn feature_group_set(frame: &TypedFeatureFrame) -> BTreeSet<SourceFeatureGroup> {
    frame.by_group.keys().copied().collect()
}
