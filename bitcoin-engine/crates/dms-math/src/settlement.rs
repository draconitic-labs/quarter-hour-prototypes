//! Settlement-aware fair state: pre-window moments, in-window moments, the exact
//! final-window accumulator recursion, production covariance over the actual future
//! observation times, direct finite fair-probability recomputation, and transport
//! Jacobians whose units are explicit.
//!
//! Blueprint v5 sections 3.2 and 3.3 and appendices C.1-C.3 and C.8 are the
//! normative reference. Two defects the blueprint calls out are structural here:
//! the required-mean recursion refuses to step at `n = N - 1` instead of dividing by
//! zero, and the level and log-level Jacobians are separate named fields so a price
//! increment can never be multiplied by a per-log-price coefficient.

use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::numeric::{clamp_probability, finite, logit, normal_cdf, normal_pdf};

/// Nanoseconds in one second, as a float, for converting receive-clock spans.
pub const NANOS_PER_SECOND: f64 = 1e9;

/// Beyond `+/-40` the normal tail is already below double-precision resolution, so
/// the standard score is clamped rather than allowed to publish an infinity.
const SCORE_LIMIT: f64 = 40.0;

/// Local drift/volatility state of the settlement-relevant benchmark.
///
/// Units are level units per second and level units per square-root second. The
/// model parameters themselves are operator configuration; this type only carries
/// the current values and refuses obviously invalid ones.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DiffusionState {
    pub level: f64,
    pub drift_per_second: f64,
    pub volatility_per_root_second: f64,
}

impl DiffusionState {
    pub fn validate(&self) -> Result<(), MathError> {
        finite("benchmark level", self.level)?;
        finite("drift", self.drift_per_second)?;
        finite("volatility", self.volatility_per_root_second)?;
        if self.volatility_per_root_second <= 0.0 {
            return Err(MathError::invalid("volatility must be strictly positive"));
        }
        Ok(())
    }
}

/// Where the receive clock sits relative to the final averaging window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettlementPhase {
    BeforeWindow,
    InsideWindow,
    Settled,
}

/// The market's comparison operator between the settlement statistic and the
/// target. `VERIFY AT BUILD` against the live market descriptor: the engine
/// consumes the operator, it never assumes `>=`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SettlementComparison {
    GreaterOrEqual,
    Greater,
    LessOrEqual,
    Less,
}

impl SettlementComparison {
    /// Exact integer resolution of `YES` for a fully determined accumulator.
    pub const fn yes_wins_exact(self, statistic: i128, target: i128) -> bool {
        match self {
            Self::GreaterOrEqual => statistic >= target,
            Self::Greater => statistic > target,
            Self::LessOrEqual => statistic <= target,
            Self::Less => statistic < target,
        }
    }

    /// `P(YES)` for a continuous statistic with standard score `z` relative to
    /// the target. For an atomless distribution the strict and non-strict
    /// operators coincide; the distinction matters only at exact resolution.
    pub fn yes_probability(self, standard_score: f64) -> f64 {
        match self {
            Self::GreaterOrEqual | Self::Greater => normal_cdf(standard_score),
            Self::LessOrEqual | Self::Less => normal_cdf(-standard_score),
        }
    }

    /// Whether a larger benchmark level favours `YES` under this operator.
    pub const fn yes_is_upside(self) -> bool {
        matches!(self, Self::GreaterOrEqual | Self::Greater)
    }
}

/// Market end time and final averaging-window length on the local receive clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementWindow {
    pub end_ns: i64,
    pub averaging_ns: i64,
}

impl SettlementWindow {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.averaging_ns <= 0 {
            return Err(MathError::invalid("averaging window must be positive"));
        }
        if self.end_ns <= self.averaging_ns {
            return Err(MathError::invalid(
                "market end precedes its averaging window",
            ));
        }
        Ok(())
    }

    /// Seconds remaining until market end. Negative values are clamped to zero.
    pub fn remaining_seconds(&self, now_ns: i64) -> f64 {
        let remaining = self.end_ns.saturating_sub(now_ns).max(0);
        remaining as f64 / NANOS_PER_SECOND
    }

    pub fn averaging_seconds(&self) -> f64 {
        self.averaging_ns as f64 / NANOS_PER_SECOND
    }

    pub fn phase(&self, now_ns: i64) -> SettlementPhase {
        if now_ns >= self.end_ns {
            SettlementPhase::Settled
        } else if now_ns >= self.end_ns - self.averaging_ns {
            SettlementPhase::InsideWindow
        } else {
            SettlementPhase::BeforeWindow
        }
    }
}

/// Conditional moments of the settlement average and the resulting fair state.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FairState {
    pub phase: SettlementPhase,
    pub mean: f64,
    pub variance: f64,
    pub standard_score: f64,
    pub probability: f64,
    pub log_odds: f64,
    /// `d E[A_T] / d S`: one before the window, `r / delta` inside it. The transport
    /// Jacobian needs it and it is regime dependent, so it is published, not assumed.
    pub mean_gradient: f64,
}

/// The settlement-average model for one market: target level, window geometry,
/// and the verified comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SettlementModel {
    pub window: SettlementWindow,
    pub target: f64,
    pub comparison: SettlementComparison,
}

impl SettlementModel {
    pub fn validate(&self) -> Result<(), MathError> {
        self.window.validate()?;
        finite("settlement target", self.target)?;
        Ok(())
    }

    fn state_from_moments(
        &self,
        phase: SettlementPhase,
        mean: f64,
        variance: f64,
        gradient: f64,
    ) -> Result<FairState, MathError> {
        let standard_deviation = variance.sqrt();
        let standard_score = if standard_deviation > 0.0 {
            ((mean - self.target) / standard_deviation).clamp(-SCORE_LIMIT, SCORE_LIMIT)
        } else if mean >= self.target {
            SCORE_LIMIT
        } else {
            -SCORE_LIMIT
        };
        let probability = clamp_probability(self.comparison.yes_probability(standard_score));
        Ok(FairState {
            phase,
            mean: finite("settlement mean", mean)?,
            variance: finite("settlement variance", variance)?,
            standard_score,
            probability,
            log_odds: logit(probability),
            mean_gradient: gradient,
        })
    }

    /// Fair settlement state at `now_ns` from the continuous diffusion moments.
    ///
    /// `carry` is the realised averaging integral in level-seconds and is required
    /// once the receive clock has entered the averaging window. Inside the window
    /// the production engine prefers [`Self::fair_state_discrete`], which uses the
    /// authoritative accumulator and the actual remaining observation times; this
    /// continuous path remains the pre-window model and the documented oracle.
    pub fn fair_state(
        &self,
        now_ns: i64,
        state: &DiffusionState,
        carry: Option<f64>,
    ) -> Result<FairState, MathError> {
        self.validate()?;
        state.validate()?;
        let phase = self.window.phase(now_ns);
        let delta = self.window.averaging_seconds();
        let tau = self.window.remaining_seconds(now_ns);
        let (mean, variance, gradient) = match phase {
            SettlementPhase::BeforeWindow => before_window_moments(state, tau, delta),
            SettlementPhase::InsideWindow => {
                let carry = carry.ok_or_else(|| {
                    MathError::invalid("averaging carry is required inside the final window")
                })?;
                finite("averaging carry", carry)?;
                inside_window_moments(state, tau, delta, carry)
            }
            SettlementPhase::Settled => {
                let carry = carry.ok_or_else(|| {
                    MathError::invalid("averaging carry is required after market end")
                })?;
                (carry / delta, 0.0, 0.0)
            }
        };
        self.state_from_moments(phase, mean, variance, gradient)
    }

    /// Fair settlement state inside the final window from the authoritative
    /// accumulator and the actual remaining observation times.
    ///
    /// With `n` of `N` observations holding exact sum `Sigma` (micro-units) and
    /// remaining observation times `d_1 < ... < d_m` seconds ahead:
    ///
    /// `E[A_T] = (Sigma + m S_t + mu sum_j d_j) / N` and
    /// `Var(A_T) = (m/N)^2 Var(mean of future observations)`, with the future-mean
    /// variance over the real times (blueprint 3.2). A fully determined
    /// accumulator resolves by exact integer comparison instead.
    pub fn fair_state_discrete(
        &self,
        state: &DiffusionState,
        accumulator: &SettlementAccumulator,
        remaining_times_seconds: &[f64],
    ) -> Result<FairState, MathError> {
        self.validate()?;
        state.validate()?;
        let total = f64::from(accumulator.final_count());
        match accumulator.state() {
            AccumulatorState::Resolved { yes_wins } => {
                let probability = clamp_probability(if yes_wins { 1.0 } else { 0.0 });
                Ok(FairState {
                    phase: SettlementPhase::Settled,
                    mean: accumulator.sum_micros() as f64 / total / crate::MICROS_PER_LEVEL,
                    variance: 0.0,
                    standard_score: if yes_wins { SCORE_LIMIT } else { -SCORE_LIMIT },
                    probability,
                    log_odds: logit(probability),
                    mean_gradient: 0.0,
                })
            }
            AccumulatorState::Open(_) => {
                let remaining = f64::from(accumulator.final_count() - accumulator.observed_count());
                if remaining_times_seconds.len() != accumulator.remaining_count() as usize {
                    return Err(MathError::invalid(
                        "remaining observation times must match the accumulator's open count",
                    ));
                }
                let observed_sum_levels = accumulator.sum_micros() as f64 / crate::MICROS_PER_LEVEL;
                let horizon_sum: f64 = remaining_times_seconds.iter().sum();
                let mean = (observed_sum_levels
                    + remaining * state.level
                    + state.drift_per_second * horizon_sum)
                    / total;
                let future_variance = future_mean_variance(
                    state.volatility_per_root_second,
                    remaining_times_seconds,
                )?;
                let variance = (remaining / total).powi(2) * future_variance;
                self.state_from_moments(
                    SettlementPhase::InsideWindow,
                    mean,
                    variance,
                    remaining / total,
                )
            }
        }
    }

    /// Direct finite recomputation of the fair probability change.
    ///
    /// This is the production path for an actual innovation: it stays correct for
    /// large moves, regime changes, and the final-window accumulator, where a
    /// first-order Jacobian does not. Jacobians remain for attribution and
    /// uncertainty propagation only (blueprint 3.3).
    pub fn recompute_probability_delta(
        &self,
        now_ns: i64,
        before: &DiffusionState,
        after: &DiffusionState,
        carry: Option<f64>,
    ) -> Result<f64, MathError> {
        let old = self.fair_state(now_ns, before, carry)?;
        let new = self.fair_state(now_ns, after, carry)?;
        Ok(new.probability - old.probability)
    }
}

/// Pre-window moments: `E[A_T] = S + mu (tau - delta/2)`,
/// `Var(A_T) = sigma^2 (tau - 2 delta / 3)` (blueprint 3.2, appendix C.1).
/// Returns mean, variance, and `d E[A_T] / d S`.
fn before_window_moments(state: &DiffusionState, tau: f64, delta: f64) -> (f64, f64, f64) {
    let mean = state.level + state.drift_per_second * (tau - 0.5 * delta);
    let variance = state.volatility_per_root_second.powi(2) * (tau - 2.0 * delta / 3.0).max(0.0);
    (mean, variance, 1.0)
}

/// In-window moments with realised carry `C_t`:
/// `E[A_T] = (C_t + r S + mu r^2 / 2) / delta`, `Var(A_T) = sigma^2 r^3 / (3 delta^2)`
/// (blueprint 3.2, appendix C.2).
fn inside_window_moments(
    state: &DiffusionState,
    remaining: f64,
    delta: f64,
    carry: f64,
) -> (f64, f64, f64) {
    let mean =
        (carry + remaining * state.level + 0.5 * state.drift_per_second * remaining * remaining)
            / delta;
    let variance =
        state.volatility_per_root_second.powi(2) * remaining.powi(3) / (3.0 * delta * delta);
    (mean, variance, remaining / delta)
}

/// Sensitivity of fair log-odds to the benchmark level, with units in the names.
///
/// `per_price_unit` is `dL*/dS`; `per_log_price` is `dL*/d log S = S dL*/dS`.
/// Appendix C.8: multiplying a price increment by `per_log_price` is dimensionally
/// wrong, so the two accessors below apply the matching increment kind.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TransportJacobian {
    pub per_price_unit: f64,
    pub per_log_price: f64,
    pub level: f64,
}

impl TransportJacobian {
    /// First-order log-odds response to a level increment `dS`.
    pub fn from_level_increment(&self, increment: f64) -> f64 {
        self.per_price_unit * increment
    }

    /// First-order log-odds response to a log-level increment `d log S`.
    pub fn from_log_increment(&self, increment: f64) -> f64 {
        self.per_log_price * increment
    }
}

/// Level and log-level transport Jacobians for a published fair state.
pub fn transport_jacobian(
    fair: &FairState,
    state: &DiffusionState,
    comparison: SettlementComparison,
) -> Result<TransportJacobian, MathError> {
    let standard_deviation = fair.variance.sqrt();
    if standard_deviation <= 0.0 {
        return Err(MathError::OutsideEnvelope(
            "transport Jacobian is undefined once settlement variance has collapsed".to_owned(),
        ));
    }
    let p = fair.probability;
    let density = normal_pdf(fair.standard_score);
    let payoff_sign = if comparison.yes_is_upside() {
        1.0
    } else {
        -1.0
    };
    let per_price_unit =
        payoff_sign * density * fair.mean_gradient / (standard_deviation * p * (1.0 - p));
    Ok(TransportJacobian {
        per_price_unit: finite("level Jacobian", per_price_unit)?,
        per_log_price: finite("log-level Jacobian", state.level * per_price_unit)?,
        level: state.level,
    })
}

/// Exact required remaining mean of the official final-window accumulator.
///
/// Held as the exact rational `numerator_micros / remaining` so the recursion is
/// integer arithmetic and cannot drift. `numerator_micros = N K - sum_{i<=n} x_i`
/// and `remaining = N - n`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequiredRemainingMean {
    numerator_micros: i128,
    remaining: u32,
}

impl RequiredRemainingMean {
    pub const fn numerator_micros(self) -> i128 {
        self.numerator_micros
    }

    pub const fn remaining(self) -> u32 {
        self.remaining
    }

    /// True when only the final observation is outstanding, so the recursion must
    /// not be stepped and the market resolves by direct comparison instead.
    pub const fn is_final_observation(self) -> bool {
        self.remaining == 1
    }

    /// The exact rational value in micro-units.
    pub fn value_micros(self) -> f64 {
        self.numerator_micros as f64 / f64::from(self.remaining)
    }

    /// Blueprint 3.2 recursion
    /// `R_{n+1} = ((N - n) R_n - x_{n+1}) / (N - n - 1)`, valid only for `n <= N - 2`.
    ///
    /// In exact rational form the numerator simply loses `x_{n+1}` and the
    /// denominator loses one. The guard is the whole point: at `n = N - 1` the
    /// denominator would be zero and the final observation resolves the market
    /// directly.
    pub fn step(self, next_micros: i64) -> Result<Self, MathError> {
        if self.remaining <= 1 {
            return Err(MathError::invalid(
                "final-window recursion is undefined at n = N - 1; resolve the last observation directly",
            ));
        }
        let numerator = self
            .numerator_micros
            .checked_sub(i128::from(next_micros))
            .ok_or_else(|| MathError::invalid("accumulator numerator overflow"))?;
        Ok(Self {
            numerator_micros: numerator,
            remaining: self.remaining - 1,
        })
    }
}

/// Accumulator state: still open with a required remaining mean, or resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum AccumulatorState {
    Open(RequiredRemainingMean),
    Resolved { yes_wins: bool },
}

/// What an authoritative relay reconciliation actually did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccumulatorReconciliation {
    /// The authoritative count advanced by `added` observations; missed relay
    /// frames were repaired from the authoritative average in the same step.
    Advanced { added: u32 },
    /// The frame repeated an already-reconciled count. No sample was added.
    Duplicate,
}

/// The official final-window accumulator, in exact fixed-point micro-units.
///
/// Every quantity that decides the contract is integer arithmetic. Floating point
/// appears only when a value is handed to a statistical model. The authoritative
/// source of the sum is the relay's own windowed average and count; a raw value
/// is folded in only when the authoritative fields are absent, and repeated relay
/// frames can never double-count because reconciliation is keyed on the official
/// count, not on message arrival.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementAccumulator {
    target_micros: i64,
    final_count: u32,
    observed_count: u32,
    sum_micros: i128,
    comparison: SettlementComparison,
}

impl SettlementAccumulator {
    pub fn new(
        target_micros: i64,
        final_count: u32,
        comparison: SettlementComparison,
    ) -> Result<Self, MathError> {
        if final_count == 0 {
            return Err(MathError::invalid(
                "accumulator final observation count must be positive",
            ));
        }
        Ok(Self {
            target_micros,
            final_count,
            observed_count: 0,
            sum_micros: 0,
            comparison,
        })
    }

    pub const fn final_count(&self) -> u32 {
        self.final_count
    }

    pub const fn observed_count(&self) -> u32 {
        self.observed_count
    }

    pub const fn remaining_count(&self) -> u32 {
        self.final_count - self.observed_count
    }

    pub const fn sum_micros(&self) -> i128 {
        self.sum_micros
    }

    pub const fn comparison(&self) -> SettlementComparison {
        self.comparison
    }

    /// Fold in one raw observation. Fallback path for a relay frame that carries
    /// no authoritative average/count; the authoritative path is
    /// [`Self::reconcile_authoritative`].
    pub fn observe(&mut self, value_micros: i64) -> Result<(), MathError> {
        if self.observed_count >= self.final_count {
            return Err(MathError::invalid(
                "accumulator already holds its final observation",
            ));
        }
        self.sum_micros = self
            .sum_micros
            .checked_add(i128::from(value_micros))
            .ok_or_else(|| MathError::invalid("accumulator sum overflow"))?;
        self.observed_count += 1;
        Ok(())
    }

    /// Reconcile against the relay's authoritative windowed average and count.
    ///
    /// The relay publishes the running average and the number of observations it
    /// covers. `sum = round(average * count)` replaces the local fold entirely, so
    /// repeated frames are idempotent and a missed frame is repaired the moment
    /// the next authoritative frame arrives. A regressed count is rejected: the
    /// official accumulator is monotone within one window.
    pub fn reconcile_authoritative(
        &mut self,
        average_micros: f64,
        count: u32,
    ) -> Result<AccumulatorReconciliation, MathError> {
        finite("authoritative average", average_micros)?;
        if count > self.final_count {
            return Err(MathError::invalid(
                "authoritative count exceeds the market's final observation count",
            ));
        }
        if count < self.observed_count {
            return Err(MathError::invalid(
                "authoritative count regressed within one window",
            ));
        }
        if count == self.observed_count {
            return Ok(AccumulatorReconciliation::Duplicate);
        }
        let sum = average_micros * f64::from(count);
        if !sum.is_finite() || sum.abs() >= i128::MAX as f64 {
            return Err(MathError::invalid("authoritative sum overflow"));
        }
        let added = count - self.observed_count;
        self.sum_micros = sum.round() as i128;
        self.observed_count = count;
        Ok(AccumulatorReconciliation::Advanced { added })
    }

    /// Exact state after the observations received so far.
    pub fn state(&self) -> AccumulatorState {
        let total_required = i128::from(self.final_count) * i128::from(self.target_micros);
        if self.observed_count == self.final_count {
            return AccumulatorState::Resolved {
                yes_wins: self
                    .comparison
                    .yes_wins_exact(self.sum_micros, total_required),
            };
        }
        AccumulatorState::Open(RequiredRemainingMean {
            numerator_micros: total_required - self.sum_micros,
            remaining: self.final_count - self.observed_count,
        })
    }
}

/// Production variance of the mean of future observations at their actual times.
///
/// `Var(mean X_f) = sigma^2 / m^2 * sum_i sum_j min(d_i, d_j)` (blueprint 3.2).
/// The observation times are the real ones, not an assumed uniform grid.
pub fn future_mean_variance(
    volatility_per_root_second: f64,
    future_times_seconds: &[f64],
) -> Result<f64, MathError> {
    if future_times_seconds.is_empty() {
        return Err(MathError::invalid(
            "future observation times must not be empty",
        ));
    }
    let mut previous = 0.0f64;
    for &d in future_times_seconds {
        finite("future observation time", d)?;
        if d <= previous {
            return Err(MathError::invalid(
                "future observation times must be strictly increasing and positive",
            ));
        }
        previous = d;
    }
    let m = future_times_seconds.len() as f64;
    let mut total = 0.0f64;
    for &di in future_times_seconds {
        for &dj in future_times_seconds {
            total += di.min(dj);
        }
    }
    finite(
        "future mean variance",
        volatility_per_root_second.powi(2) * total / (m * m),
    )
}

/// Closed form for equally spaced observations `d_j = j * delta`, retained as the
/// documented oracle for [`future_mean_variance`].
pub fn future_mean_variance_uniform(
    volatility_per_root_second: f64,
    spacing_seconds: f64,
    count: u32,
) -> Result<f64, MathError> {
    if count == 0 {
        return Err(MathError::invalid("observation count must be positive"));
    }
    let m = f64::from(count);
    Ok(
        volatility_per_root_second.powi(2) * spacing_seconds * (m + 1.0) * (2.0 * m + 1.0)
            / (6.0 * m),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;

    fn window() -> SettlementWindow {
        SettlementWindow {
            end_ns: 900 * SECOND,
            averaging_ns: 60 * SECOND,
        }
    }

    fn model() -> SettlementModel {
        SettlementModel {
            window: window(),
            target: 100_000.0,
            comparison: SettlementComparison::GreaterOrEqual,
        }
    }

    fn state(level: f64) -> DiffusionState {
        DiffusionState {
            level,
            drift_per_second: 0.5,
            volatility_per_root_second: 4.0,
        }
    }

    #[test]
    fn pre_window_moments_match_the_closed_form() {
        let m = model();
        let now = 300 * SECOND;
        let fair = m.fair_state(now, &state(100_000.0), None).expect("fair");
        let tau = 600.0;
        let delta = 60.0;
        assert_eq!(fair.phase, SettlementPhase::BeforeWindow);
        assert!((fair.mean - (100_000.0 + 0.5 * (tau - delta / 2.0))).abs() < 1e-9);
        assert!((fair.variance - 16.0 * (tau - 2.0 * delta / 3.0)).abs() < 1e-9);
        assert!((fair.mean_gradient - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn in_window_moments_match_the_closed_form() {
        let m = model();
        let now = 870 * SECOND;
        let remaining = 30.0;
        let delta = 60.0;
        let carry = 100_000.0 * 30.0;
        let fair = m
            .fair_state(now, &state(100_000.0), Some(carry))
            .expect("fair");
        assert_eq!(fair.phase, SettlementPhase::InsideWindow);
        let expected_mean =
            (carry + remaining * 100_000.0 + 0.5 * 0.5 * remaining * remaining) / delta;
        assert!((fair.mean - expected_mean).abs() < 1e-9);
        assert!((fair.variance - 16.0 * remaining.powi(3) / (3.0 * delta * delta)).abs() < 1e-9);
        assert!((fair.mean_gradient - remaining / delta).abs() < 1e-12);
    }

    #[test]
    fn in_window_state_requires_the_realised_carry() {
        assert!(
            model()
                .fair_state(870 * SECOND, &state(100_000.0), None)
                .is_err()
        );
    }

    #[test]
    fn probability_is_side_symmetric_around_the_target() {
        let m = model();
        let now = 300 * SECOND;
        let up = m.fair_state(now, &state(100_300.0), None).expect("fair");
        let down = m.fair_state(now, &state(99_700.0), None).expect("fair");
        // Symmetric level offsets about the drift-adjusted mean give complementary
        // probabilities, so YES and NO see one engine rather than two.
        let centre = m.fair_state(now, &state(100_000.0), None).expect("fair");
        let offset = centre.mean - m.target;
        let mirrored = m
            .fair_state(now, &state(100_000.0 - 2.0 * offset), None)
            .expect("fair");
        assert!((centre.probability + mirrored.probability - 1.0).abs() < 1e-12);
        assert!(up.probability > centre.probability);
        assert!(down.probability < centre.probability);
    }

    #[test]
    fn direct_recomputation_and_the_level_jacobian_agree_for_small_moves() {
        let m = model();
        let now = 300 * SECOND;
        let base = state(100_000.0);
        let fair = m.fair_state(now, &base, None).expect("fair");
        let jacobian = transport_jacobian(&fair, &base, m.comparison).expect("jacobian");

        let bump = 1e-4;
        let moved = state(100_000.0 + bump);
        let direct = m
            .recompute_probability_delta(now, &base, &moved, None)
            .expect("delta");
        let moved_fair = m.fair_state(now, &moved, None).expect("fair");
        let direct_log_odds = moved_fair.log_odds - fair.log_odds;
        let linear = jacobian.from_level_increment(bump);
        assert!(direct > 0.0);
        assert!((direct_log_odds - linear).abs() < 1e-8);
    }

    #[test]
    fn inverse_contract_level_jacobian_has_the_opposite_sign() {
        let mut inverse = model();
        inverse.comparison = SettlementComparison::LessOrEqual;
        let now = 300 * SECOND;
        let base = state(100_000.0);
        let fair = inverse.fair_state(now, &base, None).expect("fair");
        let jacobian = transport_jacobian(&fair, &base, inverse.comparison).expect("jacobian");
        let bump = 1e-4;
        let moved = state(base.level + bump);
        let moved_fair = inverse.fair_state(now, &moved, None).expect("moved fair");
        let direct_log_odds = moved_fair.log_odds - fair.log_odds;
        assert!(jacobian.per_price_unit < 0.0);
        assert!(direct_log_odds < 0.0);
        assert!((direct_log_odds - jacobian.from_level_increment(bump)).abs() < 1e-8);
    }

    #[test]
    fn log_level_jacobian_carries_the_missing_level_factor() {
        let m = model();
        let base = state(100_000.0);
        let fair = m.fair_state(300 * SECOND, &base, None).expect("fair");
        let jacobian = transport_jacobian(&fair, &base, m.comparison).expect("jacobian");
        assert!(
            (jacobian.per_log_price - base.level * jacobian.per_price_unit).abs()
                < 1e-9 * jacobian.per_log_price.abs()
        );
        // A one-dollar move applied through the two units differs by exactly S.
        let level_response = jacobian.from_level_increment(1.0);
        let log_response = jacobian.from_log_increment(1.0 / base.level);
        assert!((level_response - log_response).abs() < 1e-12);
    }

    #[test]
    fn direct_recomputation_beats_the_jacobian_on_a_large_move() {
        let m = model();
        let now = 300 * SECOND;
        let base = state(100_000.0);
        let fair = m.fair_state(now, &base, None).expect("fair");
        let jacobian = transport_jacobian(&fair, &base, m.comparison).expect("jacobian");
        let shocked = state(100_400.0);
        let exact = m.fair_state(now, &shocked, None).expect("fair").log_odds - fair.log_odds;
        let linear = jacobian.from_level_increment(400.0);
        // The linear extrapolation overshoots badly; the engine must not use it here.
        assert!((linear - exact).abs() > 0.05 * exact.abs());
    }

    #[test]
    fn accumulator_recursion_matches_the_direct_formula_exactly() {
        let target = 100_000_000_000i64;
        let n = 60u32;
        let observations: Vec<i64> = (0..n)
            .map(|i| target + i64::from(i) * 1_000_000 - 25_000_000)
            .collect();

        let mut accumulator =
            SettlementAccumulator::new(target, n, SettlementComparison::GreaterOrEqual)
                .expect("accumulator");
        let AccumulatorState::Open(mut recursive) = accumulator.state() else {
            panic!("accumulator starts open");
        };

        for (index, value) in observations.iter().copied().enumerate() {
            let step_result = recursive.step(value);
            accumulator.observe(value).expect("observe");
            let observed = index as u32 + 1;
            if observed < n {
                let stepped = step_result.expect("recursion is defined below n = N - 1");
                let AccumulatorState::Open(direct) = accumulator.state() else {
                    panic!("accumulator is still open");
                };
                assert_eq!(stepped, direct, "recursion diverged at n = {observed}");
                recursive = stepped;
            } else {
                assert!(
                    step_result.is_err(),
                    "recursion must refuse to step past n = N - 1"
                );
            }
        }
    }

    #[test]
    fn final_window_recursion_refuses_the_terminal_step() {
        let mut accumulator =
            SettlementAccumulator::new(100, 3, SettlementComparison::GreaterOrEqual)
                .expect("accumulator");
        accumulator.observe(100).expect("observe");
        accumulator.observe(100).expect("observe");
        let AccumulatorState::Open(required) = accumulator.state() else {
            panic!("still open");
        };
        assert!(required.is_final_observation());
        assert_eq!(required.remaining(), 1);
        assert_eq!(required.numerator_micros(), 100);
        assert!(required.step(100).is_err());
    }

    #[test]
    fn accumulator_resolves_by_exact_integer_comparison() {
        let mut low = SettlementAccumulator::new(100, 2, SettlementComparison::GreaterOrEqual)
            .expect("accumulator");
        low.observe(99).expect("observe");
        low.observe(100).expect("observe");
        assert_eq!(low.state(), AccumulatorState::Resolved { yes_wins: false });

        let mut exact = SettlementAccumulator::new(100, 2, SettlementComparison::GreaterOrEqual)
            .expect("accumulator");
        exact.observe(99).expect("observe");
        exact.observe(101).expect("observe");
        assert_eq!(exact.state(), AccumulatorState::Resolved { yes_wins: true });
        assert!(exact.observe(100).is_err());

        // The strict operator flips the boundary case, and an inverted market
        // resolves the same statistic to the opposite side.
        let mut strict =
            SettlementAccumulator::new(100, 2, SettlementComparison::Greater).expect("accumulator");
        strict.observe(99).expect("observe");
        strict.observe(101).expect("observe");
        assert_eq!(
            strict.state(),
            AccumulatorState::Resolved { yes_wins: false }
        );

        let mut below =
            SettlementAccumulator::new(100, 2, SettlementComparison::Less).expect("accumulator");
        below.observe(99).expect("observe");
        below.observe(100).expect("observe");
        assert_eq!(below.state(), AccumulatorState::Resolved { yes_wins: true });
    }

    #[test]
    fn authoritative_reconciliation_is_idempotent_and_repairs_missed_frames() {
        let mut accumulator =
            SettlementAccumulator::new(100_000_000, 10, SettlementComparison::GreaterOrEqual)
                .expect("accumulator");
        // The relay publishes the running average and count. Three observations
        // at an average of 100_000_100 micro-units.
        let step = accumulator
            .reconcile_authoritative(100_000_100.0, 3)
            .expect("reconcile");
        assert_eq!(step, AccumulatorReconciliation::Advanced { added: 3 });
        assert_eq!(accumulator.observed_count(), 3);
        assert_eq!(accumulator.sum_micros(), 300_000_300);

        // The same frame again adds nothing.
        let duplicate = accumulator
            .reconcile_authoritative(100_000_100.0, 3)
            .expect("reconcile");
        assert_eq!(duplicate, AccumulatorReconciliation::Duplicate);
        assert_eq!(accumulator.sum_micros(), 300_000_300);

        // Two missed relay frames are repaired by the next authoritative one.
        let repaired = accumulator
            .reconcile_authoritative(100_000_200.0, 6)
            .expect("reconcile");
        assert_eq!(repaired, AccumulatorReconciliation::Advanced { added: 3 });
        assert_eq!(accumulator.observed_count(), 6);
        assert_eq!(accumulator.sum_micros(), 600_001_200);

        // A regressed or overflowing count is a lane fact, not silent corruption.
        assert!(accumulator.reconcile_authoritative(100.0, 5).is_err());
        assert!(accumulator.reconcile_authoritative(100.0, 11).is_err());
    }

    #[test]
    fn discrete_in_window_state_uses_actual_remaining_times() {
        let m = model();
        let mut accumulator =
            SettlementAccumulator::new(100_000_000_000, 60, SettlementComparison::GreaterOrEqual)
                .expect("accumulator");
        accumulator
            .reconcile_authoritative(100_000_000_000.0, 57)
            .expect("reconcile");
        let diffusion = state(100_000.0);
        let times = [1.0, 2.0, 3.0];
        let fair = m
            .fair_state_discrete(&diffusion, &accumulator, &times)
            .expect("fair");
        assert_eq!(fair.phase, SettlementPhase::InsideWindow);
        // E[A_T] = (57 * 100000 + 3 * 100000 + 0.5 * (1 + 2 + 3)) / 60 levels.
        let expected_mean = (57.0 * 100_000.0 + 3.0 * 100_000.0 + 0.5 * 6.0) / 60.0;
        assert!((fair.mean - expected_mean).abs() < 1e-6);
        let future = future_mean_variance(4.0, &times).expect("variance");
        assert!((fair.variance - (3.0f64 / 60.0).powi(2) * future).abs() < 1e-9);
        assert!((fair.mean_gradient - 3.0 / 60.0).abs() < 1e-12);

        // A mismatched time grid is rejected rather than silently rescaled.
        assert!(
            m.fair_state_discrete(&diffusion, &accumulator, &[1.0])
                .is_err()
        );
    }

    #[test]
    fn future_mean_variance_matches_the_uniform_oracle() {
        let sigma = 3.0;
        let spacing = 0.25;
        for m in [1u32, 2, 5, 17, 60] {
            let times: Vec<f64> = (1..=m).map(|j| f64::from(j) * spacing).collect();
            let actual = future_mean_variance(sigma, &times).expect("variance");
            let oracle = future_mean_variance_uniform(sigma, spacing, m).expect("oracle");
            assert!(
                (actual - oracle).abs() < 1e-9 * oracle,
                "m = {m}: {actual} vs {oracle}"
            );
        }
    }

    #[test]
    fn future_mean_variance_uses_irregular_times() {
        let uneven = future_mean_variance(1.0, &[0.1, 5.0, 5.1]).expect("variance");
        let even = future_mean_variance(1.0, &[1.7, 3.4, 5.1]).expect("variance");
        assert!((uneven - even).abs() > 1e-6);
    }

    #[test]
    fn future_mean_variance_rejects_non_causal_time_grids() {
        assert!(future_mean_variance(1.0, &[]).is_err());
        assert!(future_mean_variance(1.0, &[1.0, 1.0]).is_err());
        assert!(future_mean_variance(1.0, &[-1.0]).is_err());
    }

    #[test]
    fn window_phase_tracks_the_receive_clock() {
        let w = window();
        assert_eq!(w.phase(0), SettlementPhase::BeforeWindow);
        assert_eq!(w.phase(839 * SECOND), SettlementPhase::BeforeWindow);
        assert_eq!(w.phase(840 * SECOND), SettlementPhase::InsideWindow);
        assert_eq!(w.phase(900 * SECOND), SettlementPhase::Settled);
    }
}
