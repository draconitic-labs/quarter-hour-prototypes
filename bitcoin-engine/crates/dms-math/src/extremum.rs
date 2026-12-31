//! Baseline causal turning and profitable-first-passage evidence.
//!
//! Blueprint v5 sections 4.2 and 8 of the flagship design. A local minimum is never
//! defined retrospectively: the production object is the probability that the
//! profit event happens *first*, against the competing adverse, thesis-break, and
//! quote-loss events. Future extrema are labels for evaluation, never features.
//!
//! The transparent baseline lives here so the flagship can trade while richer
//! challengers train or go stale. Nothing in this module can veto the engine; a
//! stale or invalid challenger simply leaves the baseline in place.

use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::numeric::finite;
use crate::settlement::NANOS_PER_SECOND;

/// Cause-specific hazards for the events that race after a candidate entry.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct CompetingHazards {
    /// The executable bid clears the entry ask and all costs by the target.
    pub profit: f64,
    /// Adverse executable excursion beyond the state-dependent allowance.
    pub adverse: f64,
    /// The fair/driver thesis is invalidated.
    pub driver_break: f64,
    /// The attractive entry quote cancels or loses accessible depth.
    pub quote_loss: f64,
}

impl CompetingHazards {
    pub fn total(self) -> f64 {
        self.profit + self.adverse + self.driver_break + self.quote_loss
    }

    pub fn validate(self) -> Result<(), MathError> {
        for (label, value) in [
            ("profit hazard", self.profit),
            ("adverse hazard", self.adverse),
            ("driver-break hazard", self.driver_break),
            ("quote-loss hazard", self.quote_loss),
        ] {
            finite(label, value)?;
            if value < 0.0 {
                return Err(MathError::invalid("hazards must be non-negative"));
            }
        }
        Ok(())
    }
}

/// Cause-specific first-passage probabilities over one opportunity horizon.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FirstPassage {
    pub turn_probability: f64,
    pub adverse_probability: f64,
    pub driver_break_probability: f64,
    pub quote_loss_probability: f64,
    /// Nothing resolved before the horizon expired.
    pub survival: f64,
    pub horizon_seconds: f64,
}

impl FirstPassage {
    /// The four causes plus survival partition the horizon exactly.
    pub fn total_mass(&self) -> f64 {
        self.turn_probability
            + self.adverse_probability
            + self.driver_break_probability
            + self.quote_loss_probability
            + self.survival
    }
}

/// `P(cause j first by h)` for piecewise-constant cause-specific hazards
/// (blueprint 4.2 and appendix C.7).
pub fn first_passage(
    hazards: CompetingHazards,
    horizon_seconds: f64,
) -> Result<FirstPassage, MathError> {
    hazards.validate()?;
    if horizon_seconds < 0.0 || !horizon_seconds.is_finite() {
        return Err(MathError::invalid(
            "opportunity horizon must be finite and non-negative",
        ));
    }
    let total = hazards.total();
    let survival = (-total * horizon_seconds).exp();
    let resolved = 1.0 - survival;
    let share = |hazard: f64| {
        if total > 0.0 {
            hazard / total * resolved
        } else {
            0.0
        }
    };
    Ok(FirstPassage {
        turn_probability: share(hazards.profit),
        adverse_probability: share(hazards.adverse),
        driver_break_probability: share(hazards.driver_break),
        quote_loss_probability: share(hazards.quote_loss),
        survival,
        horizon_seconds,
    })
}

/// Probability that a resting or in-flight order fills before the quote is
/// revised away, over the measured order-path latency.
pub fn fill_before_quote_loss(
    fill_hazard: f64,
    loss_hazard: f64,
    latency_seconds: f64,
) -> Result<f64, MathError> {
    finite("fill hazard", fill_hazard)?;
    finite("quote-loss hazard", loss_hazard)?;
    if fill_hazard < 0.0 || loss_hazard < 0.0 || latency_seconds < 0.0 {
        return Err(MathError::invalid("quote race inputs must be non-negative"));
    }
    let total = fill_hazard + loss_hazard;
    if total <= 0.0 {
        return Ok(0.0);
    }
    Ok(fill_hazard / total * (1.0 - (-total * latency_seconds).exp()))
}

/// Transparent log-linear cause-specific hazard, the production baseline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HazardModel {
    pub intercept: f64,
    pub coefficients: Vec<f64>,
    pub maximum_intensity: f64,
}

impl HazardModel {
    pub fn validate(&self, expected_width: usize) -> Result<(), MathError> {
        finite("hazard intercept", self.intercept)?;
        if self.coefficients.len() != expected_width {
            return Err(MathError::invalid(
                "hazard coefficients do not match the feature schema",
            ));
        }
        for &coefficient in &self.coefficients {
            finite("hazard coefficient", coefficient)?;
        }
        if self.maximum_intensity <= 0.0 || !self.maximum_intensity.is_finite() {
            return Err(MathError::invalid(
                "hazard maximum intensity must be finite and positive",
            ));
        }
        Ok(())
    }

    pub fn intensity(&self, features: &[f64]) -> Result<f64, MathError> {
        self.validate(features.len())?;
        let score: f64 = self
            .coefficients
            .iter()
            .zip(features.iter())
            .map(|(w, x)| w * x)
            .sum::<f64>()
            + self.intercept;
        finite("hazard score", score)?;
        Ok(score.exp().min(self.maximum_intensity))
    }
}

/// The causal feature vector shared by every cause-specific hazard.
///
/// All entries are one-sided estimates published by the jet, transport, phase, and
/// quote lanes. None of them is a retrospective marker.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct TurningFeatures {
    pub gap: f64,
    pub fisher_gap: f64,
    pub fair_velocity: f64,
    pub market_velocity: f64,
    pub fair_acceleration: f64,
    pub incorporated_fraction: f64,
    pub coherence: f64,
    pub loop_score: f64,
    pub quote_survival: f64,
    /// Side-signed fair velocity divided by its own published standard error
    /// (scale-free margin; zero when the jet cannot state one).
    pub margin_velocity: f64,
    /// Share of realized benchmark variance attributed to jumps, in `[0, 1]`.
    pub jump_share: f64,
    /// Natural log of effective over prior volatility (zero at the anchor).
    pub volatility_log_ratio: f64,
    /// Side-signed, provenance-collapsed external prediction-market edge.
    /// A one-sided book contributes only in proportion to the probability
    /// interval it actually identifies.
    pub prediction_market_turning: f64,
    /// Side-signed, reliability/provenance-collapsed leader acceleration.
    pub leader_acceleration: f64,
    /// Reliability/provenance-collapsed leader quoted spread in ppm of mid.
    pub leader_spread_ppm: f64,
    /// Side-signed leader touch-depth imbalance.
    pub leader_depth_imbalance: f64,
    /// Side-signed change in leader touch-depth imbalance.
    pub leader_depth_flow: f64,
}

impl TurningFeatures {
    pub const WIDTH: usize = 17;

    pub const fn vector(&self) -> [f64; Self::WIDTH] {
        [
            self.gap,
            self.fisher_gap,
            self.fair_velocity,
            self.market_velocity,
            self.fair_acceleration,
            self.incorporated_fraction,
            self.coherence,
            self.loop_score,
            self.quote_survival,
            self.margin_velocity,
            self.jump_share,
            self.volatility_log_ratio,
            self.prediction_market_turning,
            self.leader_acceleration,
            self.leader_spread_ppm,
            self.leader_depth_imbalance,
            self.leader_depth_flow,
        ]
    }
}

/// The four cause-specific baselines that define one turning model.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TurningModel {
    pub profit: HazardModel,
    pub adverse: HazardModel,
    pub driver_break: HazardModel,
    pub quote_loss: HazardModel,
}

impl TurningModel {
    pub fn validate(&self) -> Result<(), MathError> {
        for model in [
            &self.profit,
            &self.adverse,
            &self.driver_break,
            &self.quote_loss,
        ] {
            model.validate(TurningFeatures::WIDTH)?;
        }
        Ok(())
    }

    pub fn hazards(&self, features: &TurningFeatures) -> Result<CompetingHazards, MathError> {
        let x = features.vector();
        Ok(CompetingHazards {
            profit: self.profit.intensity(&x)?,
            adverse: self.adverse.intensity(&x)?,
            driver_break: self.driver_break.intensity(&x)?,
            quote_loss: self.quote_loss.intensity(&x)?,
        })
    }
}

/// Why an apparent trough or peak might not be real (flagship design 8.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtremumExplanation {
    Genuine,
    DriverFade,
    SingleVenueArtifact,
    AlreadyIncorporated,
    LiquidityVacuum,
    ToxicQuote,
    CascadeContinuation,
    PinNoise,
    SourceDegradation,
    InventoryShock,
    RepeatedFailedConvergence,
}

impl ExtremumExplanation {
    pub const ALL: [Self; 11] = [
        Self::Genuine,
        Self::DriverFade,
        Self::SingleVenueArtifact,
        Self::AlreadyIncorporated,
        Self::LiquidityVacuum,
        Self::ToxicQuote,
        Self::CascadeContinuation,
        Self::PinNoise,
        Self::SourceDegradation,
        Self::InventoryShock,
        Self::RepeatedFailedConvergence,
    ];

    pub const fn code(self) -> &'static str {
        match self {
            Self::Genuine => "EXTREMUM_GENUINE",
            Self::DriverFade => "EXTREMUM_DRIVER_FADE",
            Self::SingleVenueArtifact => "EXTREMUM_SINGLE_VENUE",
            Self::AlreadyIncorporated => "EXTREMUM_ALREADY_INCORPORATED",
            Self::LiquidityVacuum => "EXTREMUM_LIQUIDITY_VACUUM",
            Self::ToxicQuote => "EXTREMUM_TOXIC_QUOTE",
            Self::CascadeContinuation => "EXTREMUM_CASCADE",
            Self::PinNoise => "EXTREMUM_PIN_NOISE",
            Self::SourceDegradation => "EXTREMUM_SOURCE_DEGRADATION",
            Self::InventoryShock => "EXTREMUM_INVENTORY_SHOCK",
            Self::RepeatedFailedConvergence => "EXTREMUM_REPEATED_CONVERGENCE",
        }
    }

    /// Some fake-extremum categories argue for the opposite side rather than for
    /// standing aside; the coordinator needs that distinction.
    pub const fn supports_opposite_side(self) -> bool {
        matches!(self, Self::InventoryShock | Self::LiquidityVacuum)
    }
}

/// Posterior weight over the competing explanations. Not a binary safe/unsafe flag.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ExplanationPosterior {
    weights: [f64; 11],
}

impl ExplanationPosterior {
    /// Softmax over log-scores, shifted by the maximum for numerical stability.
    pub fn from_scores(scores: [f64; 11]) -> Result<Self, MathError> {
        let largest = scores.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        finite("explanation score", largest)?;
        let mut weights = [0.0f64; 11];
        let mut total = 0.0f64;
        for (weight, score) in weights.iter_mut().zip(scores.iter()) {
            *weight = (score - largest).exp();
            total += *weight;
        }
        if total <= 0.0 || !total.is_finite() {
            return Err(MathError::OutsideEnvelope(
                "explanation posterior collapsed".to_owned(),
            ));
        }
        for weight in &mut weights {
            *weight /= total;
        }
        Ok(Self { weights })
    }

    pub fn weight(&self, explanation: ExtremumExplanation) -> f64 {
        ExtremumExplanation::ALL
            .iter()
            .position(|candidate| *candidate == explanation)
            .map_or(0.0, |index| self.weights[index])
    }

    pub fn genuine(&self) -> f64 {
        self.weight(ExtremumExplanation::Genuine)
    }

    pub fn dominant(&self) -> (ExtremumExplanation, f64) {
        let mut best = (ExtremumExplanation::Genuine, self.weights[0]);
        for (explanation, weight) in ExtremumExplanation::ALL.iter().zip(self.weights.iter()) {
            if *weight > best.1 {
                best = (*explanation, *weight);
            }
        }
        best
    }

    /// Total posterior mass on explanations that argue for the opposite side.
    pub fn opposite_side_mass(&self) -> f64 {
        ExtremumExplanation::ALL
            .iter()
            .zip(self.weights.iter())
            .filter(|(explanation, _)| explanation.supports_opposite_side())
            .map(|(_, weight)| *weight)
            .sum()
    }
}

/// Typed causal inputs to the competing-explanation classifier.
///
/// Every entry is observable at decision time from the engine's own state; none
/// is a retrospective marker. Units are dimensionless normalised quantities
/// except where named.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct ExplanationFeatures {
    /// Side-signed fair-minus-market gap in Fisher coordinates.
    pub fisher_gap: f64,
    /// Side-signed fair Fisher velocity, per second.
    pub fair_velocity: f64,
    /// Side-signed fair Fisher acceleration, per second squared.
    pub fair_acceleration: f64,
    /// Side-signed market Fisher velocity, per second.
    pub market_velocity: f64,
    /// Fraction of the current fair impulse the kernel says is incorporated.
    pub incorporated_fraction: f64,
    /// Best phase-band coherence in `[0, 1]`.
    pub coherence: f64,
    /// Cross-venue deviation of the mesh, as a fraction of the erroneous screen
    /// threshold (`>= 1` means at least one venue is at the exclusion boundary).
    pub venue_disagreement: f64,
    /// Current spread as a multiple of its recent average (`> 1` widening).
    pub spread_expansion: f64,
    /// Displayed depth at the touch as a multiple of its recent average.
    pub touch_depth_ratio: f64,
    /// Kalshi book event intensity as a multiple of its stationary mean.
    pub book_intensity_ratio: f64,
    /// Benchmark innovation intensity as a multiple of its stationary mean.
    pub benchmark_intensity_ratio: f64,
    /// Side-signed market innovation without matching fair innovation, in
    /// log-odds over the recent transport window.
    pub unexplained_market_move: f64,
    /// Count of failed gap convergences in the rolling window.
    pub failed_convergences: f64,
    /// One when inside the final averaging window, zero before it.
    pub inside_final_window: f64,
    /// Distance of the required remaining mean from the current level, in
    /// current-volatility units (small means pin pressure).
    pub pin_distance: f64,
    /// Product of degraded-lane variance multipliers minus one (zero = healthy).
    pub lane_degradation: f64,
    /// Side-signed fair velocity over its published standard error.
    pub margin_velocity: f64,
    /// Share of realized benchmark variance attributed to jumps, in `[0, 1]`.
    pub jump_share: f64,
    /// Natural log of effective over prior volatility (zero at the anchor).
    pub volatility_log_ratio: f64,
    /// Side-signed sequential direction evidence of the active thesis
    /// (`log Λ` of the drift-sign SPRT); zero without a matching thesis.
    pub thesis_direction_llr: f64,
    /// Reversal CUSUM of the matching thesis; zero without one.
    pub thesis_reversal_cusum: f64,
}

impl ExplanationFeatures {
    pub const WIDTH: usize = 21;

    pub const fn vector(&self) -> [f64; Self::WIDTH] {
        [
            self.fisher_gap,
            self.fair_velocity,
            self.fair_acceleration,
            self.market_velocity,
            self.incorporated_fraction,
            self.coherence,
            self.venue_disagreement,
            self.spread_expansion,
            self.touch_depth_ratio,
            self.book_intensity_ratio,
            self.benchmark_intensity_ratio,
            self.unexplained_market_move,
            self.failed_convergences,
            self.inside_final_window,
            self.pin_distance,
            self.lane_degradation,
            self.margin_velocity,
            self.jump_share,
            self.volatility_log_ratio,
            self.thesis_direction_llr,
            self.thesis_reversal_cusum,
        ]
    }
}

/// Linear log-score model over [`ExplanationFeatures`] for one explanation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExplanationScore {
    pub intercept: f64,
    pub coefficients: Vec<f64>,
}

impl ExplanationScore {
    fn score(&self, features: &[f64; ExplanationFeatures::WIDTH]) -> Result<f64, MathError> {
        if self.coefficients.len() != ExplanationFeatures::WIDTH {
            return Err(MathError::invalid(
                "explanation coefficients do not match the feature schema",
            ));
        }
        finite(
            "explanation score",
            self.intercept
                + self
                    .coefficients
                    .iter()
                    .zip(features.iter())
                    .map(|(w, x)| w * x)
                    .sum::<f64>(),
        )
    }
}

/// The competing-explanation classifier: one linear log-score per explanation,
/// normalised by softmax into [`ExplanationPosterior`].
///
/// Coefficients are calibration artifacts, not code constants. Until forward
/// calibration exists they are structural values supplied by configuration and
/// must be treated as uncalibrated (the artifact header carries that status).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExplanationModel {
    /// One score model per [`ExtremumExplanation::ALL`] entry, in that order.
    pub scores: Vec<ExplanationScore>,
}

impl ExplanationModel {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.scores.len() != ExtremumExplanation::ALL.len() {
            return Err(MathError::invalid(
                "explanation model must score every explanation exactly once",
            ));
        }
        for score in &self.scores {
            if score.coefficients.len() != ExplanationFeatures::WIDTH {
                return Err(MathError::invalid(
                    "explanation coefficients do not match the feature schema",
                ));
            }
            finite("explanation intercept", score.intercept)?;
            for &coefficient in &score.coefficients {
                finite("explanation coefficient", coefficient)?;
            }
        }
        Ok(())
    }

    pub fn posterior(
        &self,
        features: &ExplanationFeatures,
    ) -> Result<ExplanationPosterior, MathError> {
        self.validate()?;
        let vector = features.vector();
        let mut scores = [0.0f64; 11];
        for (slot, model) in scores.iter_mut().zip(self.scores.iter()) {
            *slot = model.score(&vector)?;
        }
        ExplanationPosterior::from_scores(scores)
    }
}

/// How the explanation posterior reshapes the competing hazards for one side.
///
/// Each cause-specific hazard is multiplied by the likelihood ratio of its
/// supporting posterior mass against the uninformative uniform prior, clamped to
/// `[floor, cap]`. A posterior at the uniform prior therefore changes nothing;
/// concentrated mass amplifies its cause up to `cap`; vanishing mass suppresses
/// it down to `floor`, never to zero — the posterior is evidence, not a veto.
///
/// Cause mapping: genuine feeds the profit hazard; continuation/opposite-side
/// masses (driver fade, already incorporated, cascade, repeated failed
/// convergence, pin noise, and inventory shock) feed the adverse hazard;
/// quote-flavoured masses
/// (toxic quote, liquidity vacuum) feed the quote-loss hazard; degradation
/// masses feed the driver-break hazard.
pub fn modulate_hazards(
    base: CompetingHazards,
    posterior: &ExplanationPosterior,
    floor: f64,
    cap: f64,
) -> Result<CompetingHazards, MathError> {
    if floor <= 0.0 || floor > 1.0 || cap < 1.0 || !cap.is_finite() {
        return Err(MathError::invalid(
            "hazard modulation needs floor in (0, 1] and cap >= 1",
        ));
    }
    let prior = 1.0 / ExtremumExplanation::ALL.len() as f64;
    let scale = |mass: f64, causes: f64| (mass / (prior * causes)).clamp(floor, cap);
    let continuation = posterior.weight(ExtremumExplanation::DriverFade)
        + posterior.weight(ExtremumExplanation::AlreadyIncorporated)
        + posterior.weight(ExtremumExplanation::CascadeContinuation)
        + posterior.weight(ExtremumExplanation::RepeatedFailedConvergence)
        + posterior.weight(ExtremumExplanation::PinNoise)
        + posterior.weight(ExtremumExplanation::InventoryShock);
    let quote = posterior.weight(ExtremumExplanation::ToxicQuote)
        + posterior.weight(ExtremumExplanation::LiquidityVacuum);
    let degradation = posterior.weight(ExtremumExplanation::SourceDegradation)
        + posterior.weight(ExtremumExplanation::SingleVenueArtifact);
    let genuine = posterior.genuine();
    let modulated = CompetingHazards {
        profit: base.profit * scale(genuine, 1.0),
        adverse: base.adverse * scale(continuation, 6.0),
        driver_break: base.driver_break * scale(degradation, 2.0),
        quote_loss: base.quote_loss * scale(quote, 2.0),
    };
    modulated.validate()?;
    Ok(modulated)
}

/// Operator/artifact configuration for one Hawkes excitation state.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct HawkesConfig {
    /// Background intensity `mu`, events per second.
    pub background: f64,
    /// Excitation gain `alpha`, per event.
    pub excitation_gain: f64,
    /// Decay `beta`, per second. Stationarity requires `alpha < beta`.
    pub decay: f64,
}

impl HawkesConfig {
    pub fn build(&self) -> Result<HawkesState, MathError> {
        HawkesState::new(self.background, self.excitation_gain, self.decay)
    }
}

/// Exponential Hawkes excitation state for event clustering (blueprint 4.2).
///
/// One input to the fill model, never the whole fill model.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct HawkesState {
    background: f64,
    excitation_gain: f64,
    decay: f64,
    excitation: f64,
    last_ns: Option<i64>,
}

impl HawkesState {
    pub fn new(background: f64, excitation_gain: f64, decay: f64) -> Result<Self, MathError> {
        if background < 0.0 || !background.is_finite() {
            return Err(MathError::invalid(
                "Hawkes background intensity must be finite and non-negative",
            ));
        }
        if excitation_gain < 0.0 || decay <= 0.0 || excitation_gain >= decay {
            return Err(MathError::invalid(
                "Hawkes stationarity requires 0 <= alpha < beta",
            ));
        }
        Ok(Self {
            background,
            excitation_gain,
            decay,
            excitation: 0.0,
            last_ns: None,
        })
    }

    /// `R_k = e^{-beta (t_k - t_{k-1})} (R_{k-1} + 1)`, the pre-event excitation sum.
    pub fn observe(&mut self, at_ns: i64) -> Result<(), MathError> {
        if let Some(last) = self.last_ns {
            if at_ns < last {
                return Err(MathError::invalid("Hawkes clock moved backwards"));
            }
            let dt = (at_ns - last) as f64 / NANOS_PER_SECOND;
            self.excitation = (-self.decay * dt).exp() * (self.excitation + 1.0);
        } else {
            self.excitation = 0.0;
        }
        self.last_ns = Some(at_ns);
        Ok(())
    }

    /// `lambda(t) = mu + alpha sum_{t_i <= t} e^{-beta (t - t_i)}`.
    pub fn intensity(&self, at_ns: i64) -> f64 {
        let Some(last) = self.last_ns else {
            return self.background;
        };
        if at_ns < last {
            return self.background;
        }
        let dt = (at_ns - last) as f64 / NANOS_PER_SECOND;
        self.excitation_gain.mul_add(
            (self.excitation + 1.0) * (-self.decay * dt).exp(),
            self.background,
        )
    }

    /// `mu beta / (beta - alpha)`.
    pub fn stationary_mean(&self) -> f64 {
        self.background * self.decay / (self.decay - self.excitation_gain)
    }

    /// `E[N_{t+h} - N_t]` from the relaxation solution in appendix C.6.
    pub fn expected_count(&self, at_ns: i64, horizon_seconds: f64) -> Result<f64, MathError> {
        if horizon_seconds < 0.0 || !horizon_seconds.is_finite() {
            return Err(MathError::invalid(
                "Hawkes horizon must be finite and non-negative",
            ));
        }
        let mean = self.stationary_mean();
        let gap = self.decay - self.excitation_gain;
        let excess = (self.intensity(at_ns) - mean) / gap;
        finite(
            "Hawkes expected count",
            mean.mul_add(
                horizon_seconds,
                excess * (1.0 - (-gap * horizon_seconds).exp()),
            ),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;

    fn hazards() -> CompetingHazards {
        CompetingHazards {
            profit: 0.8,
            adverse: 0.3,
            driver_break: 0.2,
            quote_loss: 0.7,
        }
    }

    #[test]
    fn competing_causes_and_survival_partition_the_horizon() {
        for horizon in [0.0_f64, 0.25, 1.0, 30.0] {
            let passage = first_passage(hazards(), horizon).expect("passage");
            assert!(
                (passage.total_mass() - 1.0).abs() < 1e-12,
                "horizon {horizon}: {}",
                passage.total_mass()
            );
        }
    }

    #[test]
    fn cause_shares_follow_the_hazard_ratios() {
        let passage = first_passage(hazards(), 100.0).expect("passage");
        // Over a long horizon the shares converge to the hazard proportions.
        assert!((passage.turn_probability - 0.4).abs() < 1e-6);
        assert!((passage.quote_loss_probability - 0.35).abs() < 1e-6);
        assert!(passage.survival < 1e-12);
    }

    #[test]
    fn a_zero_hazard_state_resolves_nothing_without_dividing_by_zero() {
        let passage = first_passage(CompetingHazards::default(), 5.0).expect("passage");
        assert!((passage.survival - 1.0).abs() < f64::EPSILON);
        assert!(passage.turn_probability.abs() < f64::EPSILON);
        assert!((passage.total_mass() - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn a_worsening_adverse_hazard_lowers_the_turn_probability() {
        let calm = first_passage(hazards(), 2.0).expect("passage");
        let mut stressed = hazards();
        stressed.adverse = 3.0;
        let stressed = first_passage(stressed, 2.0).expect("passage");
        assert!(stressed.turn_probability < calm.turn_probability);
        assert!(stressed.adverse_probability > calm.adverse_probability);
    }

    #[test]
    fn negative_hazards_and_horizons_are_rejected() {
        let mut bad = hazards();
        bad.profit = -1.0;
        assert!(first_passage(bad, 1.0).is_err());
        assert!(first_passage(hazards(), -1.0).is_err());
    }

    #[test]
    fn the_quote_race_is_a_two_cause_competition() {
        let quick = fill_before_quote_loss(4.0, 1.0, 1.0).expect("race");
        let slow = fill_before_quote_loss(1.0, 4.0, 1.0).expect("race");
        assert!(quick > slow);
        assert!(quick < 0.8 + 1e-9);
        assert!(fill_before_quote_loss(0.0, 0.0, 1.0).expect("race").abs() < f64::EPSILON);
        assert!(fill_before_quote_loss(-1.0, 1.0, 1.0).is_err());
    }

    #[test]
    fn hazard_models_consume_the_shared_causal_feature_vector() {
        let features = TurningFeatures {
            gap: 0.4,
            fisher_gap: 0.2,
            fair_velocity: 0.1,
            market_velocity: -0.05,
            fair_acceleration: 0.02,
            incorporated_fraction: 0.3,
            coherence: 0.8,
            loop_score: 0.15,
            quote_survival: 0.6,
            margin_velocity: 1.5,
            jump_share: 0.1,
            volatility_log_ratio: 0.2,
            prediction_market_turning: 0.0,
            leader_acceleration: 0.0,
            leader_spread_ppm: 0.0,
            leader_depth_imbalance: 0.0,
            leader_depth_flow: 0.0,
        };
        assert_eq!(features.vector().len(), TurningFeatures::WIDTH);

        let model = HazardModel {
            intercept: -1.0,
            coefficients: vec![
                1.0, 0.0, 0.5, -0.5, 0.0, -1.0, 0.25, 0.0, 0.5, 0.1, -0.2, 0.3, 0.0, 0.0, 0.0, 0.0,
                0.0,
            ],
            maximum_intensity: 50.0,
        };
        let intensity = model.intensity(&features.vector()).expect("intensity");
        assert!(intensity > 0.0);
        assert!(intensity < 50.0);
        assert!(model.intensity(&[0.0]).is_err());
    }

    #[test]
    fn hazard_intensity_is_clamped_to_its_envelope() {
        let model = HazardModel {
            intercept: 40.0,
            coefficients: vec![1.0],
            maximum_intensity: 25.0,
        };
        let intensity = model.intensity(&[10.0]).expect("intensity");
        assert!((intensity - 25.0).abs() < f64::EPSILON);
    }

    #[test]
    fn explanations_are_a_posterior_not_a_binary_flag() {
        let mut scores = [0.0f64; 11];
        scores[3] = 3.0; // already incorporated
        let posterior = ExplanationPosterior::from_scores(scores).expect("posterior");
        let total: f64 = ExtremumExplanation::ALL
            .iter()
            .map(|e| posterior.weight(*e))
            .sum();
        assert!((total - 1.0).abs() < 1e-12);
        let (dominant, weight) = posterior.dominant();
        assert_eq!(dominant, ExtremumExplanation::AlreadyIncorporated);
        assert!(weight > 0.5);
        assert!(
            posterior.genuine() > 0.0,
            "no explanation is ever ruled out"
        );
    }

    #[test]
    fn some_fake_extremum_categories_argue_for_the_opposite_side() {
        let mut scores = [0.0f64; 11];
        scores[9] = 4.0; // inventory shock
        let posterior = ExplanationPosterior::from_scores(scores).expect("posterior");
        assert!(posterior.opposite_side_mass() > 0.5);
        assert!(ExtremumExplanation::InventoryShock.supports_opposite_side());
        assert!(!ExtremumExplanation::DriverFade.supports_opposite_side());
        assert_eq!(ExtremumExplanation::PinNoise.code(), "EXTREMUM_PIN_NOISE");
    }

    fn neutral_model() -> ExplanationModel {
        ExplanationModel {
            scores: (0..11)
                .map(|_| ExplanationScore {
                    intercept: 0.0,
                    coefficients: vec![0.0; ExplanationFeatures::WIDTH],
                })
                .collect(),
        }
    }

    #[test]
    fn the_explanation_model_is_a_runtime_classifier_over_real_features() {
        let mut model = neutral_model();
        // Score AlreadyIncorporated (index 3) on the incorporated fraction and
        // Genuine (index 0) on the Fisher gap.
        model.scores[3].coefficients[4] = 4.0;
        model.scores[0].coefficients[0] = 4.0;

        let incorporated = ExplanationFeatures {
            incorporated_fraction: 1.0,
            ..ExplanationFeatures::default()
        };
        let posterior = model.posterior(&incorporated).expect("posterior");
        let (dominant, _) = posterior.dominant();
        assert_eq!(dominant, ExtremumExplanation::AlreadyIncorporated);

        let open_gap = ExplanationFeatures {
            fisher_gap: 1.0,
            ..ExplanationFeatures::default()
        };
        let posterior = model.posterior(&open_gap).expect("posterior");
        let (dominant, _) = posterior.dominant();
        assert_eq!(dominant, ExtremumExplanation::Genuine);

        let mut broken = neutral_model();
        broken.scores.pop();
        assert!(broken.posterior(&open_gap).is_err());
    }

    #[test]
    fn a_uniform_posterior_leaves_the_hazards_unchanged() {
        let posterior = ExplanationPosterior::from_scores([0.0; 11]).expect("posterior");
        let base = hazards();
        let modulated = modulate_hazards(base, &posterior, 0.2, 3.0).expect("modulated");
        assert!((modulated.profit - base.profit).abs() < 1e-12);
        assert!((modulated.adverse - base.adverse).abs() < 1e-12);
        assert!((modulated.driver_break - base.driver_break).abs() < 1e-12);
        assert!((modulated.quote_loss - base.quote_loss).abs() < 1e-12);
    }

    #[test]
    fn concentrated_explanations_amplify_their_cause_without_vetoing_others() {
        let mut scores = [0.0f64; 11];
        scores[6] = 6.0; // cascade continuation
        let posterior = ExplanationPosterior::from_scores(scores).expect("posterior");
        let base = hazards();
        let modulated = modulate_hazards(base, &posterior, 0.2, 3.0).expect("modulated");
        assert!(modulated.adverse > base.adverse, "cascade raises adverse");
        // The profit hazard is suppressed but floored, never zeroed.
        assert!(modulated.profit < base.profit);
        assert!(modulated.profit >= 0.2 * base.profit - 1e-12);
        assert!(modulate_hazards(base, &posterior, 0.0, 3.0).is_err());
        assert!(modulate_hazards(base, &posterior, 0.2, 0.5).is_err());
    }

    #[test]
    fn opposite_side_inventory_shock_cannot_amplify_current_side_profit() {
        let mut scores = [0.0f64; 11];
        scores[9] = 8.0; // inventory shock
        let posterior = ExplanationPosterior::from_scores(scores).expect("posterior");
        let base = hazards();
        let modulated = modulate_hazards(base, &posterior, 0.2, 3.0).expect("modulated");
        assert!(
            modulated.adverse > base.adverse,
            "opposite-side evidence must raise the current side's adverse hazard"
        );
        assert!(
            modulated.profit < base.profit,
            "opposite-side evidence must not masquerade as current-side profit"
        );
    }

    #[test]
    fn hawkes_recursion_matches_the_direct_sum() {
        let beta = 1.5f64;
        let mut state = HawkesState::new(0.4, 0.9, beta).expect("state");
        let times: Vec<i64> = [0i64, 300, 450, 470, 1_200, 3_000]
            .iter()
            .map(|ms| ms * 1_000_000)
            .collect();
        for &t in &times {
            state.observe(t).expect("observe");
        }
        let probe = 4_000 * 1_000_000i64;
        let direct: f64 = times
            .iter()
            .map(|&t| (-beta * (probe - t) as f64 / NANOS_PER_SECOND).exp())
            .sum();
        let expected = 0.9f64.mul_add(direct, 0.4);
        assert!(
            (state.intensity(probe) - expected).abs() < 1e-12,
            "{} vs {expected}",
            state.intensity(probe)
        );
    }

    #[test]
    fn hawkes_requires_stationarity_and_a_forward_clock() {
        assert!(HawkesState::new(0.1, 1.0, 1.0).is_err());
        assert!(HawkesState::new(0.1, 2.0, 1.0).is_err());
        assert!(HawkesState::new(-0.1, 0.5, 1.0).is_err());
        let mut state = HawkesState::new(0.1, 0.5, 1.0).expect("state");
        state.observe(10 * SECOND).expect("observe");
        assert!(state.observe(9 * SECOND).is_err());
    }

    #[test]
    fn hawkes_expected_count_relaxes_to_the_stationary_rate() {
        let state = HawkesState::new(0.5, 0.4, 1.0).expect("state");
        assert!((state.stationary_mean() - 0.5 / 0.6).abs() < 1e-12);
        // With no events the intensity is the background, below the stationary mean,
        // so the expected count sits under the stationary projection.
        let count = state.expected_count(0, 10.0).expect("count");
        assert!(count < state.stationary_mean() * 10.0);
        assert!(count > 0.0);
        assert!(state.expected_count(0, -1.0).is_err());
    }
}
