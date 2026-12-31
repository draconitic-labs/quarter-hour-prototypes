//! Runtime second-moment state and sequential path evidence.
//!
//! Two causal folds over the fused benchmark, sharing one accepted-point
//! stream:
//!
//! * [`DynamicsTracker`] — time-decayed realized and bipower variance of
//!   benchmark-level increments, giving an *effective* diffusion volatility
//!   (band-clamped around the calibrated prior), a jump share
//!   `max(0, 1 − BV/RV)`, and standardized-innovation health statistics
//!   (mean, variance, lag-1 autocorrelation). Every downstream probability
//!   (settlement fair state, barrier hits, expected shortfall, thesis sigma
//!   units) inherits the effective volatility instead of a static constant.
//! * Sequential thesis evidence (consumed by the engine's thesis tracker) —
//!   exact Gaussian log-likelihood-ratio increments on *standardized level
//!   increments*, the coordinate where the diffusion law is declared: with
//!   `z ~ N(±θ·√Δt, 1)` under the competing hypotheses (`θ` the standardized
//!   drift, invariant to the level→log-odds transport), a direction SPRT, a
//!   stall CUSUM (drift gone vs drift present) and a reversal CUSUM (drift
//!   flipped vs drift present) carry confirmation, decay, and break evidence.
//!   The Wald expression is exact for its simple fixed-hypothesis SPRT, but it
//!   is only a decision threshold for the resetting CUSUMs and under a
//!   no-drift null. Their finite-horizon false-trigger rates must be measured
//!   through this same fold. Only the transport Jacobian's *sign* enters.
//!
//! Increment acceptance is spaced by a configured minimum interval so that
//! event-rate bursts do not masquerade as diffusion and quiet stretches are
//! not zero-filled: increments always connect two *observed* benchmark
//! refreshes with their true elapsed time. All state is a deterministic fold
//! over the receive clock — replay reproduces it bit for bit.

use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::numeric::finite;
use crate::settlement::NANOS_PER_SECOND;

/// Runtime volatility configuration. Absent from an operator configuration,
/// every field takes the documented default, so existing configurations stay
/// valid.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DynamicsConfig {
    /// Half-life of the realized/bipower variance EWMAs, nanoseconds.
    pub variance_half_life_ns: i64,
    /// Minimum spacing between accepted benchmark points, nanoseconds.
    /// Damps microstructure/event-rate contamination of the variance.
    pub minimum_spacing_ns: i64,
    /// Allowed ratio band of the effective volatility around the calibrated
    /// prior `volatility_per_root_second` (`>= 1`; the prior is the anchor,
    /// the tracker moves inside `[prior/band, prior*band]`).
    pub sigma_band_ratio: f64,
    /// Accepted increments required before the tracker replaces the prior.
    pub minimum_samples: u32,
}

impl Default for DynamicsConfig {
    fn default() -> Self {
        Self {
            variance_half_life_ns: 60 * NANOS_PER_SECOND as i64,
            minimum_spacing_ns: 100_000_000,
            sigma_band_ratio: 3.0,
            minimum_samples: 32,
        }
    }
}

impl DynamicsConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.variance_half_life_ns <= 0 || self.minimum_spacing_ns <= 0 {
            return Err(MathError::invalid(
                "dynamics half-life and minimum spacing must be positive",
            ));
        }
        if !self.sigma_band_ratio.is_finite() || self.sigma_band_ratio < 1.0 {
            return Err(MathError::invalid(
                "dynamics sigma band ratio must be finite and at least 1",
            ));
        }
        if self.minimum_samples == 0 {
            return Err(MathError::invalid(
                "dynamics minimum samples must be positive",
            ));
        }
        Ok(())
    }
}

/// Sequential-evidence configuration for the persistent thesis.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SequentialConfig {
    /// Nominal false-support design parameter. It determines the shared
    /// threshold, but is not by itself a session-wide false-alarm guarantee.
    pub alpha: f64,
    /// Nominal missed-support design parameter for the simple direction test.
    pub beta: f64,
    /// Reference horizon defining the smallest standardized drift worth
    /// testing: `theta_floor = 1/sqrt(reference horizon in seconds)`.
    pub reference_horizon_ns: i64,
    /// Cap on the frozen per-thesis effect size as a multiple of the floor.
    pub theta_cap_ratio: f64,
}

impl Default for SequentialConfig {
    fn default() -> Self {
        Self {
            alpha: 0.05,
            beta: 0.05,
            reference_horizon_ns: 60 * NANOS_PER_SECOND as i64,
            theta_cap_ratio: 10.0,
        }
    }
}

impl SequentialConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        for (label, value) in [
            ("sequential alpha", self.alpha),
            ("sequential beta", self.beta),
        ] {
            finite(label, value)?;
            if value <= 0.0 || value >= 0.5 {
                return Err(MathError::invalid(
                    "sequential error budgets must lie strictly inside (0, 0.5)",
                ));
            }
        }
        if self.reference_horizon_ns <= 0 {
            return Err(MathError::invalid(
                "sequential reference horizon must be positive",
            ));
        }
        if !self.theta_cap_ratio.is_finite() || self.theta_cap_ratio < 1.0 {
            return Err(MathError::invalid(
                "sequential theta cap ratio must be finite and at least 1",
            ));
        }
        Ok(())
    }

    /// Wald expression used as the shared decision threshold. Calibration
    /// must measure realized finite-horizon behavior.
    pub fn boundary(&self) -> f64 {
        ((1.0 - self.beta) / self.alpha).ln()
    }

    /// Smallest standardized drift (per root second) the tests are sized for.
    pub fn theta_floor(&self) -> f64 {
        (NANOS_PER_SECOND / self.reference_horizon_ns as f64).sqrt()
    }

    /// Freeze a per-thesis effect size from a measured drift and volatility.
    pub fn frozen_theta(&self, drift_per_second: f64, volatility_per_root_second: f64) -> f64 {
        let floor = self.theta_floor();
        let measured = drift_per_second.abs() / volatility_per_root_second.max(f64::MIN_POSITIVE);
        measured.clamp(floor, floor * self.theta_cap_ratio)
    }
}

/// One time-decayed weighted mean: `mean` of the pushed values under weights
/// that decay with elapsed time between pushes.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
struct DecayedMean {
    weight: f64,
    mean: f64,
}

impl DecayedMean {
    fn push(&mut self, value: f64, elapsed_ns: i64, half_life_ns: i64) {
        let decay = (-std::f64::consts::LN_2 * elapsed_ns as f64 / half_life_ns as f64).exp();
        let weight = decay * self.weight;
        let total = weight + 1.0;
        self.mean = (weight * self.mean + value) / total;
        self.weight = total;
    }
}

/// A standardized accepted step: one benchmark-level increment divided by its
/// one-step-ahead predicted diffusion sd (`sigma_bv × sqrt(elapsed)`).
///
/// Standardization lives in *level* space, where the Gaussian diffusion law is
/// declared: no transport Jacobian enters, so a saturated fair probability can
/// never degrade the yardstick. The consumer signs `z` into the thesis's
/// log-odds orientation with the Jacobian's sign alone.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StandardizedStep {
    /// Level increment over `sigma_bv × sqrt(elapsed)`, signed by the raw
    /// level move.
    pub z: f64,
    /// Square root of the elapsed seconds between the accepted points.
    pub root_elapsed: f64,
}

/// Exact sequential statistics shared by the live thesis and the
/// estimator-matched calibration harness.
///
/// One fold prevents validation from measuring an approximation while
/// production executes a different recurrence.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct SequentialStatistics {
    pub direction_llr: f64,
    pub stall_cusum: f64,
    pub reversal_cusum: f64,
}

impl SequentialStatistics {
    /// Fold one standardized benchmark increment into the three live
    /// statistics.
    pub fn observe(&mut self, step: StandardizedStep, direction: i8, theta: f64, boundary: f64) {
        let signed_z = f64::from(direction) * step.z;
        let scaled = theta * step.root_elapsed;
        let saturation = 2.0 * boundary;
        self.direction_llr = (2.0 * scaled)
            .mul_add(signed_z, self.direction_llr)
            .clamp(-saturation, saturation);
        self.stall_cusum =
            (self.stall_cusum - scaled * signed_z + scaled * scaled / 2.0).clamp(0.0, saturation);
        self.reversal_cusum = (-2.0 * scaled)
            .mul_add(signed_z, self.reversal_cusum)
            .clamp(0.0, saturation);
    }
}

/// Deterministic runtime volatility and innovation-health fold.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct DynamicsTracker {
    /// Last accepted benchmark point for level increments.
    last_level: Option<(i64, f64)>,
    /// Realized variance of per-root-second increments, level units squared.
    realized: DecayedMean,
    /// Bipower `(π/2)·|r_i||r_{i−1}|` companion, level units squared.
    bipower: DecayedMean,
    previous_abs_rate: Option<f64>,
    /// Standardized-innovation health statistics.
    z_mean: DecayedMean,
    z_square: DecayedMean,
    z_pair: DecayedMean,
    previous_z: Option<f64>,
    accepted: u32,
}

impl DynamicsTracker {
    /// Offer a benchmark level at a receive time. When the spacing rule
    /// accepts the point, the increment is standardized by the *one-step-ahead*
    /// robust volatility (strictly causal: the current increment has not yet
    /// entered the estimate), the variance and innovation-health folds are
    /// updated, and the standardized step is returned for the sequential
    /// thesis tests.
    pub fn observe_level(
        &mut self,
        at_ns: i64,
        level: f64,
        prior_volatility: f64,
        config: &DynamicsConfig,
    ) -> Option<StandardizedStep> {
        let Some((last_ns, last_level)) = self.last_level else {
            self.last_level = Some((at_ns, level));
            return None;
        };
        let elapsed_ns = at_ns - last_ns;
        if elapsed_ns < config.minimum_spacing_ns {
            return None;
        }
        let elapsed_seconds = elapsed_ns as f64 / NANOS_PER_SECOND;
        let rate = (level - last_level) / elapsed_seconds.sqrt();
        let scale = self.robust_volatility(prior_volatility, config);
        let z = if scale > 0.0 { rate / scale } else { 0.0 };
        self.realized
            .push(rate * rate, elapsed_ns, config.variance_half_life_ns);
        if let Some(previous) = self.previous_abs_rate {
            self.bipower.push(
                std::f64::consts::FRAC_PI_2 * rate.abs() * previous,
                elapsed_ns,
                config.variance_half_life_ns,
            );
        }
        self.previous_abs_rate = Some(rate.abs());
        self.z_mean
            .push(z, elapsed_ns, config.variance_half_life_ns);
        self.z_square
            .push(z * z, elapsed_ns, config.variance_half_life_ns);
        if let Some(previous) = self.previous_z {
            self.z_pair
                .push(z * previous, elapsed_ns, config.variance_half_life_ns);
        }
        self.previous_z = Some(z);
        self.last_level = Some((at_ns, level));
        self.accepted = self.accepted.saturating_add(1);
        Some(StandardizedStep {
            z,
            root_elapsed: elapsed_seconds.sqrt(),
        })
    }

    const fn warm(&self, config: &DynamicsConfig) -> bool {
        self.accepted >= config.minimum_samples
    }

    /// Effective diffusion volatility: the realized (jump-inclusive) estimate,
    /// clamped to the configured band around the calibrated prior; the prior
    /// itself until the tracker is warm.
    pub fn effective_volatility(&self, prior: f64, config: &DynamicsConfig) -> f64 {
        if !self.warm(config) {
            return prior;
        }
        self.realized.mean.max(0.0).sqrt().clamp(
            prior / config.sigma_band_ratio,
            prior * config.sigma_band_ratio,
        )
    }

    /// Jump-robust volatility (bipower), band-clamped; used to standardize
    /// increments so a jump reads as a large `z`, not a larger yardstick.
    pub fn robust_volatility(&self, prior: f64, config: &DynamicsConfig) -> f64 {
        if !self.warm(config) || self.bipower.weight <= 0.0 {
            return prior;
        }
        self.bipower.mean.max(0.0).sqrt().clamp(
            prior / config.sigma_band_ratio,
            prior * config.sigma_band_ratio,
        )
    }

    /// Share of realized variance the bipower estimate attributes to jumps.
    pub fn jump_share(&self, config: &DynamicsConfig) -> f64 {
        if !self.warm(config) || self.realized.mean <= 0.0 || self.bipower.weight <= 0.0 {
            return 0.0;
        }
        (1.0 - self.bipower.mean.max(0.0) / self.realized.mean).max(0.0)
    }

    pub fn summary(&self, prior: f64, config: &DynamicsConfig) -> DynamicsSummary {
        DynamicsSummary {
            effective_volatility_per_root_second: self.effective_volatility(prior, config),
            robust_volatility_per_root_second: self.robust_volatility(prior, config),
            prior_volatility_per_root_second: prior,
            raw_realized_volatility_per_root_second: self.realized.mean.max(0.0).sqrt(),
            jump_share: self.jump_share(config),
            innovation_mean: self.z_mean.mean,
            innovation_variance: self.z_square.mean - self.z_mean.mean * self.z_mean.mean,
            innovation_lag1: {
                let variance = self.z_square.mean - self.z_mean.mean * self.z_mean.mean;
                if variance > 0.0 && self.z_pair.weight > 0.0 {
                    (self.z_pair.mean - self.z_mean.mean * self.z_mean.mean) / variance
                } else {
                    0.0
                }
            },
            accepted_samples: self.accepted,
            sequential: None,
        }
    }
}

/// Published runtime dynamics facts: what volatility the engine is actually
/// using, how jumpy the path is, whether standardized innovations look like
/// the model claims, and the live sequential thesis evidence when a thesis
/// exists. Facts only — consumers are the operator surface and the
/// calibration pipeline.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DynamicsSummary {
    pub effective_volatility_per_root_second: f64,
    pub robust_volatility_per_root_second: f64,
    pub prior_volatility_per_root_second: f64,
    /// Unclamped realized estimate, for calibration visibility.
    pub raw_realized_volatility_per_root_second: f64,
    pub jump_share: f64,
    pub innovation_mean: f64,
    pub innovation_variance: f64,
    pub innovation_lag1: f64,
    pub accepted_samples: u32,
    #[serde(default)]
    pub sequential: Option<SequentialSummary>,
}

/// Live sequential evidence of the active thesis.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SequentialSummary {
    pub direction: i8,
    /// Frozen standardized effect size, per root second.
    pub theta: f64,
    pub direction_llr: f64,
    pub stall_cusum: f64,
    pub reversal_cusum: f64,
    /// Shared Wald boundary the statistics are judged against.
    pub boundary: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: i64 = 1_000_000;

    fn config() -> DynamicsConfig {
        DynamicsConfig::default()
    }

    /// Feed a deterministic path sampled every 100 ms; returns the tracker.
    fn run_path(levels: impl Iterator<Item = f64>) -> DynamicsTracker {
        let mut tracker = DynamicsTracker::default();
        for (i, level) in (0i64..).zip(levels) {
            tracker.observe_level(i * 100 * MS, level, 5.0, &config());
        }
        tracker
    }

    #[test]
    fn realized_volatility_converges_to_the_path_scale() {
        // Deterministic alternating ±x per 100 ms step: per-root-second rate
        // is x/sqrt(0.1), so sigma must converge to |x|/sqrt(0.1) exactly.
        let x = 0.5f64;
        let tracker = run_path((0..600).map(|i| if i % 2 == 0 { 0.0 } else { x }));
        let sigma = tracker.realized.mean.sqrt();
        let expected = x / 0.1f64.sqrt();
        assert!(
            (sigma - expected).abs() < 0.05 * expected,
            "sigma {sigma} vs expected {expected}"
        );
        // Alternating equal magnitudes carry no jump signature.
        assert!(tracker.jump_share(&config()) < 0.05);
    }

    #[test]
    fn the_band_clamp_keeps_the_effective_sigma_around_the_prior() {
        let tracker = run_path((0..600).map(|i| if i % 2 == 0 { 0.0 } else { 50.0 }));
        let prior = 5.0;
        let effective = tracker.effective_volatility(prior, &config());
        assert!(
            (effective - prior * 3.0).abs() < 1e-9,
            "clamped {effective}"
        );
        let quiet = run_path((0..600).map(|_| 0.0));
        let floor = quiet.effective_volatility(prior, &config());
        assert!((floor - prior / 3.0).abs() < 1e-9, "floored {floor}");
    }

    #[test]
    fn a_single_jump_moves_realized_more_than_bipower() {
        // Smooth diffusion-scale wiggle with one large jump: RV absorbs the
        // jump quadratically, bipower only linearly, so the jump share fires.
        let tracker = run_path((0..400).map(|i| {
            let base = if i % 2 == 0 { 0.0 } else { 0.3 };
            if i >= 200 { base + 30.0 } else { base }
        }));
        assert!(
            tracker.jump_share(&config()) > 0.3,
            "jump share {}",
            tracker.jump_share(&config())
        );
    }

    #[test]
    fn spacing_rejects_bursts_and_keeps_true_elapsed_time() {
        let mut tracker = DynamicsTracker::default();
        let config = config();
        assert!(tracker.observe_level(0, 100.0, 5.0, &config).is_none());
        // A burst 1 ms later is not an increment.
        assert!(tracker.observe_level(MS, 100.4, 5.0, &config).is_none());
        // The next accepted point connects to t = 0 with the full elapsed time.
        assert!(
            tracker
                .observe_level(100 * MS, 100.5, 5.0, &config)
                .is_some()
        );
        let rate = 0.5 / 0.1f64.sqrt();
        assert!((tracker.realized.mean - rate * rate).abs() < 1e-9);
    }

    #[test]
    fn standardized_innovations_use_the_prior_then_the_bipower_estimate() {
        // A constant-rate level path with rate equal to the prior: before the
        // tracker warms, one-step-ahead standardization uses the prior
        // (z = 1 exactly). A constant-|rate| path is the deterministic extreme
        // of the bipower convention — E|r||r'| carries no Gaussian 2/π factor —
        // so once warm the robust scale is prior·sqrt(π/2) and z becomes
        // exactly sqrt(2/π). Both closed forms must hold.
        let mut tracker = DynamicsTracker::default();
        let config = config();
        let prior = 5.0;
        let step_levels = prior * 0.1f64.sqrt();
        let mut z_values = Vec::new();
        for i in 0..60i64 {
            let at = i * 100 * MS;
            // One-step-ahead: the warm status seen by this increment's
            // standardization is the status before the increment enters.
            let warm = tracker.warm(&config);
            if let Some(step) =
                tracker.observe_level(at, 100_000.0 + i as f64 * step_levels, prior, &config)
            {
                z_values.push((warm, step.z));
            }
        }
        let expected_warm = (2.0 / std::f64::consts::PI).sqrt();
        assert!(z_values.iter().any(|&(warm, _)| !warm));
        assert!(z_values.iter().any(|&(warm, _)| warm));
        for (warm, z) in z_values {
            let expected = if warm { expected_warm } else { 1.0 };
            assert!(
                (z - expected).abs() < 1e-9,
                "z {z} vs {expected} (warm {warm})"
            );
        }
    }

    #[test]
    fn sequential_boundary_and_theta_floor_are_the_documented_forms() {
        let sequential = SequentialConfig::default();
        assert!((sequential.boundary() - (0.95f64 / 0.05).ln()).abs() < 1e-12);
        assert!((sequential.theta_floor() - (1.0f64 / 60.0).sqrt()).abs() < 1e-12);
        let frozen = sequential.frozen_theta(0.0, 5.0);
        assert!((frozen - sequential.theta_floor()).abs() < 1e-12);
        let capped = sequential.frozen_theta(1e9, 5.0);
        assert!((capped - sequential.theta_floor() * 10.0).abs() < 1e-12);
    }
}
