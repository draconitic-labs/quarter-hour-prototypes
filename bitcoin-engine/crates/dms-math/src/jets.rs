//! Strictly causal one-sided local-polynomial jets.
//!
//! Blueprint v5 section 3.5 and standing experimental rule 9.2.2: no two-sided
//! filter, no centred smoother, no retrospective extremum marker, no future
//! normalisation, and every causal filter's delay is charged to the signal.
//!
//! A jet fitted at `anchor` is a pure function of the samples whose receive time is
//! at or before `anchor`. That is enforced structurally by [`CausalJetWindow::fit`]
//! rather than by convention, and it is the property the leakage test asserts.

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::numeric::{finite, spd_inverse, spd_solve};
use crate::settlement::NANOS_PER_SECOND;

/// Highest supported polynomial order. Value, velocity, acceleration, and jerk.
pub const MAX_JET_ORDER: usize = 3;

const COEFFICIENTS: usize = MAX_JET_ORDER + 1;

/// `base^exponent` for a small non-negative integer exponent, without a signed cast.
fn integer_power(base: f64, exponent: usize) -> f64 {
    (0..exponent).fold(1.0f64, |acc, _| acc * base)
}

/// Evaluate `sum_k a_k u^k` over the fitted block only.
fn evaluate_polynomial(coefficients: &[f64; COEFFICIENTS], u: f64, order: usize) -> f64 {
    let mut fitted = 0.0f64;
    let mut power = 1.0f64;
    for coefficient in coefficients.iter().take(order + 1) {
        fitted += coefficient * power;
        power *= u;
    }
    fitted
}

/// Operator configuration for one jet lane. No production defaults.
///
/// `huber_delta` selects the loss `rho`: `None` is exponentially weighted ridge
/// least squares (the honest label for the default); `Some(delta)` enables one
/// Huber reweighting pass (IRLS) with threshold `delta` in units of the robust
/// residual scale `1.4826 * MAD`. The solver is exact weighted normal equations
/// in both cases — no claimed robustness beyond what actually runs.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct JetConfig {
    pub order: usize,
    pub span_ns: i64,
    pub half_life_ns: i64,
    pub ridge: f64,
    pub minimum_samples: usize,
    #[serde(default)]
    pub huber_delta: Option<f64>,
}

impl JetConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.order > MAX_JET_ORDER {
            return Err(MathError::invalid(
                "jet order exceeds the supported maximum",
            ));
        }
        if self.span_ns <= 0 || self.half_life_ns <= 0 {
            return Err(MathError::invalid(
                "jet span and half-life must be positive",
            ));
        }
        if self.ridge < 0.0 || !self.ridge.is_finite() {
            return Err(MathError::invalid("jet ridge must be finite and positive"));
        }
        if self.minimum_samples <= self.order {
            return Err(MathError::invalid(
                "jet requires more samples than polynomial coefficients",
            ));
        }
        if let Some(delta) = self.huber_delta
            && (!delta.is_finite() || delta <= 0.0)
        {
            return Err(MathError::invalid(
                "the Huber threshold must be finite and positive",
            ));
        }
        Ok(())
    }
}

/// One observation on the local monotonic receive clock.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct JetSample {
    pub receive_time_ns: i64,
    pub value: f64,
}

/// A fitted one-sided jet with the diagnostics every consumer needs to decide
/// whether the estimate is entitled to drive a decision.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CausalJet {
    pub anchor_ns: i64,
    pub order: usize,
    pub sample_count: usize,
    pub effective_sample_size: f64,
    pub condition_proxy: f64,
    pub residual_variance: f64,
    pub age_dispersion_ns: f64,
    /// Weighted mean age of the contributing samples. This is the delay charged to
    /// any lead claim built on the jet; it is never assumed to be zero.
    pub filter_delay_ns: i64,
    coefficients: [f64; COEFFICIENTS],
    covariance: [[f64; COEFFICIENTS]; COEFFICIENTS],
    scale_seconds: f64,
}

impl CausalJet {
    /// Fitted value at the anchor.
    pub fn value(&self) -> f64 {
        self.coefficients[0]
    }

    /// `k`-th derivative at the anchor, in value units per second to the `k`.
    pub fn derivative(&self, k: usize) -> f64 {
        if k > self.order {
            return 0.0;
        }
        let factorial = (1..=k).map(|i| i as f64).product::<f64>();
        factorial * self.coefficients[k] / integer_power(self.scale_seconds, k)
    }

    pub fn velocity(&self) -> f64 {
        self.derivative(1)
    }

    pub fn acceleration(&self) -> f64 {
        self.derivative(2)
    }

    /// Variance of the `k`-th derivative at the anchor, from the published
    /// coefficient covariance under the same factorial/scale transform as
    /// [`Self::derivative`]. Zero above the fitted order.
    pub fn derivative_variance(&self, k: usize) -> f64 {
        if k > self.order {
            return 0.0;
        }
        let factorial = (1..=k).map(|i| i as f64).product::<f64>();
        let scale = integer_power(self.scale_seconds, k);
        (factorial * factorial * self.covariance[k][k] / (scale * scale)).max(0.0)
    }

    fn basis(&self, horizon_ns: i64) -> [f64; COEFFICIENTS] {
        let u = horizon_ns as f64 / NANOS_PER_SECOND / self.scale_seconds;
        let mut basis = [0.0f64; COEFFICIENTS];
        let mut power = 1.0f64;
        for (k, slot) in basis.iter_mut().enumerate() {
            *slot = if k <= self.order { power } else { 0.0 };
            power *= u;
        }
        basis
    }

    /// One-sided extrapolation `sum_k a_k h^k`. Forward only; the estimator has no
    /// access to anything after the anchor.
    pub fn predict(&self, horizon_ns: i64) -> f64 {
        let basis = self.basis(horizon_ns);
        basis
            .iter()
            .zip(self.coefficients.iter())
            .map(|(b, a)| b * a)
            .sum()
    }

    /// Variance of the extrapolation from the full coefficient covariance.
    pub fn predict_variance(&self, horizon_ns: i64) -> f64 {
        let basis = self.basis(horizon_ns);
        let mut total = 0.0f64;
        for (i, bi) in basis.iter().enumerate() {
            for (j, bj) in basis.iter().enumerate() {
                total += bi * bj * self.covariance[i][j];
            }
        }
        total.max(0.0)
    }

    pub fn coefficient(&self, k: usize) -> f64 {
        self.coefficients.get(k).copied().unwrap_or(0.0)
    }
}

/// A bounded one-sided sample window that only ever looks backwards.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CausalJetWindow {
    config: JetConfig,
    samples: VecDeque<JetSample>,
}

impl CausalJetWindow {
    pub fn new(config: JetConfig) -> Result<Self, MathError> {
        config.validate()?;
        Ok(Self {
            config,
            samples: VecDeque::new(),
        })
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    pub fn latest_time_ns(&self) -> Option<i64> {
        self.samples.back().map(|s| s.receive_time_ns)
    }

    /// Append an observation. Receive time must not move backwards; equal
    /// timestamps are accepted because several events can share one nanosecond.
    pub fn push(&mut self, sample: JetSample) -> Result<(), MathError> {
        finite("jet sample", sample.value)?;
        if let Some(last) = self.latest_time_ns()
            && sample.receive_time_ns < last
        {
            return Err(MathError::invalid(
                "jet sample receive time moved backwards",
            ));
        }
        let horizon = sample.receive_time_ns.saturating_sub(self.config.span_ns);
        self.samples.push_back(sample);
        while self
            .samples
            .front()
            .is_some_and(|s| s.receive_time_ns < horizon)
        {
            self.samples.pop_front();
        }
        Ok(())
    }

    /// Fit the jet at `anchor_ns` using only samples at or before it.
    ///
    /// When `huber_delta` is configured, an ordinary weighted fit is followed by
    /// one Huber IRLS pass: residuals larger than `delta` robust scales have
    /// their weight multiplied by `delta * scale / |r|` (the exact Huber psi
    /// ratio), and the normal equations are re-solved.
    pub fn fit(&self, anchor_ns: i64) -> Result<CausalJet, MathError> {
        let earliest = anchor_ns.saturating_sub(self.config.span_ns);
        let order = self.config.order;
        let scale_seconds = self.config.half_life_ns as f64 / NANOS_PER_SECOND;

        let mut used: Vec<(f64, f64, f64, f64)> = Vec::new();
        for sample in &self.samples {
            if sample.receive_time_ns > anchor_ns || sample.receive_time_ns < earliest {
                continue;
            }
            let age_ns = (anchor_ns - sample.receive_time_ns) as f64;
            let u = -age_ns / NANOS_PER_SECOND / scale_seconds;
            let weight = (u * std::f64::consts::LN_2).exp();
            used.push((u, weight, sample.value, age_ns));
        }

        if used.len() < self.config.minimum_samples {
            return Err(MathError::OutsideEnvelope(format!(
                "jet needs {} causal samples, has {}",
                self.config.minimum_samples,
                used.len()
            )));
        }

        let mut weights: Vec<f64> = used.iter().map(|&(_, weight, ..)| weight).collect();
        let (mut coefficients, mut condition_proxy, mut inverse) =
            self.solve(&used, &weights, order)?;

        if let Some(delta) = self.config.huber_delta {
            let residuals: Vec<f64> = used
                .iter()
                .map(|&(u, _, value, _)| value - evaluate_polynomial(&coefficients, u, order))
                .collect();
            let mut magnitudes: Vec<f64> = residuals.iter().map(|r| r.abs()).collect();
            magnitudes.sort_by(|a, b| a.partial_cmp(b).expect("residuals are finite"));
            let median = magnitudes[magnitudes.len() / 2];
            let robust_scale = 1.482_602_218_505_602 * median;
            if robust_scale > 0.0 {
                let threshold = delta * robust_scale;
                for (weight, residual) in weights.iter_mut().zip(residuals.iter()) {
                    let magnitude = residual.abs();
                    if magnitude > threshold {
                        *weight *= threshold / magnitude;
                    }
                }
                let refit = self.solve(&used, &weights, order)?;
                coefficients = refit.0;
                condition_proxy = refit.1;
                inverse = refit.2;
            }
        }

        let mut weight_sum = 0.0f64;
        let mut weight_squares = 0.0f64;
        let mut weighted_age = 0.0f64;
        let mut weighted_age_squares = 0.0f64;
        let mut residual = 0.0f64;
        for (&(u, _, value, age_ns), &weight) in used.iter().zip(weights.iter()) {
            weight_sum += weight;
            weight_squares += weight * weight;
            weighted_age += weight * age_ns;
            weighted_age_squares += weight * age_ns * age_ns;
            residual += weight * (value - evaluate_polynomial(&coefficients, u, order)).powi(2);
        }
        let effective_sample_size = weight_sum * weight_sum / weight_squares.max(f64::MIN_POSITIVE);
        let degrees = (effective_sample_size - (order + 1) as f64).max(1.0);
        let residual_variance =
            residual / weight_sum.max(f64::MIN_POSITIVE) * (effective_sample_size / degrees);

        let mean_age = weighted_age / weight_sum;
        let age_variance = (weighted_age_squares / weight_sum - mean_age * mean_age).max(0.0);
        let mut covariance = [[0.0f64; COEFFICIENTS]; COEFFICIENTS];
        for (row, inverse_row) in covariance.iter_mut().zip(inverse.iter()) {
            for (cell, value) in row.iter_mut().zip(inverse_row.iter()) {
                *cell = residual_variance * value;
            }
        }

        Ok(CausalJet {
            anchor_ns,
            order,
            sample_count: used.len(),
            effective_sample_size,
            condition_proxy,
            residual_variance: finite("jet residual variance", residual_variance)?,
            age_dispersion_ns: age_variance.sqrt(),
            filter_delay_ns: mean_age as i64,
            coefficients,
            covariance,
            scale_seconds,
        })
    }

    /// Solve the weighted, ridge-regularised normal equations once.
    #[allow(clippy::type_complexity)]
    fn solve(
        &self,
        used: &[(f64, f64, f64, f64)],
        weights: &[f64],
        order: usize,
    ) -> Result<
        (
            [f64; COEFFICIENTS],
            f64,
            [[f64; COEFFICIENTS]; COEFFICIENTS],
        ),
        MathError,
    > {
        let mut normal = [[0.0f64; COEFFICIENTS]; COEFFICIENTS];
        let mut moment = [0.0f64; COEFFICIENTS];
        for (&(u, _, value, _), &weight) in used.iter().zip(weights.iter()) {
            let mut powers = [0.0f64; COEFFICIENTS];
            let mut power = 1.0f64;
            for slot in &mut powers {
                *slot = power;
                power *= u;
            }
            for (slot, basis) in moment.iter_mut().zip(powers.iter()).take(order + 1) {
                *slot += weight * basis * value;
            }
            for (j, row) in normal.iter_mut().enumerate().take(order + 1) {
                for (k, cell) in row.iter_mut().enumerate().take(order + 1) {
                    *cell += weight * powers[j] * powers[k];
                }
            }
        }

        // Pad the unused coefficients with a neutral diagonal so they solve to zero
        // without distorting the conditioning proxy of the fitted block.
        let mut padding = 0.0f64;
        for (j, row) in normal.iter_mut().enumerate().take(order + 1) {
            row[j] += self.config.ridge;
            padding += row[j];
        }
        padding = (padding / (order + 1) as f64).max(f64::MIN_POSITIVE);
        for (j, row) in normal.iter_mut().enumerate().skip(order + 1) {
            row[j] = padding;
        }

        let (coefficients, condition_proxy) = spd_solve(&normal, &moment).ok_or_else(|| {
            MathError::OutsideEnvelope("jet normal equations are singular".into())
        })?;
        let inverse = spd_inverse(&normal).ok_or_else(|| {
            MathError::OutsideEnvelope("jet normal equations are singular".into())
        })?;
        Ok((coefficients, condition_proxy, inverse))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: i64 = 1_000_000;

    fn config(order: usize) -> JetConfig {
        JetConfig {
            order,
            span_ns: 60_000 * MS,
            half_life_ns: 2_000 * MS,
            ridge: 1e-12,
            minimum_samples: order + 2,
            huber_delta: None,
        }
    }

    fn fill(window: &mut CausalJetWindow, count: i64, f: impl Fn(f64) -> f64) {
        for i in 0..count {
            let t = i * 100 * MS;
            window
                .push(JetSample {
                    receive_time_ns: t,
                    value: f(t as f64 / NANOS_PER_SECOND),
                })
                .expect("push");
        }
    }

    #[test]
    fn quadratic_jet_recovers_value_velocity_and_acceleration() {
        let mut window = CausalJetWindow::new(config(2)).expect("window");
        fill(&mut window, 40, |t| 3.0 + 2.0 * t + 0.5 * t * t);
        let anchor = 39 * 100 * MS;
        let jet = window.fit(anchor).expect("fit");
        let t = anchor as f64 / NANOS_PER_SECOND;
        assert!((jet.value() - (3.0 + 2.0 * t + 0.5 * t * t)).abs() < 1e-6);
        assert!((jet.velocity() - (2.0 + t)).abs() < 1e-6);
        assert!((jet.acceleration() - 1.0).abs() < 1e-5);
        assert!((jet.derivative(3) - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn jet_extrapolates_forward_only() {
        let mut window = CausalJetWindow::new(config(1)).expect("window");
        fill(&mut window, 30, |t| 10.0 - 0.25 * t);
        let anchor = 29 * 100 * MS;
        let jet = window.fit(anchor).expect("fit");
        let horizon = 500 * MS;
        let predicted = jet.predict(horizon);
        let truth = 10.0 - 0.25 * (anchor + horizon) as f64 / NANOS_PER_SECOND;
        assert!((predicted - truth).abs() < 1e-6);
        assert!(jet.predict_variance(horizon) >= 0.0);
    }

    #[test]
    fn future_samples_cannot_change_a_past_jet() {
        let quiet = |t: f64| 1.0 + 0.1 * t;
        let mut prefix = CausalJetWindow::new(config(2)).expect("window");
        fill(&mut prefix, 20, quiet);
        let anchor = 19 * 100 * MS;
        let before = prefix.fit(anchor).expect("fit");

        let mut extended = CausalJetWindow::new(config(2)).expect("window");
        fill(&mut extended, 20, quiet);
        // A violent future move that a centred filter would leak into the estimate.
        for i in 20..40 {
            extended
                .push(JetSample {
                    receive_time_ns: i * 100 * MS,
                    value: 900.0,
                })
                .expect("push");
        }
        let after = extended.fit(anchor).expect("fit");
        assert_eq!(before, after);
    }

    #[test]
    fn prefix_fits_are_reproducible_under_replay() {
        let mut window = CausalJetWindow::new(config(2)).expect("window");
        let mut first = Vec::new();
        for i in 0..25i64 {
            window
                .push(JetSample {
                    receive_time_ns: i * 100 * MS,
                    value: (i as f64 * 0.37).sin(),
                })
                .expect("push");
            if i >= 4 {
                first.push(window.fit(i * 100 * MS).expect("fit"));
            }
        }
        // The same anchors re-fitted after the whole series has arrived must give
        // bit-identical jets: the estimate depends on the prefix and nothing else.
        let mut replay = CausalJetWindow::new(config(2)).expect("window");
        for i in 0..25i64 {
            replay
                .push(JetSample {
                    receive_time_ns: i * 100 * MS,
                    value: (i as f64 * 0.37).sin(),
                })
                .expect("push");
        }
        let second: Vec<_> = (4..25i64)
            .map(|i| replay.fit(i * 100 * MS).expect("fit"))
            .collect();
        assert_eq!(first, second);
    }

    #[test]
    fn receive_time_must_not_move_backwards() {
        let mut window = CausalJetWindow::new(config(1)).expect("window");
        window
            .push(JetSample {
                receive_time_ns: 10 * MS,
                value: 1.0,
            })
            .expect("push");
        window
            .push(JetSample {
                receive_time_ns: 10 * MS,
                value: 1.5,
            })
            .expect("equal timestamps are legal");
        assert!(
            window
                .push(JetSample {
                    receive_time_ns: 9 * MS,
                    value: 2.0
                })
                .is_err()
        );
    }

    #[test]
    fn a_thin_window_reports_an_envelope_failure_not_a_guess() {
        let mut window = CausalJetWindow::new(config(2)).expect("window");
        fill(&mut window, 2, |t| t);
        let error = window.fit(100 * MS).expect_err("insufficient samples");
        assert!(matches!(error, MathError::OutsideEnvelope(_)));
    }

    #[test]
    fn filter_delay_is_charged_and_positive() {
        let mut window = CausalJetWindow::new(config(1)).expect("window");
        fill(&mut window, 30, |t| t);
        let jet = window.fit(29 * 100 * MS).expect("fit");
        assert!(jet.filter_delay_ns > 0);
        assert!(jet.age_dispersion_ns > 0.0);
        assert!(jet.effective_sample_size > 1.0);
        assert!(jet.condition_proxy >= 1.0);
    }

    #[test]
    fn invalid_configuration_is_rejected() {
        assert!(
            CausalJetWindow::new(JetConfig {
                order: MAX_JET_ORDER + 1,
                span_ns: MS,
                half_life_ns: MS,
                ridge: 0.0,
                minimum_samples: 8,
                huber_delta: None,
            })
            .is_err()
        );
        assert!(
            CausalJetWindow::new(JetConfig {
                order: 2,
                span_ns: MS,
                half_life_ns: MS,
                ridge: 0.0,
                minimum_samples: 2,
                huber_delta: None,
            })
            .is_err()
        );
        assert!(
            CausalJetWindow::new(JetConfig {
                order: 1,
                span_ns: MS,
                half_life_ns: MS,
                ridge: 1e-9,
                minimum_samples: 3,
                huber_delta: Some(0.0),
            })
            .is_err()
        );
    }

    #[test]
    fn the_huber_pass_resists_a_single_outlier_print() {
        let clean = |t: f64| 5.0 + 0.5 * t;
        let mut plain = CausalJetWindow::new(config(1)).expect("window");
        let mut robust = CausalJetWindow::new(JetConfig {
            huber_delta: Some(1.5),
            ..config(1)
        })
        .expect("window");
        for i in 0..40i64 {
            let t = i * 100 * MS;
            // One wild print in the middle of an otherwise clean line.
            let value = if i == 30 {
                1_000.0
            } else {
                clean(t as f64 / NANOS_PER_SECOND)
            };
            let sample = JetSample {
                receive_time_ns: t,
                value,
            };
            plain.push(sample).expect("push");
            robust.push(sample).expect("push");
        }
        let anchor = 39 * 100 * MS;
        let truth = 0.5;
        let plain_error = (plain.fit(anchor).expect("fit").velocity() - truth).abs();
        let robust_error = (robust.fit(anchor).expect("fit").velocity() - truth).abs();
        assert!(
            robust_error < plain_error / 4.0,
            "robust {robust_error} vs plain {plain_error}"
        );
    }
}
