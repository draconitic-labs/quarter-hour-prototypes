//! Two latent log-odds states, Fisher-Rao coordinates, the causal response kernel,
//! causal quadrature/phase, and signed path area.
//!
//! Blueprint v5 sections 3.3, 3.4, 8.1, 8.2, and 8.3. Three rules are structural
//! here rather than advisory:
//!
//! * `L*` (fair) and `L^K` (Kalshi efficient centre) are separate states, so the
//!   filter cannot explain the tradable gap away as observation noise;
//! * every filter is one-sided, so no phase lead can be manufactured by a
//!   two-sided Hilbert transform, and each filter's own delay is published;
//! * `YES` and `NO` are one engine in a signed coordinate, while their executable
//!   books stay distinct objects elsewhere.

use dms_domain::{PPM_ONE, PriceMicros, Side};
use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::numeric::{Complex, clamp_probability, finite, logistic, logit, wrap_phase};
use crate::settlement::NANOS_PER_SECOND;

/// Fisher-Rao coordinate for a Bernoulli probability, `nu(p) = 2 arcsin sqrt(p)`.
pub fn fisher_coordinate(p: f64) -> f64 {
    2.0 * clamp_probability(p).sqrt().asin()
}

/// `d nu / dt = p_dot / sqrt(p (1 - p))`.
pub fn fisher_velocity(p: f64, velocity: f64) -> f64 {
    let p = clamp_probability(p);
    velocity / (p * (1.0 - p)).sqrt()
}

/// `d2 nu / dt2`, including the coordinate-curvature term that separates genuine
/// probability acceleration from acceleration manufactured by the coordinate
/// (blueprint appendix C.5).
pub fn fisher_acceleration(p: f64, velocity: f64, acceleration: f64) -> f64 {
    let p = clamp_probability(p);
    let variance = p * (1.0 - p);
    acceleration / variance.sqrt()
        - (1.0 - 2.0 * p) * velocity * velocity / (2.0 * variance.powf(1.5))
}

/// Closed-form Fisher-Rao distance between two Bernoulli probabilities.
pub fn fisher_distance(p: f64, q: f64) -> f64 {
    (fisher_coordinate(p) - fisher_coordinate(q)).abs()
}

/// The two latent log-odds levels and the gap between them.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LatentOdds {
    /// `L*`: fair settlement log-odds.
    pub fair: f64,
    /// `L^K`: latent efficient centre of the Kalshi book, spread and tick removed.
    pub kalshi: f64,
}

impl LatentOdds {
    pub const fn new(fair: f64, kalshi: f64) -> Self {
        Self { fair, kalshi }
    }

    /// `Lambda = L* - L^K`, the tradable fair-versus-market discrepancy.
    pub const fn gap(self) -> f64 {
        self.fair - self.kalshi
    }

    /// Side-symmetric coordinates: `s = +1` for `YES`, `s = -1` for `NO`.
    #[must_use]
    pub const fn for_side(self, side: Side) -> Self {
        match side {
            Side::Yes => self,
            Side::No => Self::new(-self.fair, -self.kalshi),
        }
    }

    pub fn fair_probability(self) -> f64 {
        logistic(self.fair)
    }

    pub fn kalshi_probability(self) -> f64 {
        logistic(self.kalshi)
    }

    /// The gap measured in the information metric rather than in log-odds.
    pub fn fisher_gap(self) -> f64 {
        fisher_coordinate(self.fair_probability()) - fisher_coordinate(self.kalshi_probability())
    }
}

/// Operator configuration for the latent-state filter. No production defaults.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LatentOddsConfig {
    /// `kappa`: rate at which the Kalshi centre reverts toward fair, per second.
    pub reversion_per_second: f64,
    /// Observation gain applied to a quote-implied centre.
    pub quote_gain: f64,
}

impl LatentOddsConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        if !(0.0..=1.0).contains(&self.quote_gain) {
            return Err(MathError::invalid("quote gain must lie in [0, 1]"));
        }
        if self.reversion_per_second < 0.0 || !self.reversion_per_second.is_finite() {
            return Err(MathError::invalid(
                "reversion rate must be finite and non-negative",
            ));
        }
        Ok(())
    }
}

/// Causal filter for the two latent levels.
///
/// Quotes are noisy, quantised, inventory-skewed observations of `L^K` only. No
/// path in this type lets a quote observation move `L*`, which is what keeps
/// `Lambda` from being absorbed as measurement noise.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LatentOddsFilter {
    config: LatentOddsConfig,
    state: LatentOdds,
    last_ns: Option<i64>,
}

impl LatentOddsFilter {
    pub fn new(config: LatentOddsConfig, initial: LatentOdds) -> Result<Self, MathError> {
        config.validate()?;
        finite("initial fair log-odds", initial.fair)?;
        finite("initial Kalshi log-odds", initial.kalshi)?;
        Ok(Self {
            config,
            state: initial,
            last_ns: None,
        })
    }

    pub const fn state(&self) -> LatentOdds {
        self.state
    }

    /// Advance the mean reversion of `L^K` toward `L*` to `at_ns`.
    ///
    /// Exact continuous-time pull `1 - exp(-kappa dt)`: the same closed form the
    /// forward-looking convergence forecast uses, so the filter and the forecast
    /// cannot disagree about the reversion dynamics.
    pub fn advance(&mut self, at_ns: i64) -> Result<(), MathError> {
        if let Some(last) = self.last_ns {
            if at_ns < last {
                return Err(MathError::invalid("latent filter clock moved backwards"));
            }
            let dt = (at_ns - last) as f64 / NANOS_PER_SECOND;
            let pull = 1.0 - (-self.config.reversion_per_second * dt).exp();
            self.state.kalshi += pull * self.state.gap();
        }
        self.last_ns = Some(at_ns);
        Ok(())
    }

    /// Replace the fair level from the settlement engine's direct recomputation.
    pub fn observe_fair(&mut self, at_ns: i64, fair_log_odds: f64) -> Result<(), MathError> {
        finite("fair log-odds", fair_log_odds)?;
        self.advance(at_ns)?;
        self.state.fair = fair_log_odds;
        Ok(())
    }

    /// Update `L^K` from an executable quote pair. `L*` is untouched by design.
    pub fn observe_quotes(
        &mut self,
        at_ns: i64,
        bid: PriceMicros,
        ask: PriceMicros,
    ) -> Result<(), MathError> {
        if ask < bid {
            return Err(MathError::invalid("quote pair is crossed"));
        }
        self.advance(at_ns)?;
        let mid = f64::midpoint(bid.raw() as f64, ask.raw() as f64) / f64::from(PPM_ONE);
        let observed = logit(mid);
        self.state.kalshi += self.config.quote_gain * (observed - self.state.kalshi);
        Ok(())
    }
}

/// Operator configuration for the causal response kernel.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ResponseKernelConfig {
    pub lags: usize,
    pub step: f64,
    pub regularization: f64,
}

impl ResponseKernelConfig {
    pub fn validate(&self) -> Result<(), MathError> {
        if self.lags == 0 {
            return Err(MathError::invalid("response kernel needs at least one lag"));
        }
        if self.step <= 0.0 || self.step > 2.0 {
            return Err(MathError::invalid(
                "response kernel step must lie in (0, 2]",
            ));
        }
        if self.regularization <= 0.0 {
            return Err(MathError::invalid(
                "response kernel regularization must be positive",
            ));
        }
        Ok(())
    }
}

/// Finite causal kernel mapping fair innovations into the Kalshi response.
///
/// `dL^K_t = sum_l K(l) dL*_{t-l} + eps`. Estimated by normalised least mean
/// squares so the hot path stays linear in the tap count. Only innovations already
/// received enter the regressor, so a future innovation cannot alter a past
/// prediction.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResponseKernel {
    config: ResponseKernelConfig,
    taps: Vec<f64>,
    history: Vec<f64>,
    updates: u64,
}

impl ResponseKernel {
    pub fn new(config: ResponseKernelConfig) -> Result<Self, MathError> {
        config.validate()?;
        Ok(Self {
            taps: vec![0.0; config.lags],
            history: vec![0.0; config.lags],
            config,
            updates: 0,
        })
    }

    pub fn taps(&self) -> &[f64] {
        &self.taps
    }

    pub const fn updates(&self) -> u64 {
        self.updates
    }

    #[cfg(test)]
    pub(crate) fn innovation_history(&self) -> &[f64] {
        &self.history
    }

    /// Total gain: how much of a unit fair innovation Kalshi eventually absorbs.
    pub fn total_gain(&self) -> f64 {
        self.taps.iter().sum()
    }

    /// Kernel centroid in lags: the mean delay of the absorbed response.
    pub fn mean_delay_lags(&self) -> f64 {
        let total = self.total_gain();
        if total.abs() < f64::EPSILON {
            return 0.0;
        }
        self.taps
            .iter()
            .enumerate()
            .map(|(lag, tap)| lag as f64 * tap)
            .sum::<f64>()
            / total
    }

    /// Fraction of the total response already delivered within `elapsed` lags.
    /// This is the "how much has been incorporated" reading, not "did price move".
    pub fn incorporated_fraction(&self, elapsed: usize) -> f64 {
        let total = self.total_gain();
        if total.abs() < f64::EPSILON {
            return 0.0;
        }
        self.taps.iter().take(elapsed + 1).sum::<f64>() / total
    }

    /// Predicted Kalshi response from the innovations received so far.
    pub fn predicted_response(&self) -> f64 {
        self.taps
            .iter()
            .zip(self.history.iter())
            .map(|(tap, x)| tap * x)
            .sum()
    }

    /// Response still owed to innovations already received but not yet delivered.
    ///
    /// The innovation at history position `i` arrived `i` steps ago, so the taps
    /// at lags `> i` have not yet applied to it. Summing those undelivered tap
    /// weights against each buffered innovation gives the expected *future* market
    /// move already implied by the past — the quantity the executable-value
    /// forecast must include (flagship design 7.1: how much has been
    /// incorporated, not merely whether price moved).
    pub fn remaining_response(&self) -> f64 {
        let mut undelivered = 0.0f64;
        let mut tail: f64 = 0.0;
        // tail_i = sum of taps at lags strictly greater than i, built backwards.
        let mut tails = vec![0.0f64; self.taps.len()];
        for i in (0..self.taps.len()).rev() {
            tails[i] = tail;
            tail += self.taps[i];
        }
        for (innovation, tail) in self.history.iter().zip(tails.iter()) {
            undelivered += innovation * tail;
        }
        undelivered
    }

    /// Ingest one paired innovation and return the prediction residual.
    pub fn observe(
        &mut self,
        fair_innovation: f64,
        kalshi_innovation: f64,
    ) -> Result<f64, MathError> {
        finite("fair innovation", fair_innovation)?;
        finite("Kalshi innovation", kalshi_innovation)?;
        self.history.rotate_right(1);
        self.history[0] = fair_innovation;
        let predicted = self.predicted_response();
        let residual = kalshi_innovation - predicted;
        let power: f64 = self.history.iter().map(|x| x * x).sum();
        let scale = self.config.step * residual / (self.config.regularization + power);
        for (tap, x) in self.taps.iter_mut().zip(self.history.iter()) {
            *tap += scale * x;
        }
        self.updates += 1;
        Ok(residual)
    }
}

/// A one-sided complex band-pass/quadrature filter.
///
/// `z_next = rho e^{i omega} z + (1 - rho) x`. It is a strictly causal recursion,
/// so unlike a textbook Hilbert transform it cannot see the future. Its group
/// delay is published and charged to any lead the phase lane claims.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CausalBand {
    pole: Complex,
    decay: f64,
    state: Complex,
}

impl CausalBand {
    pub fn new(angular_frequency: f64, decay: f64) -> Result<Self, MathError> {
        if !(0.0..1.0).contains(&decay) {
            return Err(MathError::invalid("band decay must lie in [0, 1)"));
        }
        finite("band frequency", angular_frequency)?;
        Ok(Self {
            pole: Complex::unit(angular_frequency).scaled(decay),
            decay,
            state: Complex::ZERO,
        })
    }

    pub fn update(&mut self, x: f64) -> Complex {
        self.state = self
            .pole
            .times(self.state)
            .plus(Complex::new((1.0 - self.decay) * x, 0.0));
        self.state
    }

    pub const fn state(&self) -> Complex {
        self.state
    }

    /// Approximate group delay of the one-pole recursion, in samples.
    pub fn delay_samples(&self) -> f64 {
        self.decay / (1.0 - self.decay)
    }
}

/// Driver-versus-Kalshi state for one causal frequency band.
///
/// Both series pass through identically configured filters, so the shared filter
/// delay cancels in the phase gap while remaining published on the band itself.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct PhaseBand {
    driver: CausalBand,
    market: CausalBand,
    smoothing: f64,
    cross: Complex,
    driver_power: f64,
    market_power: f64,
    unwrapped_gap: f64,
    samples: u64,
}

impl PhaseBand {
    pub fn new(angular_frequency: f64, decay: f64, smoothing: f64) -> Result<Self, MathError> {
        if smoothing <= 0.0 || smoothing > 1.0 {
            return Err(MathError::invalid("phase smoothing must lie in (0, 1]"));
        }
        Ok(Self {
            driver: CausalBand::new(angular_frequency, decay)?,
            market: CausalBand::new(angular_frequency, decay)?,
            smoothing,
            cross: Complex::ZERO,
            driver_power: 0.0,
            market_power: 0.0,
            unwrapped_gap: 0.0,
            samples: 0,
        })
    }

    pub fn update(&mut self, driver: f64, market: f64) -> Result<(), MathError> {
        finite("driver sample", driver)?;
        finite("market sample", market)?;
        let zx = self.driver.update(driver);
        let zy = self.market.update(market);
        let instantaneous = zy.times(zx.conjugate());
        let a = self.smoothing;
        self.cross = self.cross.scaled(1.0 - a).plus(instantaneous.scaled(a));
        self.driver_power = (1.0 - a) * self.driver_power + a * zx.norm_squared();
        self.market_power = (1.0 - a) * self.market_power + a * zy.norm_squared();
        let phase = self.cross.argument();
        if self.samples == 0 {
            self.unwrapped_gap = phase;
        } else {
            self.unwrapped_gap += wrap_phase(phase - wrap_phase(self.unwrapped_gap));
        }
        self.samples += 1;
        Ok(())
    }

    /// Local complex transfer estimate `H = EWMA[Z_y conj(Z_x)] / EWMA[|Z_x|^2]`.
    pub fn transfer(&self) -> Complex {
        self.cross.scaled(1.0 / (self.driver_power + f64::EPSILON))
    }

    pub fn gain(&self) -> f64 {
        self.transfer().modulus()
    }

    /// Magnitude-squared coherence: how much of the response is linearly explained
    /// at this scale. A collapse disables the phase family, not the engine.
    pub fn coherence(&self) -> f64 {
        let denominator = self.driver_power * self.market_power;
        if denominator <= 0.0 {
            return 0.0;
        }
        (self.cross.norm_squared() / denominator).clamp(0.0, 1.0)
    }

    /// Unwrapped phase gap: negative when the market lags the driver.
    pub const fn phase_gap(&self) -> f64 {
        self.unwrapped_gap
    }

    pub fn filter_delay_samples(&self) -> f64 {
        self.driver.delay_samples()
    }

    pub const fn samples(&self) -> u64 {
        self.samples
    }
}

/// Causal signed Levy area, path length, and turning angle of a two-variable path.
///
/// `A_xy = 1/2 integral (x dy - y dx)`. The sign records which variable moved
/// first; the magnitude records displacement with lag. Only points already
/// received contribute, so it is a rolling open path with partial winding, never
/// a topological invariant.
///
/// The accumulated statistics decay exponentially per update (`retention` per
/// step), so the published orientation describes the *recent* lead/lag loop
/// rather than the whole session: a fresh turning setup is not diluted by hours
/// of history. `retention = 1` reproduces the undecayed exact area.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SignedAreaState {
    retention: f64,
    last: Option<(f64, f64)>,
    previous_step: Option<(f64, f64)>,
    area: f64,
    length: f64,
    turning: f64,
}

impl Default for SignedAreaState {
    /// Undecayed exact area; production configures a rolling retention.
    fn default() -> Self {
        Self::new(1.0).expect("a unit retention is always valid")
    }
}

impl SignedAreaState {
    pub fn new(retention: f64) -> Result<Self, MathError> {
        if !(retention > 0.0 && retention <= 1.0) {
            return Err(MathError::invalid(
                "signed-area retention must lie in (0, 1]",
            ));
        }
        Ok(Self {
            retention,
            last: None,
            previous_step: None,
            area: 0.0,
            length: 0.0,
            turning: 0.0,
        })
    }

    pub fn update(&mut self, x: f64, y: f64) -> Result<(), MathError> {
        finite("path x", x)?;
        finite("path y", y)?;
        if let Some((px, py)) = self.last {
            self.area = self.retention * self.area + 0.5 * (px * y - x * py);
            let (dx, dy) = (x - px, y - py);
            self.length = self.retention * self.length + dx.hypot(dy);
            if let Some((ux, uy)) = self.previous_step {
                let cross = ux * dy - uy * dx;
                let dot = ux * dx + uy * dy;
                let increment = if cross != 0.0 || dot != 0.0 {
                    cross.atan2(dot)
                } else {
                    0.0
                };
                self.turning = self.retention * self.turning + increment;
            }
            if dx != 0.0 || dy != 0.0 {
                self.previous_step = Some((dx, dy));
            }
        }
        self.last = Some((x, y));
        Ok(())
    }

    pub const fn area(&self) -> f64 {
        self.area
    }

    pub const fn path_length(&self) -> f64 {
        self.length
    }

    pub const fn turning_angle(&self) -> f64 {
        self.turning
    }

    /// Normalised loop score `2A / (L^2 + eps)`, separating a coherent loop from a
    /// large noisy path.
    pub fn loop_score(&self) -> f64 {
        2.0 * self.area / (self.length * self.length + f64::EPSILON)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;

    fn price(micros: i64) -> PriceMicros {
        PriceMicros::new(micros).expect("price")
    }

    #[test]
    fn fisher_coordinate_flattens_the_bernoulli_metric() {
        // nu(p) + nu(1 - p) = pi, which is what makes the side symmetry exact.
        for p in [0.01_f64, 0.2, 0.5, 0.77, 0.99] {
            let total = fisher_coordinate(p) + fisher_coordinate(1.0 - p);
            assert!((total - std::f64::consts::PI).abs() < 1e-12);
        }
        let expected = 2.0 * (0.75_f64.sqrt().asin() - 0.25_f64.sqrt().asin());
        assert!((fisher_distance(0.25, 0.75) - expected).abs() < 1e-12);
    }

    #[test]
    fn fisher_derivatives_match_a_finite_difference() {
        let level = |t: f64| 0.4 + 0.05 * t + 0.02 * t * t;
        let speed = |t: f64| 0.05 + 0.04 * t;
        let curvature = 0.04;
        let t = 1.0;
        let h = 1e-5;
        let numeric_velocity =
            (fisher_coordinate(level(t + h)) - fisher_coordinate(level(t - h))) / (2.0 * h);
        assert!((fisher_velocity(level(t), speed(t)) - numeric_velocity).abs() < 1e-6);

        let numeric_acceleration = (fisher_coordinate(level(t + h))
            - 2.0 * fisher_coordinate(level(t))
            + fisher_coordinate(level(t - h)))
            / (h * h);
        let analytic = fisher_acceleration(level(t), speed(t), curvature);
        assert!((analytic - numeric_acceleration).abs() < 1e-3);
    }

    #[test]
    fn latent_states_are_side_symmetric() {
        let yes = LatentOdds::new(0.8, 0.3);
        let no = yes.for_side(Side::No);
        assert!((no.gap() + yes.gap()).abs() < 1e-15);
        assert!((no.fair_probability() + yes.fair_probability() - 1.0).abs() < 1e-12);
        assert!((no.kalshi_probability() + yes.kalshi_probability() - 1.0).abs() < 1e-12);
        assert!((no.fisher_gap() + yes.fisher_gap()).abs() < 1e-12);
        assert_eq!(yes.for_side(Side::Yes), yes);
    }

    #[test]
    fn quotes_move_the_market_centre_but_never_the_fair_centre() {
        let config = LatentOddsConfig {
            reversion_per_second: 0.0,
            quote_gain: 0.5,
        };
        let mut filter = LatentOddsFilter::new(config, LatentOdds::new(1.0, 0.0)).expect("filter");
        for i in 0..10 {
            filter
                .observe_quotes(i * SECOND, price(499_000), price(501_000))
                .expect("quotes");
        }
        let state = filter.state();
        assert!((state.fair - 1.0).abs() < 1e-12);
        assert!(state.kalshi.abs() < 1e-6);
        // The gap survived ten quote observations instead of being filtered away.
        assert!((state.gap() - 1.0).abs() < 1e-6);
    }

    #[test]
    fn the_gap_closes_through_the_exact_exponential_reversion() {
        let config = LatentOddsConfig {
            reversion_per_second: 0.1,
            quote_gain: 0.0,
        };
        let mut filter = LatentOddsFilter::new(config, LatentOdds::new(1.0, 0.0)).expect("filter");
        filter.advance(0).expect("prime");
        filter.advance(SECOND).expect("advance");
        assert!((filter.state().gap() - (-0.1f64).exp()).abs() < 1e-12);
        filter.advance(2 * SECOND).expect("advance");
        assert!((filter.state().gap() - (-0.2f64).exp()).abs() < 1e-12);

        // Two half-steps compose to exactly one full step: the exponential form
        // is consistent under any event cadence, which the clipped Euler pull
        // was not.
        let mut fine = LatentOddsFilter::new(config, LatentOdds::new(1.0, 0.0)).expect("filter");
        fine.advance(0).expect("prime");
        fine.advance(SECOND / 2).expect("advance");
        fine.advance(SECOND).expect("advance");
        assert!((fine.state().gap() - filter.state().gap() / (-0.1f64).exp()).abs() < 1e-12);
    }

    #[test]
    fn latent_filter_rejects_a_backwards_clock() {
        let config = LatentOddsConfig {
            reversion_per_second: 0.1,
            quote_gain: 0.1,
        };
        let mut filter = LatentOddsFilter::new(config, LatentOdds::new(0.0, 0.0)).expect("filter");
        filter.advance(10 * SECOND).expect("advance");
        assert!(filter.advance(9 * SECOND).is_err());
    }

    /// Deterministic linear congruential source; no dependency, no clock.
    struct Lcg(u64);

    impl Lcg {
        fn next_unit(&mut self) -> f64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            ((self.0 >> 11) as f64 / (1u64 << 53) as f64).mul_add(2.0, -1.0)
        }
    }

    #[test]
    fn response_kernel_recovers_a_known_causal_impulse_response() {
        let truth = [0.2_f64, 0.5, 0.3];
        let mut kernel = ResponseKernel::new(ResponseKernelConfig {
            lags: 4,
            step: 0.5,
            regularization: 1e-6,
        })
        .expect("kernel");
        let mut source = Lcg(42);
        let mut buffer = [0.0f64; 3];
        for _ in 0..20_000 {
            let innovation = source.next_unit();
            buffer.rotate_right(1);
            buffer[0] = innovation;
            let response: f64 = truth.iter().zip(buffer.iter()).map(|(k, x)| k * x).sum();
            kernel.observe(innovation, response).expect("observe");
        }
        assert!((kernel.total_gain() - 1.0).abs() < 0.02);
        for (estimated, expected) in kernel.taps().iter().zip(truth.iter()) {
            assert!(
                (estimated - expected).abs() < 0.02,
                "{estimated} vs {expected}"
            );
        }
        assert!((kernel.mean_delay_lags() - 1.1).abs() < 0.05);
        assert!(kernel.incorporated_fraction(0) < 0.3);
        assert!((kernel.incorporated_fraction(3) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn response_kernel_uses_only_innovations_already_received() {
        let mut kernel = ResponseKernel::new(ResponseKernelConfig {
            lags: 3,
            step: 1.0,
            regularization: 1e-9,
        })
        .expect("kernel");
        // The first observation sees a single innovation, so only the zero-lag tap
        // can move. A non-causal estimator would spread the update backwards.
        kernel.observe(1.0, 1.0).expect("observe");
        assert!(kernel.taps()[0].abs() > 0.5);
        assert!(kernel.taps()[1].abs() < 1e-12);
        assert!(kernel.taps()[2].abs() < 1e-12);
    }

    #[test]
    fn remaining_response_delivers_the_undelivered_tail() {
        let mut kernel = ResponseKernel::new(ResponseKernelConfig {
            lags: 3,
            step: 0.5,
            regularization: 1e-6,
        })
        .expect("kernel");
        // Teach the kernel a known response, then inject one fresh unit impulse.
        let truth = [0.5_f64, 0.3, 0.2];
        let mut source = Lcg(11);
        let mut buffer = [0.0f64; 3];
        for _ in 0..20_000 {
            let innovation = source.next_unit();
            buffer.rotate_right(1);
            buffer[0] = innovation;
            let response: f64 = truth.iter().zip(buffer.iter()).map(|(k, x)| k * x).sum();
            kernel.observe(innovation, response).expect("observe");
        }
        // Flush the history with zero innovations whose true responses are still
        // generated by the same model, then send a unit impulse: at that moment
        // the delivered part is taps[0] and the owed remainder is taps[1..].
        for innovation in [0.0, 0.0, 0.0, 1.0] {
            buffer.rotate_right(1);
            buffer[0] = innovation;
            let response: f64 = truth.iter().zip(buffer.iter()).map(|(k, x)| k * x).sum();
            kernel.observe(innovation, response).expect("observe");
        }
        let owed = kernel.remaining_response();
        assert!((owed - (truth[1] + truth[2])).abs() < 0.05, "owed {owed}");
    }

    #[test]
    fn decayed_signed_area_tracks_the_recent_loop_not_the_session() {
        // An early clockwise loop followed by a long quiet stretch: the decayed
        // area forgets the old loop while the undecayed one carries it forever.
        let loop_points = [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)];
        let mut rolling = SignedAreaState::new(0.5).expect("state");
        let mut full = SignedAreaState::default();
        for (x, y) in loop_points {
            rolling.update(x, y).expect("update");
            full.update(x, y).expect("update");
        }
        assert!(rolling.area() > 0.0);
        for _ in 0..30 {
            rolling.update(0.0, 0.0).expect("update");
            full.update(0.0, 0.0).expect("update");
        }
        assert!(
            rolling.area().abs() < 1e-6,
            "recent area {}",
            rolling.area()
        );
        assert!(
            (full.area() - 1.0).abs() < 1e-12,
            "full area {}",
            full.area()
        );
    }

    #[test]
    fn causal_phase_recovers_a_known_lag_with_high_coherence() {
        let omega = std::f64::consts::TAU / 20.0;
        let lag = std::f64::consts::FRAC_PI_4;
        let mut band = PhaseBand::new(omega, 0.97, 0.01).expect("band");
        for k in 0..6_000 {
            let t = f64::from(k);
            band.update((omega * t).cos(), (omega * t - lag).cos())
                .expect("update");
        }
        assert!(band.coherence() > 0.95, "coherence {}", band.coherence());
        assert!(
            (band.phase_gap() + lag).abs() < 0.05,
            "phase gap {}",
            band.phase_gap()
        );
        assert!((band.gain() - 1.0).abs() < 0.1);
        assert!(band.filter_delay_samples() > 0.0);
    }

    #[test]
    fn incoherent_driver_and_market_report_low_coherence() {
        let mut band = PhaseBand::new(std::f64::consts::TAU / 16.0, 0.95, 0.02).expect("band");
        let mut driver = Lcg(7);
        let mut market = Lcg(99);
        for _ in 0..4_000 {
            band.update(driver.next_unit(), market.next_unit())
                .expect("update");
        }
        assert!(band.coherence() < 0.5, "coherence {}", band.coherence());
    }

    #[test]
    fn signed_area_records_orientation_exactly() {
        let square = [(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)];
        let mut forward = SignedAreaState::default();
        for (x, y) in square {
            forward.update(x, y).expect("update");
        }
        assert!((forward.area() - 1.0).abs() < 1e-15);
        assert!((forward.path_length() - 4.0).abs() < 1e-15);
        assert!((forward.turning_angle() - 3.0 * std::f64::consts::FRAC_PI_2).abs() < 1e-12);

        let mut reversed = SignedAreaState::default();
        for (x, y) in square.iter().rev() {
            reversed.update(*x, *y).expect("update");
        }
        assert!((reversed.area() + 1.0).abs() < 1e-15);
        assert!((forward.loop_score() + reversed.loop_score()).abs() < 1e-12);
    }

    #[test]
    fn signed_area_is_a_prefix_function_of_the_path() {
        let mut incremental = SignedAreaState::default();
        let mut snapshots = Vec::new();
        for k in 0..25 {
            let t = f64::from(k) * 0.2;
            incremental
                .update(t.cos(), (2.0 * t).sin())
                .expect("update");
            snapshots.push(incremental.area());
        }
        let mut replay = SignedAreaState::default();
        for (k, expected) in snapshots.iter().enumerate() {
            let t = k as f64 * 0.2;
            replay.update(t.cos(), (2.0 * t).sin()).expect("update");
            assert!((replay.area() - expected).abs() < f64::EPSILON);
        }
    }
}
