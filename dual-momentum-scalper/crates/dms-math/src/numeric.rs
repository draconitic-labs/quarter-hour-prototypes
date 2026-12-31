//! Deterministic numerical primitives shared by every sub-engine.
//!
//! Nothing here allocates on the hot path, reads a clock, or performs I/O. Every
//! routine is a pure function of its arguments so replay, shadow, and live modes
//! produce identical values from identical inputs.

use serde::{Deserialize, Serialize};

use crate::MathError;

/// Standard-normal 5% quantile. Used to publish `p05`/`p95` from a mean/variance pair.
pub const Z_05: f64 = -1.644_853_626_951_472_7;

/// Smallest probability the engine will transport into log-odds or Fisher coordinates.
pub const PROBABILITY_FLOOR: f64 = 1e-12;

/// Standard-normal density.
pub fn normal_pdf(x: f64) -> f64 {
    const INV_SQRT_2PI: f64 = 0.398_942_280_401_432_7;
    INV_SQRT_2PI * (-0.5 * x * x).exp()
}

/// Standard-normal cumulative distribution function.
///
/// Hart's rational approximation as published by Graeme West, "Better
/// approximations to cumulative normal functions". It is accurate to roughly
/// double precision across the whole real line, which matters because the
/// settlement prior is evaluated deep in the tails during the final window.
pub fn normal_cdf(x: f64) -> f64 {
    let magnitude = x.abs();
    let tail = if magnitude > 37.0 {
        let log_tail = -0.5 * magnitude * magnitude - 0.5 * std::f64::consts::TAU.ln()
            + normal_log_mills_ratio(magnitude);
        if log_tail < f64::from_bits(1).ln() {
            0.0
        } else {
            log_tail.exp()
        }
    } else {
        let gaussian = (-0.5 * magnitude * magnitude).exp();
        if magnitude < 7.071_067_811_865_47 {
            let mut numerator = 0.035_262_496_599_891_1 * magnitude + 0.700_383_064_443_688;
            numerator = numerator * magnitude + 6.373_962_203_531_65;
            numerator = numerator * magnitude + 33.912_866_078_383;
            numerator = numerator * magnitude + 112.079_291_497_871;
            numerator = numerator * magnitude + 221.213_596_169_931;
            numerator = numerator * magnitude + 220.206_867_912_376;
            let mut denominator = 0.088_388_347_648_318_4 * magnitude + 1.755_667_163_182_64;
            denominator = denominator * magnitude + 16.064_177_579_207;
            denominator = denominator * magnitude + 86.780_732_202_946_1;
            denominator = denominator * magnitude + 296.564_248_779_674;
            denominator = denominator * magnitude + 637.333_633_378_831;
            denominator = denominator * magnitude + 793.826_512_519_948;
            denominator = denominator * magnitude + 440.413_735_824_752;
            gaussian * numerator / denominator
        } else {
            let fraction = magnitude
                + 1.0
                    / (magnitude
                        + 2.0 / (magnitude + 3.0 / (magnitude + 4.0 / (magnitude + 0.65))));
            gaussian / (fraction * 2.506_628_274_631)
        }
    };
    if x > 0.0 { 1.0 - tail } else { tail }
}

/// Logarithm of the standard-normal Mills ratio `Phi(-x) / phi(x)` for `x > 0`.
///
/// For `x >= 8`, the alternating expansion
/// `Phi(-x) / phi(x) = (1/x)(1 - 1/x^2 + 3/x^4 - 15/x^6 + ...)`
/// is accumulated only while successive terms decrease. The truncation error
/// is then bounded by the first omitted term. This keeps extreme Gaussian-tail
/// products finite without describing the numerical approximation as an exact
/// CDF evaluation.
pub fn normal_log_mills_ratio(x: f64) -> f64 {
    debug_assert!(x.is_finite() && x > 0.0);
    if x < 8.0 {
        return normal_cdf(-x).ln() + 0.5 * x * x + 0.5 * std::f64::consts::TAU.ln();
    }

    let inverse_square = 1.0 / (x * x);
    let mut term = 1.0;
    let mut series = 1.0;
    for index in 1..=128 {
        let next = -term * f64::from(2 * index - 1) * inverse_square;
        if next.abs() >= term.abs() {
            break;
        }
        series += next;
        term = next;
        if next.abs() <= f64::EPSILON * series.abs() {
            break;
        }
    }
    series.ln() - x.ln()
}

/// Clamp a probability away from the open-interval boundaries.
pub fn clamp_probability(p: f64) -> f64 {
    p.clamp(PROBABILITY_FLOOR, 1.0 - PROBABILITY_FLOOR)
}

/// Log-odds of a probability.
pub fn logit(p: f64) -> f64 {
    let p = clamp_probability(p);
    (p / (1.0 - p)).ln()
}

/// Probability of a log-odds value.
pub fn logistic(l: f64) -> f64 {
    if l >= 0.0 {
        let e = (-l).exp();
        1.0 / (1.0 + e)
    } else {
        let e = l.exp();
        e / (1.0 + e)
    }
}

/// Wrap a phase into `(-pi, pi]`.
pub fn wrap_phase(x: f64) -> f64 {
    let two_pi = std::f64::consts::TAU;
    let mut w = x % two_pi;
    if w > std::f64::consts::PI {
        w -= two_pi;
    } else if w <= -std::f64::consts::PI {
        w += two_pi;
    }
    w
}

/// Reject a non-finite value before it can reach a published distribution.
pub fn finite(label: &'static str, x: f64) -> Result<f64, MathError> {
    if x.is_finite() {
        Ok(x)
    } else {
        Err(MathError::InvalidInput(format!("{label} is not finite")))
    }
}

/// Cholesky factorisation of a small symmetric positive-definite matrix.
///
/// Returns the lower triangle and the ratio of the largest to the smallest
/// pivot, which the jet estimator publishes as a conditioning proxy.
fn cholesky<const N: usize>(matrix: &[[f64; N]; N]) -> Option<([[f64; N]; N], f64)> {
    let mut lower = [[0.0f64; N]; N];
    let mut min_pivot = f64::INFINITY;
    let mut max_pivot = 0.0f64;
    for i in 0..N {
        for j in 0..=i {
            let sum = matrix[i][j] - (0..j).map(|k| lower[i][k] * lower[j][k]).sum::<f64>();
            if i == j {
                if sum <= 0.0 || !sum.is_finite() {
                    return None;
                }
                let pivot = sum.sqrt();
                min_pivot = min_pivot.min(pivot);
                max_pivot = max_pivot.max(pivot);
                lower[i][j] = pivot;
            } else {
                lower[i][j] = sum / lower[j][j];
            }
        }
    }
    Some((lower, (max_pivot / min_pivot).powi(2)))
}

/// Solve `matrix x = rhs` for a symmetric positive-definite `matrix`.
///
/// Returns the solution and the squared pivot ratio of the Cholesky factor, a
/// lower-bound proxy for the condition number that the jet estimator publishes.
pub fn spd_solve<const N: usize>(
    matrix: &[[f64; N]; N],
    rhs: &[f64; N],
) -> Option<([f64; N], f64)> {
    let (lower, condition) = cholesky(matrix)?;
    let mut forward = [0.0f64; N];
    for i in 0..N {
        let sum = rhs[i] - (0..i).map(|k| lower[i][k] * forward[k]).sum::<f64>();
        forward[i] = sum / lower[i][i];
    }
    let mut solution = [0.0f64; N];
    for i in (0..N).rev() {
        let sum = forward[i] - ((i + 1)..N).map(|k| lower[k][i] * solution[k]).sum::<f64>();
        solution[i] = sum / lower[i][i];
    }
    Some((solution, condition))
}

/// Inverse of a symmetric positive-definite matrix, column by column.
pub fn spd_inverse<const N: usize>(a: &[[f64; N]; N]) -> Option<[[f64; N]; N]> {
    let mut inverse = [[0.0f64; N]; N];
    for i in 0..N {
        let mut unit = [0.0f64; N];
        unit[i] = 1.0;
        let (column, _) = spd_solve(a, &unit)?;
        for j in 0..N {
            inverse[j][i] = column[j];
        }
    }
    Some(inverse)
}

/// Streaming mean and variance (Welford), used for residual atlases.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct RunningMoments {
    count: u64,
    mean: f64,
    sum_squares: f64,
}

impl RunningMoments {
    pub fn observe(&mut self, x: f64) {
        self.count += 1;
        let delta = x - self.mean;
        self.mean += delta / self.count as f64;
        self.sum_squares += delta * (x - self.mean);
    }

    pub const fn count(self) -> u64 {
        self.count
    }

    pub const fn mean(self) -> f64 {
        if self.count == 0 { 0.0 } else { self.mean }
    }

    /// Sample variance; zero until two observations exist.
    pub fn variance(self) -> f64 {
        if self.count < 2 {
            0.0
        } else {
            self.sum_squares / (self.count - 1) as f64
        }
    }

    pub fn standard_deviation(self) -> f64 {
        self.variance().sqrt()
    }
}

/// Minimal complex value for the causal quadrature/phase lane.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct Complex {
    pub re: f64,
    pub im: f64,
}

impl Complex {
    pub const ZERO: Self = Self { re: 0.0, im: 0.0 };

    pub const fn new(re: f64, im: f64) -> Self {
        Self { re, im }
    }

    #[must_use]
    pub fn unit(angle: f64) -> Self {
        Self::new(angle.cos(), angle.sin())
    }

    #[must_use]
    pub const fn conjugate(self) -> Self {
        Self::new(self.re, -self.im)
    }

    #[must_use]
    pub const fn plus(self, other: Self) -> Self {
        Self::new(self.re + other.re, self.im + other.im)
    }

    #[must_use]
    pub const fn times(self, other: Self) -> Self {
        Self::new(
            self.re * other.re - self.im * other.im,
            self.re * other.im + self.im * other.re,
        )
    }

    #[must_use]
    pub const fn scaled(self, factor: f64) -> Self {
        Self::new(self.re * factor, self.im * factor)
    }

    pub const fn norm_squared(self) -> f64 {
        self.re * self.re + self.im * self.im
    }

    pub fn modulus(self) -> f64 {
        self.norm_squared().sqrt()
    }

    pub fn argument(self) -> f64 {
        self.im.atan2(self.re)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOL: f64 = 1e-12;

    #[test]
    fn normal_cdf_is_exact_at_the_median_and_symmetric() {
        assert!((normal_cdf(0.0) - 0.5).abs() < f64::EPSILON);
        for x in [0.25_f64, 1.0, 2.5, 6.0, 9.0] {
            assert!((normal_cdf(x) + normal_cdf(-x) - 1.0).abs() < 1e-14);
        }
    }

    #[test]
    fn normal_cdf_matches_reference_values() {
        // Reference values from the standard normal table to 15 digits.
        assert!((normal_cdf(1.0) - 0.841_344_746_068_543).abs() < 1e-13);
        assert!((normal_cdf(-1.96) - 0.024_997_895_148_220_4).abs() < 1e-13);
        assert!((normal_cdf(3.0) - 0.998_650_101_968_369_9).abs() < 1e-13);
    }

    #[test]
    fn logit_and_logistic_invert_each_other() {
        for p in [0.001_f64, 0.1, 0.37, 0.5, 0.93, 0.999] {
            assert!((logistic(logit(p)) - p).abs() < TOL);
        }
    }

    #[test]
    fn spd_solve_recovers_a_known_solution() {
        let a = [[4.0, 1.0, 0.0], [1.0, 3.0, 1.0], [0.0, 1.0, 2.0]];
        let x = [1.0, -2.0, 0.5];
        let mut b = [0.0; 3];
        for i in 0..3 {
            for j in 0..3 {
                b[i] += a[i][j] * x[j];
            }
        }
        let (solved, condition) = spd_solve(&a, &b).expect("positive definite");
        for i in 0..3 {
            assert!((solved[i] - x[i]).abs() < 1e-12);
        }
        assert!(condition >= 1.0);
    }

    #[test]
    fn spd_solve_rejects_a_singular_matrix() {
        let a = [[1.0, 1.0], [1.0, 1.0]];
        assert!(spd_solve(&a, &[1.0, 1.0]).is_none());
    }

    #[test]
    fn running_moments_match_the_closed_form() {
        let mut m = RunningMoments::default();
        for x in [2.0_f64, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0] {
            m.observe(x);
        }
        assert_eq!(m.count(), 8);
        assert!((m.mean() - 5.0).abs() < TOL);
        // Sample variance of the classic 8-point set is 32/7.
        assert!((m.variance() - 32.0 / 7.0).abs() < TOL);
    }

    #[test]
    fn wrap_phase_stays_in_the_principal_branch() {
        assert!((wrap_phase(std::f64::consts::PI) - std::f64::consts::PI).abs() < TOL);
        assert!((wrap_phase(3.0 * std::f64::consts::PI) - std::f64::consts::PI).abs() < TOL);
        assert!(wrap_phase(-std::f64::consts::PI) > 0.0);
    }

    #[test]
    fn complex_products_follow_the_algebra() {
        let z = Complex::new(1.0, 2.0);
        let w = Complex::new(-3.0, 0.5);
        let p = z.times(w);
        assert!((p.re - (-4.0)).abs() < TOL);
        assert!((p.im - (-5.5)).abs() < TOL);
        assert!((z.times(z.conjugate()).re - z.norm_squared()).abs() < TOL);
        assert!(z.times(z.conjugate()).im.abs() < TOL);
    }

    #[test]
    fn finite_rejects_nan() {
        assert!(finite("x", f64::NAN).is_err());
        assert!(finite("x", 1.0).is_ok());
    }
}
