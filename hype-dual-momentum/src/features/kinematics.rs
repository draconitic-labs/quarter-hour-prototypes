use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};
use serde::{Deserialize, Serialize};

use crate::{circular_history::CircularHistory, state::TimedPoint};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct KinematicEstimate {
    pub level: Decimal,
    pub velocity_per_second: Decimal,
    pub acceleration_per_second_squared: Decimal,
    pub jerk_per_second_cubed: Decimal,
    pub curvature: Decimal,
    pub residual_scale: Decimal,
    pub effective_points: usize,
    pub oldest_age_ms: u64,
    pub valid: bool,
}

#[derive(Debug, Default)]
pub struct KinematicEstimator;

impl KinematicEstimator {
    /// Minimal causal estimator using a weighted quadratic fit over already
    /// received points. It is intentionally compact; you can replace it with
    /// the blueprint's robust one-sided local polynomial or state-space filter
    /// while retaining this output contract.
    pub fn estimate(
        &self,
        history: &CircularHistory<TimedPoint>,
        now_monotonic_ns: u64,
        window_ms: u64,
    ) -> KinematicEstimate {
        let cutoff_ns = now_monotonic_ns.saturating_sub(window_ms.saturating_mul(1_000_000));
        let points: Vec<&TimedPoint> = history
            .iter()
            .rev()
            .take_while(|point| point.monotonic_ns >= cutoff_ns)
            .collect();
        if points.len() < 3 {
            return KinematicEstimate {
                effective_points: points.len(),
                valid: false,
                ..KinematicEstimate::default()
            };
        }

        let latest_ns = points[0].monotonic_ns;
        let mut sw = 0.0;
        let mut sx = 0.0;
        let mut sx2 = 0.0;
        let mut sx3 = 0.0;
        let mut sx4 = 0.0;
        let mut sy = 0.0;
        let mut sxy = 0.0;
        let mut sx2y = 0.0;
        let half_life = (window_ms as f64 / 3.0).max(1.0);

        for point in &points {
            let x = -((latest_ns.saturating_sub(point.monotonic_ns)) as f64) / 1_000_000_000.0;
            let age_ms = -x * 1_000.0;
            let weight = 0.5_f64.powf(age_ms / half_life);
            let y = point.value.to_f64().unwrap_or_default();
            sw += weight;
            sx += weight * x;
            sx2 += weight * x * x;
            sx3 += weight * x * x * x;
            sx4 += weight * x * x * x * x;
            sy += weight * y;
            sxy += weight * x * y;
            sx2y += weight * x * x * y;
        }

        let matrix = [[sw, sx, sx2], [sx, sx2, sx3], [sx2, sx3, sx4]];
        let rhs = [sy, sxy, sx2y];
        let Some([a0, a1, a2]) = solve_3x3(matrix, rhs) else {
            return KinematicEstimate {
                effective_points: points.len(),
                valid: false,
                ..KinematicEstimate::default()
            };
        };

        let mut weighted_squared_error = 0.0;
        for point in &points {
            let x = -((latest_ns.saturating_sub(point.monotonic_ns)) as f64) / 1_000_000_000.0;
            let age_ms = -x * 1_000.0;
            let weight = 0.5_f64.powf(age_ms / half_life);
            let y = point.value.to_f64().unwrap_or_default();
            let fitted = a0 + a1 * x + a2 * x * x;
            weighted_squared_error += weight * (y - fitted).powi(2);
        }
        let residual = (weighted_squared_error / sw.max(1e-12)).sqrt();
        let acceleration = 2.0 * a2;
        let curvature = acceleration / (1.0 + a1 * a1).powf(1.5);
        let oldest_age_ms = points
            .last()
            .map(|point| latest_ns.saturating_sub(point.monotonic_ns) / 1_000_000)
            .unwrap_or_default();

        KinematicEstimate {
            level: decimal(a0),
            velocity_per_second: decimal(a1),
            acceleration_per_second_squared: decimal(acceleration),
            jerk_per_second_cubed: Decimal::ZERO,
            curvature: decimal(curvature),
            residual_scale: decimal(residual),
            effective_points: points.len(),
            oldest_age_ms,
            valid: true,
        }
    }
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
        for column in pivot..3 {
            matrix[pivot][column] /= denominator;
        }
        rhs[pivot] /= denominator;
        for row in 0..3 {
            if row == pivot {
                continue;
            }
            let factor = matrix[row][pivot];
            for column in pivot..3 {
                matrix[row][column] -= factor * matrix[pivot][column];
            }
            rhs[row] -= factor * rhs[pivot];
        }
    }
    Some(rhs)
}

fn decimal(value: f64) -> Decimal {
    Decimal::from_f64(value).unwrap_or(Decimal::ZERO)
}
