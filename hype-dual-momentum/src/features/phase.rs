use rust_decimal::{
    prelude::{FromPrimitive, ToPrimitive},
    Decimal,
};

use crate::{circular_history::CircularHistory, features::KinematicEstimate, state::TimedPoint};

pub fn causal_phase(estimate: &KinematicEstimate) -> Decimal {
    let velocity = estimate.velocity_per_second.to_f64().unwrap_or_default();
    let acceleration = estimate
        .acceleration_per_second_squared
        .to_f64()
        .unwrap_or_default();
    Decimal::from_f64(acceleration.atan2(velocity)).unwrap_or(Decimal::ZERO)
}

/// Time-ordered signed area between the underlying and Kalshi paths. Histories
/// need not share timestamps; the compact baseline aligns the newest available
/// points by rank. A production implementation should use causal as-of joins.
pub fn signed_area(
    underlying: &CircularHistory<TimedPoint>,
    kalshi: &CircularHistory<TimedPoint>,
    now_monotonic_ns: u64,
    window_ms: u64,
) -> Decimal {
    let cutoff = now_monotonic_ns.saturating_sub(window_ms.saturating_mul(1_000_000));
    let u: Vec<&TimedPoint> = underlying
        .iter()
        .filter(|point| point.monotonic_ns >= cutoff)
        .collect();
    let k: Vec<&TimedPoint> = kalshi
        .iter()
        .filter(|point| point.monotonic_ns >= cutoff)
        .collect();
    let count = u.len().min(k.len());
    if count < 2 {
        return Decimal::ZERO;
    }
    let mut area = Decimal::ZERO;
    let u_start = u.len() - count;
    let k_start = k.len() - count;
    for index in 1..count {
        let u0 = u[u_start + index - 1].value;
        let u1 = u[u_start + index].value;
        let k0 = k[k_start + index - 1].value;
        let k1 = k[k_start + index].value;
        area += (u0 * k1 - u1 * k0) / Decimal::from(2u32);
    }
    area
}
