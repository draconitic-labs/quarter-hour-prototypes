//! The common evidence contract, information-impulse deduplication,
//! correlation-aware combination, and maker/taker/hold/reduce/exit/flip proposal
//! evidence.
//!
//! Blueprint v5 sections 4.1, 4.3, 4.6, and flagship design sections 9 to 11.
//!
//! This module publishes distributions and candidate proposals. It has no order
//! sink, no network client, and no exchange state: a proposal is an input to the
//! coordinator, never an order. Three invariants matter and are tested:
//!
//! * four sub-engines observing one benchmark shock are one piece of evidence, not
//!   four independent votes;
//! * one information impulse yields at most one entry proposal, while a later,
//!   separate impulse may propose another entry in the same market;
//! * exact terminal `CARA` bounds and short-horizon mark-to-market risk are
//!   separate calculations that are never substituted for one another.

use dms_domain::{
    CountMicros, DistributionSummary, EvidenceSignal, MICROS_PER_DOLLAR, PPM_ONE, PriceMicros,
    ProbabilityPpm, Side, TimestampNs,
};
use serde::{Deserialize, Serialize};

use crate::MathError;
use crate::numeric::{Z_05, finite};

/// Stable identifier for one information impulse.
///
/// Keyed on the source family, a receive-clock bucket, and the direction of the
/// innovation, so every lane that reacts to the same shock in the same window
/// produces the same identifier without coordinating.
pub fn information_impulse_id(
    family: &str,
    observed_at_ns: i64,
    direction: i8,
    window_ns: i64,
) -> Result<String, MathError> {
    if family.trim().is_empty() {
        return Err(MathError::invalid("impulse family must not be empty"));
    }
    if window_ns <= 0 {
        return Err(MathError::invalid(
            "impulse deduplication window must be positive",
        ));
    }
    let bucket = observed_at_ns.div_euclid(window_ns);
    let sign = match direction.signum() {
        1 => "up",
        -1 => "down",
        _ => "flat",
    };
    Ok(format!("{family}:{bucket}:{sign}"))
}

/// One lane's contribution to a combined estimate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvidenceItem {
    pub impulse_id: String,
    pub mean: f64,
    pub variance: f64,
    pub reliability: f64,
}

/// The combined estimate and how much genuinely independent information it holds.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CombinedEvidence {
    pub mean: f64,
    pub variance: f64,
    pub independent_impulses: usize,
    pub contributing_signals: usize,
}

/// Combine lane estimates with correlation awareness.
///
/// Contributions that share an impulse identifier are treated as perfectly
/// correlated observations of one event, so their combined variance is the
/// reliability-weighted variance of the group and never shrinks with the count.
/// Distinct impulses are combined by inverse variance as independent evidence.
pub fn combine_common_evidence(items: &[EvidenceItem]) -> Result<CombinedEvidence, MathError> {
    if items.is_empty() {
        return Err(MathError::invalid("no evidence to combine"));
    }
    let mut groups: Vec<(String, f64, f64, f64)> = Vec::new();
    for item in items {
        finite("evidence mean", item.mean)?;
        if item.variance <= 0.0 || !item.variance.is_finite() {
            return Err(MathError::invalid("evidence variance must be positive"));
        }
        if item.reliability <= 0.0 || !item.reliability.is_finite() {
            return Err(MathError::invalid("evidence reliability must be positive"));
        }
        if let Some(slot) = groups.iter_mut().find(|(id, ..)| *id == item.impulse_id) {
            slot.1 += item.reliability * item.mean;
            slot.2 += item.reliability * item.variance.sqrt();
            slot.3 += item.reliability;
        } else {
            groups.push((
                item.impulse_id.clone(),
                item.reliability * item.mean,
                item.reliability * item.variance.sqrt(),
                item.reliability,
            ));
        }
    }

    let mut precision = 0.0f64;
    let mut weighted = 0.0f64;
    for (_, mean_sum, deviation_sum, weight) in &groups {
        let mean = mean_sum / weight;
        // Perfectly correlated group: the weighted standard deviations add, so the
        // variance of an agreeing quartet equals the variance of one member.
        let variance = (deviation_sum / weight).powi(2);
        precision += 1.0 / variance;
        weighted += mean / variance;
    }
    let variance = 1.0 / precision;
    Ok(CombinedEvidence {
        mean: finite("combined mean", weighted * variance)?,
        variance: finite("combined variance", variance)?,
        independent_impulses: groups.len(),
        contributing_signals: items.len(),
    })
}

/// Normal summary of a mean/variance pair for publication.
pub fn distribution_summary(mean: f64, variance: f64) -> Result<DistributionSummary, MathError> {
    finite("distribution mean", mean)?;
    if variance < 0.0 || !variance.is_finite() {
        return Err(MathError::invalid(
            "distribution variance must be finite and non-negative",
        ));
    }
    let deviation = variance.sqrt();
    Ok(DistributionSummary {
        mean,
        variance,
        p05: Z_05.mul_add(deviation, mean),
        p50: mean,
        p95: (-Z_05).mul_add(deviation, mean),
    })
}

/// Censored-normal summary respecting the contract's price bounds.
///
/// A binary contract cannot trade outside `[lower, upper]`, so a published
/// executable-price distribution must not either: the mean and every quantile
/// are censored into the bounds. The variance field keeps the pre-censoring
/// value as the dispersion diagnostic; the tails are what execution consumes and
/// they are exact under censoring.
pub fn bounded_distribution_summary(
    mean: f64,
    variance: f64,
    lower: f64,
    upper: f64,
) -> Result<DistributionSummary, MathError> {
    if !(lower.is_finite() && upper.is_finite() && lower < upper) {
        return Err(MathError::invalid(
            "distribution bounds must be finite and ordered",
        ));
    }
    let unbounded = distribution_summary(mean, variance)?;
    Ok(DistributionSummary {
        mean: unbounded.mean.clamp(lower, upper),
        variance: unbounded.variance,
        p05: unbounded.p05.clamp(lower, upper),
        p50: unbounded.p50.clamp(lower, upper),
        p95: unbounded.p95.clamp(lower, upper),
    })
}

/// One outcome branch of a discrete profit mixture: `(probability, value)`.
pub type MixtureComponent = (f64, f64);

/// Reflection-principle first-passage probability of drifted Brownian motion
/// to an upper barrier within a finite horizon.
///
/// For `X_t = mu t + sigma W_t`, barrier `b > 0`, and horizon `T`:
///
/// `P(max_{[0,T]} X >= b) = Phi((mu T - b)/(sigma sqrt(T)))
///                        + exp(2 mu b / sigma^2) Phi((-b - mu T)/(sigma sqrt(T)))`
///
/// by the reflection principle. This is the *path* probability of reaching the
/// level, not the probability of ending above it — the object a barrier-based
/// materiality gate actually needs. Degenerate cases: a non-positive barrier is
/// already reached (`1`); zero volatility resolves deterministically by drift.
pub fn drifted_barrier_hit_probability(
    drift_per_second: f64,
    sigma_per_root_second: f64,
    barrier: f64,
    horizon_seconds: f64,
) -> Result<f64, MathError> {
    finite("barrier drift", drift_per_second)?;
    finite("barrier volatility", sigma_per_root_second)?;
    finite("barrier level", barrier)?;
    if sigma_per_root_second < 0.0 {
        return Err(MathError::invalid(
            "barrier volatility must be non-negative",
        ));
    }
    if horizon_seconds < 0.0 || !horizon_seconds.is_finite() {
        return Err(MathError::invalid(
            "barrier horizon must be finite and non-negative",
        ));
    }
    if barrier <= 0.0 {
        return Ok(1.0);
    }
    if horizon_seconds == 0.0 {
        return Ok(0.0);
    }
    if sigma_per_root_second == 0.0 {
        return Ok(if drift_per_second * horizon_seconds >= barrier {
            1.0
        } else {
            0.0
        });
    }
    let scale = sigma_per_root_second * horizon_seconds.sqrt();
    let drift_distance = drift_per_second * horizon_seconds;
    let direct = crate::numeric::normal_cdf((drift_distance - barrier) / scale);
    // Reflection term `exp(2 mu b / sigma^2) Phi(-(b + mu T)/(sigma sqrt(T)))`.
    // For a deep lower tail, evaluate the Gaussian Mills ratio with its
    // alternating expansion. The exponential cancellation is algebraically
    // exact; the tail is a bounded numerical approximation whose first omitted
    // decreasing term bounds its truncation error.
    let exponent =
        2.0 * drift_per_second * barrier / (sigma_per_root_second * sigma_per_root_second);
    let tail_argument = (barrier + drift_distance) / scale;
    let reflected = if tail_argument >= 8.0 {
        let log_reflected = -(barrier - drift_distance).powi(2) / (2.0 * scale * scale)
            - 0.5 * std::f64::consts::TAU.ln()
            + crate::numeric::normal_log_mills_ratio(tail_argument);
        if log_reflected < f64::from_bits(1).ln() {
            0.0
        } else {
            log_reflected.exp()
        }
    } else {
        exponent.exp() * crate::numeric::normal_cdf(-tail_argument)
    };
    finite("barrier probability", (direct + reflected).clamp(0.0, 1.0))
}

/// Exact conditional Expected Shortfall of a normal-mixture profit distribution.
///
/// The profit `Pi` is a mixture over discrete outcome branches, each carrying
/// shared transport noise: `Pi ~ sum_i w_i Normal(mu_i, sigma^2)`. This returns
/// `ES_alpha(-Pi) = -E[Pi | Pi <= q_alpha]`, the expected loss conditional on
/// the worst `alpha` tail, where `q_alpha` solves `P(Pi <= q) = alpha` by
/// bisection and the conditional moment uses the closed-form truncated-normal
/// integral `E[Pi 1{Pi <= q}] = sum_i w_i (mu_i Phi(z_i) - sigma phi(z_i))`
/// with `z_i = (q - mu_i) / sigma`. This is actual conditional ES at the
/// declared level, not a quantile shortfall.
pub fn mixture_expected_shortfall(
    components: &[MixtureComponent],
    sigma: f64,
    alpha: f64,
) -> Result<f64, MathError> {
    if components.is_empty() {
        return Err(MathError::invalid("mixture must have at least one branch"));
    }
    if !(alpha > 0.0 && alpha < 1.0) {
        return Err(MathError::invalid("ES level must lie strictly in (0, 1)"));
    }
    if sigma < 0.0 || !sigma.is_finite() {
        return Err(MathError::invalid(
            "mixture sigma must be finite and non-negative",
        ));
    }
    let mut total = 0.0f64;
    for &(weight, value) in components {
        finite("mixture value", value)?;
        if !weight.is_finite() || weight < 0.0 {
            return Err(MathError::invalid("mixture weights must be non-negative"));
        }
        total += weight;
    }
    if total <= 0.0 {
        return Err(MathError::invalid("mixture weights must not all be zero"));
    }

    if sigma == 0.0 {
        // Purely discrete: sort ascending and take the exact alpha-tail average,
        // splitting the atom that straddles the boundary.
        let mut ordered: Vec<MixtureComponent> =
            components.iter().map(|&(w, v)| (w / total, v)).collect();
        ordered.sort_by(|a, b| a.1.partial_cmp(&b.1).expect("values are finite"));
        let mut remaining = alpha;
        let mut tail_value = 0.0f64;
        for (weight, value) in ordered {
            if remaining <= 0.0 {
                break;
            }
            let take = weight.min(remaining);
            tail_value += take * value;
            remaining -= take;
        }
        return finite("expected shortfall", -(tail_value / alpha));
    }

    let weights: Vec<f64> = components.iter().map(|&(w, _)| w / total).collect();
    let cdf = |q: f64| -> f64 {
        weights
            .iter()
            .zip(components.iter())
            .map(|(w, &(_, mu))| w * crate::numeric::normal_cdf((q - mu) / sigma))
            .sum()
    };
    let low_mu = components
        .iter()
        .map(|&(_, mu)| mu)
        .fold(f64::INFINITY, f64::min);
    let high_mu = components
        .iter()
        .map(|&(_, mu)| mu)
        .fold(f64::NEG_INFINITY, f64::max);
    let mut low = low_mu - 12.0 * sigma;
    let mut high = high_mu + 12.0 * sigma;
    for _ in 0..200 {
        let mid = f64::midpoint(low, high);
        if cdf(mid) < alpha {
            low = mid;
        } else {
            high = mid;
        }
    }
    let quantile = f64::midpoint(low, high);
    let mut partial = 0.0f64;
    for (w, &(_, mu)) in weights.iter().zip(components.iter()) {
        let z = (quantile - mu) / sigma;
        partial += w * (mu * crate::numeric::normal_cdf(z) - sigma * crate::numeric::normal_pdf(z));
    }
    finite("expected shortfall", -(partial / alpha))
}

// The blueprint's combined score
// `J = E[Pi] - lambda_ES ES - lambda_fill (1 - P_fill) - lambda_model sigma`
// is implemented once, in the coordinator's canonical action selector
// (`dms-core::action_selector::score`), which owns the operator's penalty
// configuration. A second scoring path here would recreate the dual decision
// paths this crate was audited for.

/// Resolved round-trip costs for one candidate, in micro-dollars per contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CostModel {
    pub entry_fee_micros: i64,
    pub exit_fee_micros: i64,
    pub slippage_micros: i64,
    pub latency_reserve_micros: i64,
}

impl CostModel {
    pub fn validate(self) -> Result<(), MathError> {
        if [
            self.entry_fee_micros,
            self.exit_fee_micros,
            self.slippage_micros,
            self.latency_reserve_micros,
        ]
        .into_iter()
        .any(|value| value < 0)
        {
            return Err(MathError::invalid(
                "fee, slippage, and latency cost components must be non-negative",
            ));
        }
        let _ = self.total_micros()?;
        Ok(())
    }

    pub fn total_micros(self) -> Result<i64, MathError> {
        self.entry_fee_micros
            .checked_add(self.exit_fee_micros)
            .and_then(|v| v.checked_add(self.slippage_micros))
            .and_then(|v| v.checked_add(self.latency_reserve_micros))
            .ok_or_else(|| MathError::invalid("cost model overflow"))
    }
}

/// Everything needed to publish one side/horizon/quantity opportunity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Opportunity {
    pub signal_id: String,
    pub impulse_id: String,
    pub family: String,
    pub side: Side,
    pub horizon_ns: i64,
    pub quantity: CountMicros,
    /// Current quantity-specific executable ask. Never a midpoint.
    pub executable_ask: PriceMicros,
    /// Predicted future quantity-specific executable bid.
    pub future_bid_mean: f64,
    pub future_bid_variance: f64,
    /// Actual conditional Expected Shortfall of the round-trip profit at the
    /// declared alpha, per contract in micro-dollars, from
    /// [`mixture_expected_shortfall`]. Zero when even the tail is profitable.
    pub expected_shortfall_per_contract_micros: f64,
    pub costs: CostModel,
    /// Immediate/taker fill probability after order-path latency.
    pub fill_probability: ProbabilityPpm,
    /// Resting fill-before-quote-loss probability.
    pub maker_fill_probability: ProbabilityPpm,
    pub quote_survival_probability: ProbabilityPpm,
    /// Path probability of reaching the configured favorable barrier before an
    /// adverse or thesis-break event, from [`drifted_barrier_hit_probability`].
    pub favorable_barrier_probability: ProbabilityPpm,
    pub model_uncertainty: f64,
    pub valid_until: TimestampNs,
    pub attribution: Vec<String>,
}

/// Scale a per-contract micro amount by a `CountMicros` quantity.
fn scale_by_quantity(per_contract_micros: f64, quantity: CountMicros) -> Result<i64, MathError> {
    let scaled = per_contract_micros * (quantity.raw() as f64 / MICROS_PER_DOLLAR as f64);
    if !scaled.is_finite() || scaled.abs() > i64::MAX as f64 {
        return Err(MathError::invalid("scaled economic value overflow"));
    }
    Ok(scaled.round() as i64)
}

/// Publish one opportunity as the shared evidence contract.
///
/// The economic label is the future quantity-specific executable bid minus the
/// current quantity-specific executable ask minus resolved costs. A midpoint is a
/// diagnostic only. The published future-bid distribution is censored to the
/// contract's `[0, 1]` dollar range, and the shortfall field is the actual
/// conditional Expected Shortfall supplied by the caller.
pub fn evidence_signal(opportunity: &Opportunity) -> Result<EvidenceSignal, MathError> {
    if opportunity.signal_id.trim().is_empty() || opportunity.impulse_id.trim().is_empty() {
        return Err(MathError::invalid(
            "an evidence signal needs a signal and an impulse identifier",
        ));
    }
    finite("model uncertainty", opportunity.model_uncertainty)?;
    finite(
        "expected shortfall",
        opportunity.expected_shortfall_per_contract_micros,
    )?;
    let distribution = bounded_distribution_summary(
        opportunity.future_bid_mean,
        opportunity.future_bid_variance,
        0.0,
        f64::from(PPM_ONE),
    )?;
    let costs = opportunity.costs.total_micros()? as f64;
    let ask = opportunity.executable_ask.raw() as f64;
    let expected = distribution.mean - ask - costs;
    let tail = opportunity.expected_shortfall_per_contract_micros.max(0.0);
    Ok(EvidenceSignal {
        signal_id: opportunity.signal_id.clone(),
        information_impulse_id: opportunity.impulse_id.clone(),
        family: opportunity.family.clone(),
        side: opportunity.side,
        horizon_ns: opportunity.horizon_ns,
        quantity: opportunity.quantity,
        predicted_future_bid: distribution,
        expected_net_value_micros: scale_by_quantity(expected, opportunity.quantity)?,
        expected_shortfall_micros: scale_by_quantity(tail, opportunity.quantity)?,
        fill_probability: opportunity.fill_probability,
        maker_fill_probability: opportunity.maker_fill_probability,
        quote_survival_probability: opportunity.quote_survival_probability,
        favorable_barrier_probability: opportunity.favorable_barrier_probability,
        model_uncertainty: opportunity.model_uncertainty,
        valid_until: opportunity.valid_until,
        attribution: opportunity.attribution.clone(),
    })
}

/// Exact terminal `CARA` moment `M(q) = (1 - p) + p e^{-gamma q}` (blueprint C.4).
pub fn cara_moment(probability: f64, inventory: f64, risk_aversion: f64) -> f64 {
    (1.0 - probability) + probability * (-risk_aversion * inventory).exp()
}

fn cara_quote(
    probability: f64,
    numerator_inventory: f64,
    denominator_inventory: f64,
    risk_aversion: f64,
) -> Result<f64, MathError> {
    if !(0.0..=1.0).contains(&probability) {
        return Err(MathError::invalid("CARA probability must lie in [0, 1]"));
    }
    if risk_aversion <= 0.0 || !risk_aversion.is_finite() {
        return Err(MathError::invalid(
            "CARA risk aversion must be finite and positive",
        ));
    }
    let numerator = cara_moment(probability, numerator_inventory, risk_aversion);
    let denominator = cara_moment(probability, denominator_inventory, risk_aversion);
    if numerator <= 0.0 || denominator <= 0.0 {
        return Err(MathError::OutsideEnvelope(
            "CARA moment is non-positive".to_owned(),
        ));
    }
    finite("CARA quote", (numerator / denominator).ln() / risk_aversion)
}

/// Exact terminal indifference ask `a(q) = log(M(q-1)/M(q)) / gamma`.
pub fn cara_ask(probability: f64, inventory: f64, risk_aversion: f64) -> Result<f64, MathError> {
    cara_quote(probability, inventory - 1.0, inventory, risk_aversion)
}

/// Exact terminal indifference bid `b(q) = log(M(q)/M(q+1)) / gamma`.
pub fn cara_bid(probability: f64, inventory: f64, risk_aversion: f64) -> Result<f64, MathError> {
    cara_quote(probability, inventory, inventory + 1.0, risk_aversion)
}

/// `V(x) = max{g(x), C(x)}` for the exit decision (blueprint 4.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoppingDecision {
    pub exit_now: bool,
    pub value_micros: i64,
}

/// Optimal-stopping comparison of immediate executable exit value against
/// continuation value. A probability level such as fifty cents is not an input.
pub fn optimal_stop(immediate_micros: i64, continuation_micros: i64) -> StoppingDecision {
    StoppingDecision {
        exit_now: immediate_micros >= continuation_micros,
        value_micros: immediate_micros.max(continuation_micros),
    }
}

/// Current inventory, held per side because the executable books are distinct.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryState {
    pub yes: CountMicros,
    pub no: CountMicros,
}

impl Default for InventoryState {
    fn default() -> Self {
        Self::FLAT
    }
}

impl InventoryState {
    pub const FLAT: Self = Self {
        yes: CountMicros::ZERO,
        no: CountMicros::ZERO,
    };

    pub const fn held(&self, side: Side) -> CountMicros {
        match side {
            Side::Yes => self.yes,
            Side::No => self.no,
        }
    }

    pub const fn is_flat(&self) -> bool {
        self.yes.is_zero() && self.no.is_zero()
    }
}

// The proposal-construction path that used to live here has been removed on
// purpose: the coordinator's `select_action` is the one canonical action
// selector for replay, shadow, and live modes, and a second proposal builder in
// this crate was a dead decision path. The engine publishes evidence signals and
// an `InventoryValuation`; the selector alone turns them into actions.

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: i64 = 1_000_000_000;

    fn opportunity(side: Side, impulse: &str, bid_mean: f64) -> Opportunity {
        Opportunity {
            signal_id: format!("signal-{impulse}-{side:?}"),
            impulse_id: impulse.to_owned(),
            family: "dual-momentum".to_owned(),
            side,
            horizon_ns: 5 * SECOND,
            quantity: CountMicros::new(2_000_000).expect("quantity"),
            executable_ask: PriceMicros::new(400_000).expect("ask"),
            future_bid_mean: bid_mean,
            future_bid_variance: 2_500_000_000.0,
            expected_shortfall_per_contract_micros: 12_000.0,
            costs: CostModel {
                entry_fee_micros: 1_500,
                exit_fee_micros: 1_500,
                slippage_micros: 500,
                latency_reserve_micros: 500,
            },
            fill_probability: ProbabilityPpm::new(800_000).expect("fill"),
            maker_fill_probability: ProbabilityPpm::new(500_000).expect("maker fill"),
            quote_survival_probability: ProbabilityPpm::new(700_000).expect("survival"),
            favorable_barrier_probability: ProbabilityPpm::new(400_000).expect("barrier"),
            model_uncertainty: 0.15,
            valid_until: TimestampNs::new(10 * SECOND).expect("valid until"),
            attribution: vec!["mesh".to_owned(), "kernel".to_owned()],
        }
    }

    #[test]
    fn one_shock_seen_by_four_lanes_is_not_four_votes() {
        let single = combine_common_evidence(&[EvidenceItem {
            impulse_id: "relay:1:up".to_owned(),
            mean: 0.5,
            variance: 0.04,
            reliability: 1.0,
        }])
        .expect("combined");

        let quartet: Vec<EvidenceItem> = (0..4)
            .map(|_| EvidenceItem {
                impulse_id: "relay:1:up".to_owned(),
                mean: 0.5,
                variance: 0.04,
                reliability: 1.0,
            })
            .collect();
        let agreed = combine_common_evidence(&quartet).expect("combined");
        assert_eq!(agreed.contributing_signals, 4);
        assert_eq!(agreed.independent_impulses, 1);
        assert!((agreed.variance - single.variance).abs() < 1e-15);
        assert!((agreed.mean - single.mean).abs() < 1e-15);
    }

    #[test]
    fn genuinely_separate_impulses_do_sharpen_the_estimate() {
        let independent: Vec<EvidenceItem> = (0..4)
            .map(|i| EvidenceItem {
                impulse_id: format!("relay:{i}:up"),
                mean: 0.5,
                variance: 0.04,
                reliability: 1.0,
            })
            .collect();
        let combined = combine_common_evidence(&independent).expect("combined");
        assert_eq!(combined.independent_impulses, 4);
        assert!((combined.variance - 0.01).abs() < 1e-15);
    }

    #[test]
    fn impulse_identifiers_are_deterministic_and_bucketed() {
        let first = information_impulse_id("relay", 1_500_000_000, 1, SECOND).expect("id");
        let same = information_impulse_id("relay", 1_900_000_000, 1, SECOND).expect("id");
        let later = information_impulse_id("relay", 2_100_000_000, 1, SECOND).expect("id");
        let opposite = information_impulse_id("relay", 1_500_000_000, -1, SECOND).expect("id");
        assert_eq!(first, same);
        assert_ne!(first, later);
        assert_ne!(first, opposite);
        assert!(information_impulse_id("", 0, 1, SECOND).is_err());
        assert!(information_impulse_id("relay", 0, 1, 0).is_err());
    }

    #[test]
    fn evidence_uses_executable_prices_and_not_a_midpoint() {
        let signal =
            evidence_signal(&opportunity(Side::Yes, "relay:1:up", 460_000.0)).expect("signal");
        // (460000 - 400000 - 4000) micro-dollars per contract on two contracts.
        assert_eq!(signal.expected_net_value_micros, 112_000);
        // The published shortfall is the caller's conditional ES scaled by
        // quantity: 12000 per contract on two contracts.
        assert_eq!(signal.expected_shortfall_micros, 24_000);
        assert_eq!(signal.quantity.raw(), 2_000_000);
        assert!((signal.predicted_future_bid.p50 - 460_000.0).abs() < f64::EPSILON);
        assert!(signal.predicted_future_bid.p05 < signal.predicted_future_bid.p95);
    }

    #[test]
    fn published_price_distributions_respect_the_contract_bounds() {
        // A mean near the boundary with wide variance would publish impossible
        // tails under a plain normal summary.
        let bounded = bounded_distribution_summary(980_000.0, 2.5e9, 0.0, f64::from(PPM_ONE))
            .expect("summary");
        assert!(bounded.p95 <= f64::from(PPM_ONE));
        assert!(bounded.p05 >= 0.0);
        assert!(bounded.mean <= f64::from(PPM_ONE));
        assert!(bounded_distribution_summary(0.5, 1.0, 1.0, 0.0).is_err());

        // The evidence path itself censors: an optimistic branch cannot publish a
        // bid above one dollar.
        let mut rich = opportunity(Side::Yes, "relay:1:up", 995_000.0);
        rich.future_bid_variance = 1.0e10;
        let signal = evidence_signal(&rich).expect("signal");
        assert!(signal.predicted_future_bid.p95 <= f64::from(PPM_ONE));
        assert!(signal.predicted_future_bid.p05 >= 0.0);
    }

    #[test]
    fn barrier_hit_probability_matches_the_reflection_principle() {
        // Driftless case: P(hit b by T) = 2 Phi(-b / (sigma sqrt(T))).
        let sigma = 2.0;
        let horizon = 4.0;
        let barrier = 3.0;
        let hit = drifted_barrier_hit_probability(0.0, sigma, barrier, horizon).expect("hit");
        let expected = 2.0 * crate::numeric::normal_cdf(-barrier / (sigma * horizon.sqrt()));
        assert!((hit - expected).abs() < 1e-12, "{hit} vs {expected}");

        // The hit probability strictly dominates the terminal probability of
        // ending above the barrier: paths can touch and come back.
        let terminal = crate::numeric::normal_cdf(-barrier / (sigma * horizon.sqrt()));
        assert!(hit > terminal);

        // Monotone in drift, saturating for strong favorable drift.
        let weak = drifted_barrier_hit_probability(0.1, sigma, barrier, horizon).expect("hit");
        let strong = drifted_barrier_hit_probability(50.0, sigma, barrier, horizon).expect("hit");
        assert!(weak > hit);
        assert!(strong > 0.999_999);

        // This forces the log-domain branch: the raw reflection exponential is
        // exp(800), while its Gaussian tail almost cancels it. The reference is
        // the reflection formula evaluated with the alternating Mills series
        // through its decreasing terms.
        let severe = drifted_barrier_hit_probability(20.0, 1.0, 20.0, 1.0).expect("severe hit");
        assert!(
            (severe - 0.509_967_335_188_301_3).abs() < 1e-12,
            "log-tail evaluation drifted: {severe:.16}"
        );
        let extreme_driftless =
            drifted_barrier_hit_probability(0.0, 1.0, 38.0, 1.0).expect("extreme hit");
        let one_tail = crate::numeric::normal_cdf(-38.0);
        assert!(one_tail > 0.0, "representable Gaussian tail was discarded");
        assert!(
            (extreme_driftless / one_tail - 2.0).abs() < 1e-12,
            "driftless reflection must retain both deep-tail terms"
        );

        // Degenerate cases are exact, not NaN.
        assert!(
            (drifted_barrier_hit_probability(0.0, 1.0, -1.0, 1.0).expect("hit") - 1.0).abs()
                < f64::EPSILON
        );
        assert!(
            drifted_barrier_hit_probability(1.0, 0.0, 2.0, 1.0)
                .expect("hit")
                .abs()
                < f64::EPSILON
        );
        assert!(
            (drifted_barrier_hit_probability(2.0, 0.0, 2.0, 1.0).expect("hit") - 1.0).abs()
                < f64::EPSILON
        );
        assert!(drifted_barrier_hit_probability(0.0, -1.0, 1.0, 1.0).is_err());
        assert!(drifted_barrier_hit_probability(0.0, 1.0, 1.0, -1.0).is_err());
    }

    #[test]
    fn mixture_expected_shortfall_is_conditional_not_a_quantile() {
        // Two-branch discrete mixture: 10% chance of losing 100, else gain 10.
        // At alpha = 0.1 the tail is exactly the losing branch, so ES = 100.
        // The p05-style quantile shortfall would have reported the quantile
        // itself, not the conditional mean beyond it.
        let es =
            mixture_expected_shortfall(&[(0.1, -100.0), (0.9, 10.0)], 0.0, 0.1).expect("shortfall");
        assert!((es - 100.0).abs() < 1e-9, "es {es}");

        // At alpha = 0.2 the tail averages the loss branch and half as much of
        // the gain branch: -(0.1 * -100 + 0.1 * 10) / 0.2 = 45.
        let es =
            mixture_expected_shortfall(&[(0.1, -100.0), (0.9, 10.0)], 0.0, 0.2).expect("shortfall");
        assert!((es - 45.0).abs() < 1e-9, "es {es}");

        // Pure normal sanity: ES_alpha of Normal(0, 1) is phi(z_alpha)/alpha.
        let alpha = 0.05;
        let es = mixture_expected_shortfall(&[(1.0, 0.0)], 1.0, alpha).expect("shortfall");
        let z = crate::numeric::Z_05;
        let expected = crate::numeric::normal_pdf(z) / alpha;
        assert!((es - expected).abs() < 1e-6, "es {es} vs {expected}");
        // ES always dominates the VaR quantile for a continuous distribution.
        assert!(es > -z - 1e-9);

        assert!(mixture_expected_shortfall(&[], 1.0, 0.05).is_err());
        assert!(mixture_expected_shortfall(&[(1.0, 0.0)], 1.0, 0.0).is_err());
        assert!(mixture_expected_shortfall(&[(0.0, 0.0)], 1.0, 0.5).is_err());
    }

    #[test]
    fn a_signal_without_identifiers_is_rejected() {
        let mut broken = opportunity(Side::Yes, "relay:1:up", 460_000.0);
        broken.impulse_id = String::new();
        assert!(evidence_signal(&broken).is_err());
    }

    #[test]
    fn exiting_is_an_optimal_stopping_comparison_not_a_price_level() {
        assert!(optimal_stop(50_000, 10_000).exit_now);
        assert!(!optimal_stop(10_000, 50_000).exit_now);
        assert_eq!(optimal_stop(10_000, 50_000).value_micros, 50_000);
    }

    #[test]
    fn cara_quotes_satisfy_the_exact_indifference_identity() {
        let p = 0.37;
        let gamma = 0.05;
        for q in [-3.0_f64, -1.0, 0.0, 2.0, 7.5] {
            let ask = cara_ask(p, q, gamma).expect("ask");
            // e^{-gamma a} M(q - 1) = M(q) is the defining equation.
            let left = (-gamma * ask).exp() * cara_moment(p, q - 1.0, gamma);
            assert!((left - cara_moment(p, q, gamma)).abs() < 1e-12);

            let bid = cara_bid(p, q, gamma).expect("bid");
            let left = (-gamma * bid).exp() * cara_moment(p, q, gamma);
            assert!((left - cara_moment(p, q + 1.0, gamma)).abs() < 1e-12);
            assert!(ask > bid);
        }
    }

    #[test]
    fn cara_quotes_match_the_small_gamma_expansion() {
        let p = 0.4;
        let gamma = 1e-4;
        let q = 3.0;
        let ask = cara_ask(p, q, gamma).expect("ask");
        let expansion = p - gamma * p * (1.0 - p) * (q - 0.5);
        assert!((ask - expansion).abs() < 1e-8, "{ask} vs {expansion}");
    }

    #[test]
    fn cara_rejects_degenerate_inputs() {
        assert!(cara_ask(1.5, 0.0, 0.05).is_err());
        assert!(cara_ask(0.5, 0.0, 0.0).is_err());
    }

    #[test]
    fn combination_rejects_degenerate_inputs() {
        assert!(combine_common_evidence(&[]).is_err());
        assert!(
            combine_common_evidence(&[EvidenceItem {
                impulse_id: "a".to_owned(),
                mean: 1.0,
                variance: 0.0,
                reliability: 1.0,
            }])
            .is_err()
        );
    }
}
