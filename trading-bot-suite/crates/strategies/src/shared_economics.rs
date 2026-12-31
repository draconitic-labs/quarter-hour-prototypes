//! Exact shared production economics for lifecycle target selection.
//!
//! The mathematical engines produce forecasts; this module owns the common
//! exchange-dollar comparison.  Values use picodollars internally so a
//! centicontract at a six-decimal price remains exact.  Expected values retain
//! two independent parts-per-billion probability scales, which keeps entry
//! fills and settlement outcomes separate through final comparison.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use kalshi_runtime::FeeSchedule;
use thiserror::Error;

use crate::production::btc_execution::Side;

pub const PICOS_PER_DOLLAR: i128 = 1_000_000_000_000;
pub const PICOS_PER_MICRODOLLAR: i128 = 1_000_000;
pub const CENT_PICOS: i128 = 10_000_000_000;
pub const FEE_QUANTUM_PICOS: i128 = 100_000_000;
pub const PROBABILITY_SCALE: u64 = 1_000_000_000;
pub const QUANTITY_MICROS_PER_CONTRACT: i64 = 1_000_000;
pub const QUANTITY_MICROS_PER_CENTI: i64 = 10_000;
pub const MAX_BOOK_BANDS: usize = 16;
pub const MAX_FILL_PATH_STATES: usize = 65_536;
pub const MAX_QUANTITY_CENTIS: i64 = 10_000;
pub const ECONOMIC_EPSILON_PICOS: i128 = 1_000;

const EXPECTED_SCALE: i128 = 1_000_000_000_000_000_000;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EconomicsError {
    #[error("price, quantity, probability, or cost is outside its exact domain")]
    InvalidDomain,
    #[error("the bounded exact economics state would exceed its production cap")]
    CapacityExceeded,
    #[error("the requested quantity exceeds executable depth at its limit")]
    InsufficientDepth,
    #[error("a required quantity-specific economic term is absent")]
    MissingQuantityTerm,
    #[error("integer arithmetic overflowed the bounded economics domain")]
    ArithmeticOverflow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TradeAction {
    Acquire,
    Reduce,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EconomicTimeInForce {
    Fok,
    Ioc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EconomicLifecycle {
    CatchUp,
    Settle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GammaPosterior {
    pub alpha: u32,
    pub beta_ns: u64,
}

impl GammaPosterior {
    pub fn survival_ppb(self, delta_ns: u64) -> Result<u64, EconomicsError> {
        if self.alpha == 0 || self.beta_ns == 0 {
            return Err(EconomicsError::InvalidDomain);
        }
        if delta_ns == 0 {
            return Ok(PROBABILITY_SCALE);
        }
        let denominator = u128::from(self.beta_ns)
            .checked_add(u128::from(delta_ns))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let numerator = u128::from(self.beta_ns)
            .checked_mul(u128::from(PROBABILITY_SCALE))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let base = round_ratio_u128(numerator, denominator)?;
        let base = u64::try_from(base).map_err(|_| EconomicsError::ArithmeticOverflow)?;
        let mut survival = PROBABILITY_SCALE;
        for _ in 0..self.alpha {
            survival = multiply_probability(survival, base)?;
        }
        Ok(survival)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EconomicBookBand {
    pub band_id: String,
    pub price_micros: i64,
    /// Quantity in millionths of a contract.  Keeping the raw book quantity
    /// until the final convolution preserves `.006 + .006 + .008 = .020`.
    pub quantity_micros: i64,
    pub depletion: GammaPosterior,
}

impl EconomicBookBand {
    pub fn from_centis(
        band_id: impl Into<String>,
        price_micros: i64,
        quantity_centis: i64,
        depletion: GammaPosterior,
    ) -> Result<Self, EconomicsError> {
        let quantity_micros = quantity_centis
            .checked_mul(QUANTITY_MICROS_PER_CENTI)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        Ok(Self {
            band_id: band_id.into(),
            price_micros,
            quantity_micros,
            depletion,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExactFeeFill {
    pub price_micros: i64,
    pub quantity_micros: i64,
    pub action: TradeAction,
    /// Optional authoritative raw fee before the venue's $0.0001 ceiling.
    pub raw_trade_fee_picos: Option<i128>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedFeeFill {
    pub trade_fee_picos: i128,
    pub rounding_fee_picos: i128,
    pub rebate_picos: i128,
    pub net_fee_picos: i128,
    pub posted_balance_change_picos: i128,
    pub accumulator_after_picos: i128,
}

pub fn resolve_fee_fills(
    fills: &[ExactFeeFill],
    schedule: FeeSchedule,
    initial_accumulator_picos: i128,
) -> Result<Vec<ResolvedFeeFill>, EconomicsError> {
    if !(0..CENT_PICOS).contains(&initial_accumulator_picos) {
        return Err(EconomicsError::InvalidDomain);
    }
    let mut accumulator = initial_accumulator_picos;
    let mut resolved = Vec::with_capacity(fills.len());
    for fill in fills {
        validate_fill(*fill)?;
        let trade_fee = fill.raw_trade_fee_picos.map_or_else(
            || official_trade_fee_picos(*fill, schedule),
            |raw| ceil_to_quantum(raw, FEE_QUANTUM_PICOS),
        )?;
        let unsigned_revenue = i128::from(fill.quantity_micros)
            .checked_mul(i128::from(fill.price_micros))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let revenue = match fill.action {
            TradeAction::Acquire => -unsigned_revenue,
            TradeAction::Reduce => unsigned_revenue,
        };
        let before_rounding = revenue
            .checked_sub(trade_fee)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let posted = before_rounding.div_euclid(CENT_PICOS) * CENT_PICOS;
        let rounding_fee = before_rounding
            .checked_sub(posted)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        accumulator = accumulator
            .checked_add(rounding_fee)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let rebate = accumulator.div_euclid(CENT_PICOS) * CENT_PICOS;
        accumulator = accumulator
            .checked_sub(rebate)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let net_fee = trade_fee
            .checked_add(rounding_fee)
            .and_then(|value| value.checked_sub(rebate))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        resolved.push(ResolvedFeeFill {
            trade_fee_picos: trade_fee,
            rounding_fee_picos: rounding_fee,
            rebate_picos: rebate,
            net_fee_picos: net_fee,
            posted_balance_change_picos: posted,
            accumulator_after_picos: accumulator,
        });
    }
    Ok(resolved)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactFillMoment {
    pub filled_centis: i64,
    pub probability_ppb: u64,
    /// Sum of `path_probability_ppb * path_value_picos` for this quantity.
    pub weighted_entry_notional_pico_ppb: i128,
    pub weighted_entry_fee_pico_ppb: i128,
    pub weighted_accumulator_pico_ppb: i128,
}

impl ExactFillMoment {
    pub fn conditional_entry_notional_picos(&self) -> Result<i128, EconomicsError> {
        conditional_value(self.weighted_entry_notional_pico_ppb, self.probability_ppb)
    }

    pub fn conditional_entry_fee_picos(&self) -> Result<i128, EconomicsError> {
        conditional_value(self.weighted_entry_fee_pico_ppb, self.probability_ppb)
    }

    pub fn conditional_accumulator_picos(&self) -> Result<i128, EconomicsError> {
        conditional_value(self.weighted_accumulator_pico_ppb, self.probability_ppb)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactFillDistribution {
    pub requested_centis: i64,
    pub limit_price_micros: i64,
    pub tif: EconomicTimeInForce,
    pub moments: Vec<ExactFillMoment>,
}

impl ExactFillDistribution {
    pub fn deterministic(
        requested_centis: i64,
        limit_price_micros: i64,
        tif: EconomicTimeInForce,
        positive_fill_probability_ppb: u64,
        entry_fee_picos: i128,
    ) -> Result<Self, EconomicsError> {
        if !(1..=MAX_QUANTITY_CENTIS).contains(&requested_centis)
            || !(1..1_000_000).contains(&limit_price_micros)
            || positive_fill_probability_ppb > PROBABILITY_SCALE
        {
            return Err(EconomicsError::InvalidDomain);
        }
        let notional = notional_picos_from_centis(requested_centis, limit_price_micros)?;
        let positive_probability = i128::from(positive_fill_probability_ppb);
        Ok(Self {
            requested_centis,
            limit_price_micros,
            tif,
            moments: vec![
                ExactFillMoment {
                    filled_centis: 0,
                    probability_ppb: PROBABILITY_SCALE - positive_fill_probability_ppb,
                    weighted_entry_notional_pico_ppb: 0,
                    weighted_entry_fee_pico_ppb: 0,
                    weighted_accumulator_pico_ppb: 0,
                },
                ExactFillMoment {
                    filled_centis: requested_centis,
                    probability_ppb: positive_fill_probability_ppb,
                    weighted_entry_notional_pico_ppb: notional
                        .checked_mul(positive_probability)
                        .ok_or(EconomicsError::ArithmeticOverflow)?,
                    weighted_entry_fee_pico_ppb: entry_fee_picos
                        .checked_mul(positive_probability)
                        .ok_or(EconomicsError::ArithmeticOverflow)?,
                    weighted_accumulator_pico_ppb: 0,
                },
            ],
        })
    }

    fn validate(&self) -> Result<(), EconomicsError> {
        if !(1..=MAX_QUANTITY_CENTIS).contains(&self.requested_centis)
            || !(1..1_000_000).contains(&self.limit_price_micros)
            || self.moments.is_empty()
            || self.moments.len() > usize::try_from(MAX_QUANTITY_CENTIS + 1).unwrap_or(usize::MAX)
        {
            return Err(EconomicsError::InvalidDomain);
        }
        let mut total = 0_u64;
        let mut quantities = BTreeSet::new();
        for moment in &self.moments {
            if !(0..=self.requested_centis).contains(&moment.filled_centis)
                || !quantities.insert(moment.filled_centis)
            {
                return Err(EconomicsError::InvalidDomain);
            }
            total = total
                .checked_add(moment.probability_ppb)
                .ok_or(EconomicsError::ArithmeticOverflow)?;
        }
        if total != PROBABILITY_SCALE || !quantities.contains(&0) {
            return Err(EconomicsError::InvalidDomain);
        }
        if self.tif == EconomicTimeInForce::Fok
            && quantities != BTreeSet::from([0, self.requested_centis])
        {
            return Err(EconomicsError::InvalidDomain);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FillPathState {
    raw_quantity_micros: i64,
    probability_ppb: u64,
    entry_notional_picos: i128,
    entry_fee_picos: i128,
    accumulator_picos: i128,
}

#[derive(Debug, Clone, Copy)]
struct ConsumedBand<'a> {
    band: &'a EconomicBookBand,
    quantity_micros: i64,
    survival_ppb: u64,
}

pub fn fill_distribution_for_action(
    bands: &[EconomicBookBand],
    requested_centis: i64,
    delta_ns: u64,
    tif: EconomicTimeInForce,
    action: TradeAction,
    limit_price_micros: i64,
    schedule: FeeSchedule,
    initial_accumulator_picos: i128,
) -> Result<ExactFillDistribution, EconomicsError> {
    validate_bands(bands)?;
    if !(1..=MAX_QUANTITY_CENTIS).contains(&requested_centis)
        || !(1..1_000_000).contains(&limit_price_micros)
        || !(0..CENT_PICOS).contains(&initial_accumulator_picos)
    {
        return Err(EconomicsError::InvalidDomain);
    }
    let consumed = consumed_bands(
        bands,
        requested_centis,
        delta_ns,
        action,
        limit_price_micros,
    )?;
    let requested_micros = requested_centis
        .checked_mul(QUANTITY_MICROS_PER_CENTI)
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let available = consumed.iter().try_fold(0_i64, |total, row| {
        total
            .checked_add(row.quantity_micros)
            .ok_or(EconomicsError::ArithmeticOverflow)
    })?;
    let moments = match tif {
        EconomicTimeInForce::Fok => fok_moments(
            &consumed,
            requested_centis,
            requested_micros,
            available,
            action,
            schedule,
            initial_accumulator_picos,
        )?,
        EconomicTimeInForce::Ioc => ioc_moments(
            &consumed,
            requested_centis,
            action,
            schedule,
            initial_accumulator_picos,
        )?,
    };
    let distribution = ExactFillDistribution {
        requested_centis,
        limit_price_micros,
        tif,
        moments,
    };
    distribution.validate()?;
    Ok(distribution)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatchUpQuantityTerms {
    pub future_bid_micros: i64,
    pub uncertainty_per_contract_micros: i64,
    /// Signed fee components may be negative only when they are a resolver
    /// rebate.  Non-fee costs below are always nonnegative.
    pub future_exit_fee_picos: i128,
    pub additional_entry_fee_picos: i128,
    pub unseen_slippage_picos: i128,
    pub arrival_cost_picos: i128,
    pub margin_picos: i128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExactExpectedValue {
    /// Picodollars multiplied by two independent ppb scales.
    raw_pico_ppb_squared: i128,
}

impl ExactExpectedValue {
    pub const ZERO: Self = Self {
        raw_pico_ppb_squared: 0,
    };

    #[must_use]
    pub const fn raw(self) -> i128 {
        self.raw_pico_ppb_squared
    }

    pub fn rounded_picos(self) -> Result<i128, EconomicsError> {
        round_ratio_i128(self.raw_pico_ppb_squared, EXPECTED_SCALE)
    }

    #[must_use]
    pub const fn is_strictly_positive(self) -> bool {
        self.raw_pico_ppb_squared > ECONOMIC_EPSILON_PICOS * EXPECTED_SCALE
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactEconomicCandidate {
    pub candidate_id: String,
    pub lifecycle: EconomicLifecycle,
    pub side: Side,
    pub requested_centis: i64,
    pub tif: EconomicTimeInForce,
    pub horizon_ns: u64,
    pub expected: ExactExpectedValue,
}

pub fn evaluate_catchup_candidate(
    candidate_id: impl Into<String>,
    side: Side,
    horizon_ns: u64,
    fills: &ExactFillDistribution,
    terms_by_filled_centis: &BTreeMap<i64, CatchUpQuantityTerms>,
    fixed_remainder_cost_picos: i128,
    ambiguity_cost_picos: i128,
) -> Result<ExactEconomicCandidate, EconomicsError> {
    fills.validate()?;
    if horizon_ns == 0 || fixed_remainder_cost_picos < 0 || ambiguity_cost_picos < 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let mut expected_pico_ppb = 0_i128;
    for moment in &fills.moments {
        if moment.filled_centis == 0 || moment.probability_ppb == 0 {
            continue;
        }
        let terms = terms_by_filled_centis
            .get(&moment.filled_centis)
            .ok_or(EconomicsError::MissingQuantityTerm)?;
        validate_catchup_terms(*terms)?;
        let probability = i128::from(moment.probability_ppb);
        let future_notional =
            notional_picos_from_centis(moment.filled_centis, terms.future_bid_micros)?;
        let uncertainty = per_contract_micros_to_total_picos(
            moment.filled_centis,
            terms.uncertainty_per_contract_micros,
        )?;
        let branch_non_entry = future_notional
            .checked_sub(uncertainty)
            .and_then(|value| value.checked_sub(terms.future_exit_fee_picos))
            .and_then(|value| value.checked_sub(terms.additional_entry_fee_picos))
            .and_then(|value| value.checked_sub(terms.unseen_slippage_picos))
            .and_then(|value| value.checked_sub(terms.arrival_cost_picos))
            .and_then(|value| value.checked_sub(terms.margin_picos))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let weighted_branch = branch_non_entry
            .checked_mul(probability)
            .and_then(|value| value.checked_sub(moment.weighted_entry_notional_pico_ppb))
            .and_then(|value| value.checked_sub(moment.weighted_entry_fee_pico_ppb))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        expected_pico_ppb = expected_pico_ppb
            .checked_add(weighted_branch)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
    }
    let fixed = fixed_remainder_cost_picos
        .checked_add(ambiguity_cost_picos)
        .and_then(|value| value.checked_mul(i128::from(PROBABILITY_SCALE)))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    expected_pico_ppb = expected_pico_ppb
        .checked_sub(fixed)
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let raw = expected_pico_ppb
        .checked_mul(i128::from(PROBABILITY_SCALE))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    Ok(ExactEconomicCandidate {
        candidate_id: candidate_id.into(),
        lifecycle: EconomicLifecycle::CatchUp,
        side,
        requested_centis: fills.requested_centis,
        tif: fills.tif,
        horizon_ns,
        expected: ExactExpectedValue {
            raw_pico_ppb_squared: raw,
        },
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettlementOutcome {
    pub value_micros: i64,
    pub probability_ppb: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleTerms {
    pub payout_micros: i64,
    pub uncertainty_probability_ppb: u64,
    pub outcomes: Vec<SettlementOutcome>,
    pub additional_entry_fee_picos: i128,
    pub margin_picos_by_filled_centis: BTreeMap<i64, i128>,
}

pub fn evaluate_settle_candidate(
    candidate_id: impl Into<String>,
    side: Side,
    horizon_ns: u64,
    fills: &ExactFillDistribution,
    terms: &SettleTerms,
    fixed_remainder_cost_picos: i128,
    ambiguity_cost_picos: i128,
) -> Result<ExactEconomicCandidate, EconomicsError> {
    fills.validate()?;
    validate_settle_terms(terms)?;
    if horizon_ns == 0 || fixed_remainder_cost_picos < 0 || ambiguity_cost_picos < 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let mut raw = 0_i128;
    for moment in &fills.moments {
        if moment.filled_centis == 0 || moment.probability_ppb == 0 {
            continue;
        }
        let fill_probability = i128::from(moment.probability_ppb);
        let margin = *terms
            .margin_picos_by_filled_centis
            .get(&moment.filled_centis)
            .unwrap_or(&0);
        if margin < 0 {
            return Err(EconomicsError::InvalidDomain);
        }
        let entry_debits = moment
            .weighted_entry_notional_pico_ppb
            .checked_add(moment.weighted_entry_fee_pico_ppb)
            .and_then(|value| {
                terms
                    .additional_entry_fee_picos
                    .checked_add(margin)
                    .and_then(|fixed| fixed.checked_mul(fill_probability))
                    .and_then(|fixed| value.checked_add(fixed))
            })
            .and_then(|value| value.checked_mul(i128::from(PROBABILITY_SCALE)))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let payout_total = notional_picos_from_centis(moment.filled_centis, terms.payout_micros)?;
        let uncertainty = payout_total
            .checked_mul(i128::from(terms.uncertainty_probability_ppb))
            .and_then(|value| value.checked_mul(fill_probability))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let mut settlement_credit = 0_i128;
        for outcome in &terms.outcomes {
            let posting = resolve_settlement_posting(moment.filled_centis, outcome.value_micros)?;
            let combined_probability = fill_probability
                .checked_mul(i128::from(outcome.probability_ppb))
                .ok_or(EconomicsError::ArithmeticOverflow)?;
            let net_payout = posting
                .raw_payout_picos
                .checked_sub(posting.settlement_cost_picos)
                .ok_or(EconomicsError::ArithmeticOverflow)?;
            settlement_credit = settlement_credit
                .checked_add(
                    net_payout
                        .checked_mul(combined_probability)
                        .ok_or(EconomicsError::ArithmeticOverflow)?,
                )
                .ok_or(EconomicsError::ArithmeticOverflow)?;
        }
        raw = raw
            .checked_add(settlement_credit)
            .and_then(|value| value.checked_sub(entry_debits))
            .and_then(|value| value.checked_sub(uncertainty))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
    }
    let fixed = fixed_remainder_cost_picos
        .checked_add(ambiguity_cost_picos)
        .and_then(|value| value.checked_mul(EXPECTED_SCALE))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    raw = raw
        .checked_sub(fixed)
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    Ok(ExactEconomicCandidate {
        candidate_id: candidate_id.into(),
        lifecycle: EconomicLifecycle::Settle,
        side,
        requested_centis: fills.requested_centis,
        tif: fills.tif,
        horizon_ns,
        expected: ExactExpectedValue {
            raw_pico_ppb_squared: raw,
        },
    })
}

pub fn select_best_candidate(
    candidates: &[ExactEconomicCandidate],
) -> Option<&ExactEconomicCandidate> {
    let epsilon = ECONOMIC_EPSILON_PICOS * EXPECTED_SCALE;
    let mut selected: Option<&ExactEconomicCandidate> = None;
    for candidate in candidates {
        if candidate.candidate_id.is_empty()
            || !(1..=MAX_QUANTITY_CENTIS).contains(&candidate.requested_centis)
            || candidate.horizon_ns == 0
        {
            continue;
        }
        selected = match selected {
            None => Some(candidate),
            Some(current) => {
                let delta = candidate.expected.raw() - current.expected.raw();
                if delta > epsilon
                    || (delta.abs() <= epsilon
                        && candidate_tie_key(candidate) < candidate_tie_key(current))
                {
                    Some(candidate)
                } else {
                    Some(current)
                }
            }
        };
    }
    selected.filter(|candidate| candidate.expected.is_strictly_positive())
}

fn candidate_tie_key(
    candidate: &ExactEconomicCandidate,
) -> (i64, EconomicTimeInForce, u8, EconomicLifecycle, u64, &str) {
    let side = match candidate.side {
        Side::Yes => 0,
        Side::No => 1,
    };
    (
        candidate.requested_centis.abs(),
        candidate.tif,
        side,
        candidate.lifecycle,
        candidate.horizon_ns,
        candidate.candidate_id.as_str(),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettlementPosting {
    pub raw_payout_picos: i128,
    pub posted_payout_picos: i128,
    pub settlement_cost_picos: i128,
}

pub fn resolve_settlement_posting(
    quantity_centis: i64,
    settlement_value_micros: i64,
) -> Result<SettlementPosting, EconomicsError> {
    if quantity_centis < 0 || settlement_value_micros < 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let raw = notional_picos_from_centis(quantity_centis, settlement_value_micros)?;
    let posted = raw.div_euclid(CENT_PICOS) * CENT_PICOS;
    Ok(SettlementPosting {
        raw_payout_picos: raw,
        posted_payout_picos: posted,
        settlement_cost_picos: raw - posted,
    })
}

pub fn normalized_hold_value_picos(
    quantity_centis: i64,
    current_liquidation_bid_micros: i64,
    predicted_bid_micros: i64,
    uncertainty_per_contract_micros: i64,
    current_exit_fee_picos: i128,
    future_exit_fee_picos: i128,
) -> Result<i128, EconomicsError> {
    if quantity_centis < 0
        || !(0..=1_000_000).contains(&current_liquidation_bid_micros)
        || !(0..=1_000_000).contains(&predicted_bid_micros)
        || uncertainty_per_contract_micros < 0
    {
        return Err(EconomicsError::InvalidDomain);
    }
    let per_contract = predicted_bid_micros
        .checked_sub(current_liquidation_bid_micros)
        .and_then(|value| value.checked_sub(uncertainty_per_contract_micros))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    per_contract_micros_to_total_picos(quantity_centis, per_contract)?
        .checked_add(current_exit_fee_picos)
        .and_then(|value| value.checked_sub(future_exit_fee_picos))
        .ok_or(EconomicsError::ArithmeticOverflow)
}

pub fn quantity_grid(visible_depth_micros: i64) -> Result<Vec<i64>, EconomicsError> {
    if visible_depth_micros < 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let count = (visible_depth_micros / QUANTITY_MICROS_PER_CENTI).min(MAX_QUANTITY_CENTIS);
    Ok((1..=count).collect())
}

pub fn floor_legal_quantity_centis(raw_quantity_micros: i64) -> Result<i64, EconomicsError> {
    if raw_quantity_micros < 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    Ok((raw_quantity_micros / QUANTITY_MICROS_PER_CENTI).min(MAX_QUANTITY_CENTIS))
}

pub fn executable_average_price_micros(
    bands: &[EconomicBookBand],
    requested_centis: i64,
    action: TradeAction,
) -> Result<(i64, i64), EconomicsError> {
    validate_bands(bands)?;
    if !(1..=MAX_QUANTITY_CENTIS).contains(&requested_centis) {
        return Err(EconomicsError::InvalidDomain);
    }
    let mut ordered: Vec<&EconomicBookBand> = bands.iter().collect();
    order_bands(&mut ordered, action);
    let mut remaining = requested_centis
        .checked_mul(QUANTITY_MICROS_PER_CENTI)
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let mut notional = 0_i128;
    let mut marginal = None;
    for band in ordered {
        if remaining == 0 {
            break;
        }
        let take = remaining.min(band.quantity_micros);
        if take > 0 {
            notional = notional
                .checked_add(
                    i128::from(take)
                        .checked_mul(i128::from(band.price_micros))
                        .ok_or(EconomicsError::ArithmeticOverflow)?,
                )
                .ok_or(EconomicsError::ArithmeticOverflow)?;
            marginal = Some(band.price_micros);
            remaining -= take;
        }
    }
    if remaining > 0 {
        return Err(EconomicsError::InsufficientDepth);
    }
    let requested_micros = i128::from(requested_centis)
        .checked_mul(i128::from(QUANTITY_MICROS_PER_CENTI))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let average = round_ratio_i128(notional, requested_micros)?;
    Ok((
        i64::try_from(average).map_err(|_| EconomicsError::ArithmeticOverflow)?,
        marginal.ok_or(EconomicsError::InsufficientDepth)?,
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractEquality {
    YesOnEqual,
    YesStrictlyAbove,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractRoundRule {
    HalfEven,
    HalfUp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SettlementSampleSlot {
    pub provisional_micros: Option<i64>,
    pub official_micros: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExactSettlementBoundary {
    /// Numerator in doubled underlying micro-units.
    pub numerator_half_micros: i128,
    pub remaining_samples: u32,
    pub inclusive: bool,
}

impl ExactSettlementBoundary {
    pub fn compare_sample_micros(self, sample_micros: i64) -> Ordering {
        let left = i128::from(sample_micros) * 2 * i128::from(self.remaining_samples);
        left.cmp(&self.numerator_half_micros)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactSettlementGeometry {
    sample_count: u32,
    quantum_micros: i64,
    equality: ContractEquality,
    round_rule: ContractRoundRule,
    strike_micros: i64,
    closing_slots: Vec<SettlementSampleSlot>,
}

impl ExactSettlementGeometry {
    pub fn new(
        opening_official_micros: &[i64],
        closing_slots: Vec<SettlementSampleSlot>,
        decimals: u32,
        equality: ContractEquality,
        round_rule: ContractRoundRule,
    ) -> Result<Self, EconomicsError> {
        if opening_official_micros.is_empty()
            || opening_official_micros.len() != closing_slots.len()
            || decimals > 6
            || opening_official_micros.iter().any(|value| *value < 0)
            || closing_slots.iter().any(|slot| {
                slot.official_micros.is_some_and(|value| value < 0)
                    || slot.provisional_micros.is_some_and(|value| value < 0)
            })
        {
            return Err(EconomicsError::InvalidDomain);
        }
        let sample_count = u32::try_from(opening_official_micros.len())
            .map_err(|_| EconomicsError::CapacityExceeded)?;
        let quantum_micros = 10_i64.pow(6 - decimals);
        let opening_sum = opening_official_micros
            .iter()
            .try_fold(0_i128, |sum, value| {
                sum.checked_add(i128::from(*value))
                    .ok_or(EconomicsError::ArithmeticOverflow)
            })?;
        let strike = round_rational_to_quantum(
            opening_sum,
            i128::from(sample_count),
            quantum_micros,
            round_rule,
        )?;
        Ok(Self {
            sample_count,
            quantum_micros,
            equality,
            round_rule,
            strike_micros: strike,
            closing_slots,
        })
    }

    #[must_use]
    pub const fn strike_micros(&self) -> i64 {
        self.strike_micros
    }

    #[must_use]
    pub fn official_count(&self) -> usize {
        self.closing_slots
            .iter()
            .filter(|slot| slot.official_micros.is_some())
            .count()
    }

    pub fn remaining_boundary(&self) -> Result<ExactSettlementBoundary, EconomicsError> {
        let official_count = self.official_count();
        if official_count >= self.closing_slots.len() {
            return Err(EconomicsError::InvalidDomain);
        }
        let remaining_samples = self
            .sample_count
            .checked_sub(
                u32::try_from(official_count).map_err(|_| EconomicsError::CapacityExceeded)?,
            )
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let official_sum = self.closing_slots.iter().try_fold(0_i128, |sum, slot| {
            slot.official_micros.map_or(Ok(sum), |value| {
                sum.checked_add(i128::from(value))
                    .ok_or(EconomicsError::ArithmeticOverflow)
            })
        })?;
        let strike_x2 = i128::from(self.strike_micros) * 2;
        let theta_x2 = match self.equality {
            ContractEquality::YesOnEqual => strike_x2 - i128::from(self.quantum_micros),
            ContractEquality::YesStrictlyAbove => strike_x2 + i128::from(self.quantum_micros),
        };
        let numerator = i128::from(self.sample_count)
            .checked_mul(theta_x2)
            .and_then(|value| value.checked_sub(official_sum * 2))
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        let rounded_at_theta =
            round_rational_to_quantum(theta_x2, 2, self.quantum_micros, self.round_rule)?;
        let inclusive = match self.equality {
            ContractEquality::YesOnEqual => rounded_at_theta >= self.strike_micros,
            ContractEquality::YesStrictlyAbove => rounded_at_theta > self.strike_micros,
        };
        Ok(ExactSettlementBoundary {
            numerator_half_micros: numerator,
            remaining_samples,
            inclusive,
        })
    }

    pub fn resolves_yes(&self) -> Result<bool, EconomicsError> {
        if self
            .closing_slots
            .iter()
            .any(|slot| slot.official_micros.is_none())
        {
            return Err(EconomicsError::InvalidDomain);
        }
        let sum = self.closing_slots.iter().try_fold(0_i128, |sum, slot| {
            sum.checked_add(i128::from(slot.official_micros.unwrap_or_default()))
                .ok_or(EconomicsError::ArithmeticOverflow)
        })?;
        let rounded = round_rational_to_quantum(
            sum,
            i128::from(self.sample_count),
            self.quantum_micros,
            self.round_rule,
        )?;
        Ok(match self.equality {
            ContractEquality::YesOnEqual => rounded >= self.strike_micros,
            ContractEquality::YesStrictlyAbove => rounded > self.strike_micros,
        })
    }
}

fn validate_fill(fill: ExactFeeFill) -> Result<(), EconomicsError> {
    if !(1..1_000_000).contains(&fill.price_micros)
        || fill.quantity_micros <= 0
        || fill.raw_trade_fee_picos.is_some_and(|fee| fee < 0)
    {
        return Err(EconomicsError::InvalidDomain);
    }
    Ok(())
}

fn official_trade_fee_picos(
    fill: ExactFeeFill,
    schedule: FeeSchedule,
) -> Result<i128, EconomicsError> {
    let quantity =
        u128::try_from(fill.quantity_micros).map_err(|_| EconomicsError::InvalidDomain)?;
    let price = u128::try_from(fill.price_micros).map_err(|_| EconomicsError::InvalidDomain)?;
    let complement = 1_000_000_u128
        .checked_sub(price)
        .ok_or(EconomicsError::InvalidDomain)?;
    let numerator = quantity
        .checked_mul(price)
        .and_then(|value| value.checked_mul(complement))
        .and_then(|value| value.checked_mul(schedule.taker_rate_bps))
        .and_then(|value| value.checked_mul(schedule.multiplier_micros))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    // q, p, (1-p), and multiplier each carry six decimals.  Dividing a
    // dollar fee by the $0.0001 posting quantum removes four decimal powers.
    let quanta_denominator = 1_000_000_u128.pow(4);
    let quanta = ceil_ratio_u128(numerator, quanta_denominator)?;
    let picos = quanta
        .checked_mul(
            u128::try_from(FEE_QUANTUM_PICOS).map_err(|_| EconomicsError::ArithmeticOverflow)?,
        )
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    i128::try_from(picos).map_err(|_| EconomicsError::ArithmeticOverflow)
}

fn validate_bands(bands: &[EconomicBookBand]) -> Result<(), EconomicsError> {
    if bands.is_empty() || bands.len() > MAX_BOOK_BANDS {
        return Err(EconomicsError::CapacityExceeded);
    }
    let mut ids = BTreeSet::new();
    for band in bands {
        if band.band_id.is_empty()
            || !ids.insert(band.band_id.as_str())
            || !(1..1_000_000).contains(&band.price_micros)
            || band.quantity_micros <= 0
        {
            return Err(EconomicsError::InvalidDomain);
        }
        band.depletion.survival_ppb(0)?;
    }
    Ok(())
}

fn order_bands(bands: &mut [&EconomicBookBand], action: TradeAction) {
    bands.sort_by(|left, right| {
        let price = match action {
            TradeAction::Acquire => left.price_micros.cmp(&right.price_micros),
            TradeAction::Reduce => right.price_micros.cmp(&left.price_micros),
        };
        price.then_with(|| left.band_id.cmp(&right.band_id))
    });
}

fn consumed_bands(
    bands: &[EconomicBookBand],
    requested_centis: i64,
    delta_ns: u64,
    action: TradeAction,
    limit_price_micros: i64,
) -> Result<Vec<ConsumedBand<'_>>, EconomicsError> {
    let mut eligible: Vec<&EconomicBookBand> = bands
        .iter()
        .filter(|band| match action {
            TradeAction::Acquire => band.price_micros <= limit_price_micros,
            TradeAction::Reduce => band.price_micros >= limit_price_micros,
        })
        .collect();
    order_bands(&mut eligible, action);
    let mut remaining = requested_centis
        .checked_mul(QUANTITY_MICROS_PER_CENTI)
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let mut consumed = Vec::with_capacity(eligible.len());
    for band in eligible {
        if remaining == 0 {
            break;
        }
        let quantity_micros = remaining.min(band.quantity_micros);
        consumed.push(ConsumedBand {
            band,
            quantity_micros,
            survival_ppb: band.depletion.survival_ppb(delta_ns)?,
        });
        remaining -= quantity_micros;
    }
    Ok(consumed)
}

fn fok_moments(
    consumed: &[ConsumedBand<'_>],
    requested_centis: i64,
    requested_micros: i64,
    available_micros: i64,
    action: TradeAction,
    schedule: FeeSchedule,
    initial_accumulator_picos: i128,
) -> Result<Vec<ExactFillMoment>, EconomicsError> {
    if available_micros < requested_micros {
        return Ok(vec![
            ExactFillMoment {
                filled_centis: 0,
                probability_ppb: PROBABILITY_SCALE,
                weighted_entry_notional_pico_ppb: 0,
                weighted_entry_fee_pico_ppb: 0,
                weighted_accumulator_pico_ppb: initial_accumulator_picos
                    * i128::from(PROBABILITY_SCALE),
            },
            ExactFillMoment {
                filled_centis: requested_centis,
                probability_ppb: 0,
                weighted_entry_notional_pico_ppb: 0,
                weighted_entry_fee_pico_ppb: 0,
                weighted_accumulator_pico_ppb: 0,
            },
        ]);
    }
    let mut probability = PROBABILITY_SCALE;
    let mut fills = Vec::with_capacity(consumed.len());
    let mut notional = 0_i128;
    for row in consumed {
        probability = multiply_probability(probability, row.survival_ppb)?;
        fills.push(ExactFeeFill {
            price_micros: row.band.price_micros,
            quantity_micros: row.quantity_micros,
            action,
            raw_trade_fee_picos: None,
        });
        notional = notional
            .checked_add(
                i128::from(row.quantity_micros)
                    .checked_mul(i128::from(row.band.price_micros))
                    .ok_or(EconomicsError::ArithmeticOverflow)?,
            )
            .ok_or(EconomicsError::ArithmeticOverflow)?;
    }
    let resolved = resolve_fee_fills(&fills, schedule, initial_accumulator_picos)?;
    let fee = resolved.iter().try_fold(0_i128, |sum, row| {
        sum.checked_add(row.net_fee_picos)
            .ok_or(EconomicsError::ArithmeticOverflow)
    })?;
    let accumulator = resolved
        .last()
        .map_or(initial_accumulator_picos, |row| row.accumulator_after_picos);
    let probability_i128 = i128::from(probability);
    Ok(vec![
        ExactFillMoment {
            filled_centis: 0,
            probability_ppb: PROBABILITY_SCALE - probability,
            weighted_entry_notional_pico_ppb: 0,
            weighted_entry_fee_pico_ppb: 0,
            weighted_accumulator_pico_ppb: initial_accumulator_picos
                * i128::from(PROBABILITY_SCALE - probability),
        },
        ExactFillMoment {
            filled_centis: requested_centis,
            probability_ppb: probability,
            weighted_entry_notional_pico_ppb: notional
                .checked_mul(probability_i128)
                .ok_or(EconomicsError::ArithmeticOverflow)?,
            weighted_entry_fee_pico_ppb: fee
                .checked_mul(probability_i128)
                .ok_or(EconomicsError::ArithmeticOverflow)?,
            weighted_accumulator_pico_ppb: accumulator
                .checked_mul(probability_i128)
                .ok_or(EconomicsError::ArithmeticOverflow)?,
        },
    ])
}

fn ioc_moments(
    consumed: &[ConsumedBand<'_>],
    requested_centis: i64,
    action: TradeAction,
    schedule: FeeSchedule,
    initial_accumulator_picos: i128,
) -> Result<Vec<ExactFillMoment>, EconomicsError> {
    let mut states = vec![FillPathState {
        raw_quantity_micros: 0,
        probability_ppb: PROBABILITY_SCALE,
        entry_notional_picos: 0,
        entry_fee_picos: 0,
        accumulator_picos: initial_accumulator_picos,
    }];
    for row in consumed {
        let required = states
            .len()
            .checked_mul(2)
            .ok_or(EconomicsError::CapacityExceeded)?;
        if required > MAX_FILL_PATH_STATES {
            return Err(EconomicsError::CapacityExceeded);
        }
        let mut next = Vec::with_capacity(required);
        for state in states {
            let survived = multiply_probability(state.probability_ppb, row.survival_ppb)?;
            let failed = state.probability_ppb - survived;
            if failed > 0 {
                next.push(FillPathState {
                    probability_ppb: failed,
                    ..state
                });
            }
            if survived > 0 {
                let resolved = resolve_fee_fills(
                    &[ExactFeeFill {
                        price_micros: row.band.price_micros,
                        quantity_micros: row.quantity_micros,
                        action,
                        raw_trade_fee_picos: None,
                    }],
                    schedule,
                    state.accumulator_picos,
                )?[0];
                let notional = i128::from(row.quantity_micros)
                    .checked_mul(i128::from(row.band.price_micros))
                    .ok_or(EconomicsError::ArithmeticOverflow)?;
                next.push(FillPathState {
                    raw_quantity_micros: state
                        .raw_quantity_micros
                        .checked_add(row.quantity_micros)
                        .ok_or(EconomicsError::ArithmeticOverflow)?,
                    probability_ppb: survived,
                    entry_notional_picos: state
                        .entry_notional_picos
                        .checked_add(notional)
                        .ok_or(EconomicsError::ArithmeticOverflow)?,
                    entry_fee_picos: state
                        .entry_fee_picos
                        .checked_add(resolved.net_fee_picos)
                        .ok_or(EconomicsError::ArithmeticOverflow)?,
                    accumulator_picos: resolved.accumulator_after_picos,
                });
            }
        }
        states = next;
    }
    let mut grouped: BTreeMap<i64, ExactFillMoment> = BTreeMap::new();
    for state in states {
        let filled_centis =
            floor_legal_quantity_centis(state.raw_quantity_micros)?.min(requested_centis);
        let adjusted_notional = if filled_centis == 0 {
            0
        } else {
            let filled_micros = i128::from(filled_centis)
                .checked_mul(i128::from(QUANTITY_MICROS_PER_CENTI))
                .ok_or(EconomicsError::ArithmeticOverflow)?;
            round_ratio_i128(
                state
                    .entry_notional_picos
                    .checked_mul(filled_micros)
                    .ok_or(EconomicsError::ArithmeticOverflow)?,
                i128::from(state.raw_quantity_micros),
            )?
        };
        let probability = i128::from(state.probability_ppb);
        let row = grouped.entry(filled_centis).or_insert(ExactFillMoment {
            filled_centis,
            probability_ppb: 0,
            weighted_entry_notional_pico_ppb: 0,
            weighted_entry_fee_pico_ppb: 0,
            weighted_accumulator_pico_ppb: 0,
        });
        row.probability_ppb = row
            .probability_ppb
            .checked_add(state.probability_ppb)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        row.weighted_entry_notional_pico_ppb = row
            .weighted_entry_notional_pico_ppb
            .checked_add(
                adjusted_notional
                    .checked_mul(probability)
                    .ok_or(EconomicsError::ArithmeticOverflow)?,
            )
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        row.weighted_entry_fee_pico_ppb = row
            .weighted_entry_fee_pico_ppb
            .checked_add(
                state
                    .entry_fee_picos
                    .checked_mul(probability)
                    .ok_or(EconomicsError::ArithmeticOverflow)?,
            )
            .ok_or(EconomicsError::ArithmeticOverflow)?;
        row.weighted_accumulator_pico_ppb = row
            .weighted_accumulator_pico_ppb
            .checked_add(
                state
                    .accumulator_picos
                    .checked_mul(probability)
                    .ok_or(EconomicsError::ArithmeticOverflow)?,
            )
            .ok_or(EconomicsError::ArithmeticOverflow)?;
    }
    grouped.entry(0).or_insert(ExactFillMoment {
        filled_centis: 0,
        probability_ppb: 0,
        weighted_entry_notional_pico_ppb: 0,
        weighted_entry_fee_pico_ppb: 0,
        weighted_accumulator_pico_ppb: 0,
    });
    Ok(grouped.into_values().collect())
}

fn validate_catchup_terms(terms: CatchUpQuantityTerms) -> Result<(), EconomicsError> {
    if !(0..=1_000_000).contains(&terms.future_bid_micros)
        || !(0..=1_000_000).contains(&terms.uncertainty_per_contract_micros)
        || terms.unseen_slippage_picos < 0
        || terms.arrival_cost_picos < 0
        || terms.margin_picos < 0
    {
        return Err(EconomicsError::InvalidDomain);
    }
    Ok(())
}

fn validate_settle_terms(terms: &SettleTerms) -> Result<(), EconomicsError> {
    if terms.payout_micros <= 0
        || terms.uncertainty_probability_ppb > PROBABILITY_SCALE
        || terms.outcomes.is_empty()
        || terms.outcomes.len() > MAX_FILL_PATH_STATES
    {
        return Err(EconomicsError::InvalidDomain);
    }
    let mut total = 0_u64;
    let mut values = BTreeSet::new();
    for outcome in &terms.outcomes {
        if !(0..=terms.payout_micros).contains(&outcome.value_micros)
            || !values.insert(outcome.value_micros)
        {
            return Err(EconomicsError::InvalidDomain);
        }
        total = total
            .checked_add(outcome.probability_ppb)
            .ok_or(EconomicsError::ArithmeticOverflow)?;
    }
    if total != PROBABILITY_SCALE {
        return Err(EconomicsError::InvalidDomain);
    }
    Ok(())
}

fn notional_picos_from_centis(
    quantity_centis: i64,
    price_micros: i64,
) -> Result<i128, EconomicsError> {
    if quantity_centis < 0 || price_micros < 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    i128::from(quantity_centis)
        .checked_mul(i128::from(price_micros))
        .and_then(|value| value.checked_mul(10_000))
        .ok_or(EconomicsError::ArithmeticOverflow)
}

fn per_contract_micros_to_total_picos(
    quantity_centis: i64,
    value_micros: i64,
) -> Result<i128, EconomicsError> {
    i128::from(quantity_centis)
        .checked_mul(i128::from(value_micros))
        .and_then(|value| value.checked_mul(10_000))
        .ok_or(EconomicsError::ArithmeticOverflow)
}

fn conditional_value(weighted: i128, probability: u64) -> Result<i128, EconomicsError> {
    if probability == 0 {
        return Ok(0);
    }
    round_ratio_i128(weighted, i128::from(probability))
}

fn multiply_probability(left: u64, right: u64) -> Result<u64, EconomicsError> {
    if left > PROBABILITY_SCALE || right > PROBABILITY_SCALE {
        return Err(EconomicsError::InvalidDomain);
    }
    let numerator = u128::from(left)
        .checked_mul(u128::from(right))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let rounded = round_ratio_u128(numerator, u128::from(PROBABILITY_SCALE))?;
    u64::try_from(rounded).map_err(|_| EconomicsError::ArithmeticOverflow)
}

fn ceil_to_quantum(value: i128, quantum: i128) -> Result<i128, EconomicsError> {
    if value < 0 || quantum <= 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let quotient = value.div_euclid(quantum);
    let rounded = if value.rem_euclid(quantum) == 0 {
        quotient
    } else {
        quotient
            .checked_add(1)
            .ok_or(EconomicsError::ArithmeticOverflow)?
    };
    rounded
        .checked_mul(quantum)
        .ok_or(EconomicsError::ArithmeticOverflow)
}

fn ceil_ratio_u128(numerator: u128, denominator: u128) -> Result<u128, EconomicsError> {
    if denominator == 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let quotient = numerator / denominator;
    if numerator.is_multiple_of(denominator) {
        Ok(quotient)
    } else {
        quotient
            .checked_add(1)
            .ok_or(EconomicsError::ArithmeticOverflow)
    }
}

fn round_ratio_u128(numerator: u128, denominator: u128) -> Result<u128, EconomicsError> {
    if denominator == 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let quotient = numerator / denominator;
    let remainder = numerator % denominator;
    if remainder >= denominator - remainder {
        quotient
            .checked_add(1)
            .ok_or(EconomicsError::ArithmeticOverflow)
    } else {
        Ok(quotient)
    }
}

fn round_ratio_i128(numerator: i128, denominator: i128) -> Result<i128, EconomicsError> {
    if denominator <= 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let negative = numerator < 0;
    let magnitude = numerator.unsigned_abs();
    let rounded = round_ratio_u128(
        magnitude,
        u128::try_from(denominator).map_err(|_| EconomicsError::ArithmeticOverflow)?,
    )?;
    let signed = i128::try_from(rounded).map_err(|_| EconomicsError::ArithmeticOverflow)?;
    Ok(if negative { -signed } else { signed })
}

fn round_rational_to_quantum(
    numerator: i128,
    denominator: i128,
    quantum: i64,
    rule: ContractRoundRule,
) -> Result<i64, EconomicsError> {
    if numerator < 0 || denominator <= 0 || quantum <= 0 {
        return Err(EconomicsError::InvalidDomain);
    }
    let unit_denominator = denominator
        .checked_mul(i128::from(quantum))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let quotient = numerator.div_euclid(unit_denominator);
    let remainder = numerator.rem_euclid(unit_denominator);
    let doubled = remainder
        .checked_mul(2)
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let increment = match doubled.cmp(&unit_denominator) {
        Ordering::Less => false,
        Ordering::Greater => true,
        Ordering::Equal => match rule {
            ContractRoundRule::HalfUp => true,
            ContractRoundRule::HalfEven => quotient % 2 != 0,
        },
    };
    let rounded_units = quotient
        .checked_add(i128::from(increment))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    let raw = rounded_units
        .checked_mul(i128::from(quantum))
        .ok_or(EconomicsError::ArithmeticOverflow)?;
    i64::try_from(raw).map_err(|_| EconomicsError::ArithmeticOverflow)
}
