use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    account::{FeeAccumulatorBook, LiquidityRole, QuadraticFeeModel},
    domain::{ContractSide, OrderAction},
    intent_contract::TargetTransition,
    order_book::{ExecutableMarketState, ExecutablePath},
    target_engine::PublishedTarget,
};

use super::{
    portfolio::ExecutionPortfolio,
    rate::{RateBudget, RateError},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetSnapshot {
    pub market_ticker: String,
    pub market_generation: String,
    pub version: u64,
    pub supersedes_version: Option<u64>,
    pub owner_scale_id: String,
    pub owner_leg_id: String,
    pub signed_contracts: Decimal,
    pub urgency: Decimal,
    pub transition: TargetTransition,
    pub generated_monotonic_ns: u64,
    pub control_snapshot_deadline_ns: u64,
}

impl TargetSnapshot {
    pub fn from_published(market_ticker: impl Into<String>, target: &PublishedTarget) -> Self {
        Self {
            market_ticker: market_ticker.into(),
            market_generation: target.market_generation.clone(),
            version: target.version,
            supersedes_version: target.supersedes_version,
            owner_scale_id: target.active_owner.scale_id.clone(),
            owner_leg_id: target.active_owner.leg_id.clone(),
            signed_contracts: target.signed_contracts,
            urgency: target.urgency,
            transition: target.transition,
            generated_monotonic_ns: target.generated_monotonic_ns,
            control_snapshot_deadline_ns: target.control_snapshot_deadline_ns,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OverlapPolicy {
    Sequential,
    VerifiedOverlap { maximum_additional_gross: Decimal },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueEvidence {
    Unknown,
    Estimated,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MakerTakerInputs {
    pub queue_evidence: QueueEvidence,
    pub maker_fill_probability: Decimal,
    pub quote_survival_probability: Decimal,
    pub maker_adverse_selection: Decimal,
    pub taker_adverse_selection: Decimal,
    pub urgency_delay_loss: Decimal,
    pub remaining_leg_value: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionLimits {
    pub maximum_gross_contracts: Decimal,
    pub maximum_transition_debit: Decimal,
    pub maximum_quote_age_ns: u64,
    pub overlap: OverlapPolicy,
    pub write_tokens_per_message: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExpressionMode {
    Maker,
    Taker,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedLevel {
    pub price: Decimal,
    pub quantity: Decimal,
    pub gross_cash: Decimal,
    pub exact_fee: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedLeg {
    pub leg_key: String,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub quantity: Decimal,
    pub mode: ExpressionMode,
    pub limit_price: Decimal,
    pub reduce_only: bool,
    pub sequence_group: u32,
    pub levels: Vec<PlannedLevel>,
    pub gross_debit: Decimal,
    pub gross_proceeds: Decimal,
    pub exact_fees: Decimal,
    pub expected_net_leg_value: Decimal,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EconomicPlan {
    pub transition_id: String,
    pub target: TargetSnapshot,
    pub account_net_before: Decimal,
    pub projected_low_before: Decimal,
    pub projected_high_before: Decimal,
    pub gross_yes_before: Decimal,
    pub gross_no_before: Decimal,
    pub book_source_event_id: String,
    pub legs: Vec<PlannedLeg>,
    pub total_debit: Decimal,
    pub total_proceeds: Decimal,
    pub total_exact_fees: Decimal,
    pub overlap: OverlapPolicy,
    pub required_write_tokens: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PlanOutcome {
    Ready(Box<EconomicPlan>),
    DeferredByRate {
        target: TargetSnapshot,
        required_tokens: Decimal,
        available_tokens: Decimal,
    },
}

pub struct PlanRequest<'a> {
    pub target: TargetSnapshot,
    pub portfolio: &'a ExecutionPortfolio,
    pub market: &'a ExecutableMarketState,
    pub book_generation: &'a str,
    pub now_monotonic_ns: u64,
    pub fee_model: &'a QuadraticFeeModel,
    pub limits: &'a ExecutionLimits,
    pub expression: &'a MakerTakerInputs,
    pub rate_budget: &'a mut RateBudget,
}

pub fn plan_complete_transition(request: PlanRequest<'_>) -> Result<PlanOutcome, PlanError> {
    validate_request(&request)?;
    let projected = request.portfolio.projected_exposure_interval();
    if projected.low != projected.high {
        return Err(PlanError::ReconciliationRequired {
            low: projected.low,
            high: projected.high,
        });
    }
    let desired = request.target.signed_contracts;
    let gross_yes = request.portfolio.ledger.gross_yes;
    let gross_no = request.portfolio.ledger.gross_no;
    let mut specifications = Vec::new();
    if desired > Decimal::ZERO {
        push_if_positive(
            &mut specifications,
            ContractSide::No,
            OrderAction::Sell,
            gross_no,
            true,
            "close opposing NO inventory",
        );
        push_adjustment(
            &mut specifications,
            ContractSide::Yes,
            gross_yes,
            desired,
            "normalize YES inventory to signed target",
        );
    } else if desired < Decimal::ZERO {
        push_if_positive(
            &mut specifications,
            ContractSide::Yes,
            OrderAction::Sell,
            gross_yes,
            true,
            "close opposing YES inventory",
        );
        push_adjustment(
            &mut specifications,
            ContractSide::No,
            gross_no,
            -desired,
            "normalize NO inventory to signed target",
        );
    } else {
        push_if_positive(
            &mut specifications,
            ContractSide::Yes,
            OrderAction::Sell,
            gross_yes,
            true,
            "flatten authoritative YES inventory",
        );
        push_if_positive(
            &mut specifications,
            ContractSide::No,
            OrderAction::Sell,
            gross_no,
            true,
            "flatten authoritative NO inventory",
        );
    }

    let final_gross = desired.abs();
    if final_gross > request.limits.maximum_gross_contracts {
        return Err(PlanError::ExternalGrossLimit {
            requested: final_gross,
            limit: request.limits.maximum_gross_contracts,
        });
    }

    let mut fee_book = request.portfolio.fee_accumulators.clone();
    let mut legs = Vec::new();
    let mut missing = Vec::new();
    for (index, specification) in specifications.iter().enumerate() {
        match build_leg(&request, specification, index, &mut fee_book) {
            Ok(leg) => legs.push(leg),
            Err(error) => missing.push(format!("{}: {error}", specification.reason)),
        }
    }
    if !missing.is_empty() {
        return Err(PlanError::IncompletePlan { missing });
    }
    let total_debit = legs.iter().map(|leg| leg.gross_debit).sum();
    let total_proceeds = legs.iter().map(|leg| leg.gross_proceeds).sum();
    let total_exact_fees = legs.iter().map(|leg| leg.exact_fees).sum();
    if total_debit + total_exact_fees > request.limits.maximum_transition_debit {
        return Err(PlanError::ExternalDebitLimit {
            requested: total_debit + total_exact_fees,
            limit: request.limits.maximum_transition_debit,
        });
    }
    let required_write_tokens =
        Decimal::from(legs.len() as u64) * request.limits.write_tokens_per_message;
    if required_write_tokens > Decimal::ZERO {
        let available = request.rate_budget.write.available;
        match request
            .rate_budget
            .write
            .consume(required_write_tokens, request.now_monotonic_ns)
        {
            Err(RateError::Insufficient { .. }) => {
                return Ok(PlanOutcome::DeferredByRate {
                    target: request.target,
                    required_tokens: required_write_tokens,
                    available_tokens: available,
                })
            }
            Err(error) => return Err(error.into()),
            Ok(()) => {}
        }
    }
    Ok(PlanOutcome::Ready(Box::new(EconomicPlan {
        transition_id: format!(
            "{}:{}:{}",
            request.target.market_generation, request.target.version, request.target.owner_leg_id
        ),
        target: request.target,
        account_net_before: request.portfolio.ledger.net_directional,
        projected_low_before: projected.low,
        projected_high_before: projected.high,
        gross_yes_before: gross_yes,
        gross_no_before: gross_no,
        book_source_event_id: request.market.microstructure.source_event_id.clone(),
        legs,
        total_debit,
        total_proceeds,
        total_exact_fees,
        overlap: request.limits.overlap,
        required_write_tokens,
    })))
}

#[derive(Debug, Clone)]
struct LegSpecification {
    side: ContractSide,
    action: OrderAction,
    quantity: Decimal,
    reduce_only: bool,
    reason: &'static str,
}

fn push_if_positive(
    output: &mut Vec<LegSpecification>,
    side: ContractSide,
    action: OrderAction,
    quantity: Decimal,
    reduce_only: bool,
    reason: &'static str,
) {
    if quantity > Decimal::ZERO {
        output.push(LegSpecification {
            side,
            action,
            quantity,
            reduce_only,
            reason,
        });
    }
}

fn push_adjustment(
    output: &mut Vec<LegSpecification>,
    side: ContractSide,
    current: Decimal,
    desired: Decimal,
    reason: &'static str,
) {
    if desired > current {
        push_if_positive(
            output,
            side,
            OrderAction::Buy,
            desired - current,
            false,
            reason,
        );
    } else if current > desired {
        push_if_positive(
            output,
            side,
            OrderAction::Sell,
            current - desired,
            true,
            reason,
        );
    }
}

fn build_leg(
    request: &PlanRequest<'_>,
    specification: &LegSpecification,
    index: usize,
    fee_book: &mut FeeAccumulatorBook,
) -> Result<PlannedLeg, String> {
    let path = executable_path(specification.side, specification.action);
    let available = levels_without_own_liquidity(request.market, path);
    let mut remaining = specification.quantity;
    let mut walked = Vec::new();
    for (price, available_quantity) in available {
        if remaining.is_zero() {
            break;
        }
        let quantity = remaining.min(available_quantity);
        walked.push((price, quantity));
        remaining -= quantity;
    }
    if remaining > Decimal::ZERO {
        return Err(format!(
            "insufficient cumulative depth for {} contracts (missing {remaining})",
            specification.quantity
        ));
    }

    let maker_price = resting_price(request.market, specification.side, specification.action)
        .ok_or("resting-side price is unavailable")?;
    let maker_fee = request
        .fee_model
        .raw_trade_fee(maker_price, specification.quantity, LiquidityRole::Maker)
        .map_err(|error| error.to_string())?;
    let taker_fee = walked
        .iter()
        .map(|(price, quantity)| {
            request
                .fee_model
                .raw_trade_fee(*price, *quantity, LiquidityRole::Taker)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?
        .into_iter()
        .sum();
    let taker_average = walked
        .iter()
        .map(|(price, quantity)| *price * *quantity)
        .sum::<Decimal>()
        / specification.quantity;
    let maker_price_advantage = match specification.action {
        OrderAction::Buy => (taker_average - maker_price).max(Decimal::ZERO),
        OrderAction::Sell => (maker_price - taker_average).max(Decimal::ZERO),
    } * specification.quantity;
    let (mode, expected_net_leg_value) = choose_expression(
        request.expression,
        maker_fee,
        taker_fee,
        maker_price_advantage,
    )?;
    let order_key = format!(
        "{}:{}:{}",
        request.target.market_generation, request.target.version, index
    );
    let selected_levels = if mode == ExpressionMode::Maker {
        vec![(maker_price, specification.quantity)]
    } else {
        walked
    };
    let liquidity = if mode == ExpressionMode::Maker {
        LiquidityRole::Maker
    } else {
        LiquidityRole::Taker
    };
    let mut levels = Vec::new();
    let mut gross_debit = Decimal::ZERO;
    let mut gross_proceeds = Decimal::ZERO;
    let mut exact_fees = Decimal::ZERO;
    for (price, quantity) in selected_levels {
        let breakdown = fee_book
            .apply_fill(
                request.fee_model,
                &order_key,
                specification.action,
                price,
                quantity,
                liquidity,
            )
            .map_err(|error| error.to_string())?;
        let cash = price * quantity;
        match specification.action {
            OrderAction::Buy => gross_debit += cash,
            OrderAction::Sell => gross_proceeds += cash,
        }
        exact_fees += breakdown.net_fee;
        levels.push(PlannedLevel {
            price,
            quantity,
            gross_cash: cash,
            exact_fee: breakdown.net_fee,
        });
    }
    let limit_price = levels.last().map(|level| level.price).ok_or("empty plan")?;
    let sequence_group = match request.limits.overlap {
        OverlapPolicy::Sequential => index as u32,
        OverlapPolicy::VerifiedOverlap {
            maximum_additional_gross,
        } if maximum_additional_gross >= specification.quantity => 0,
        OverlapPolicy::VerifiedOverlap { .. } => index as u32,
    };
    Ok(PlannedLeg {
        leg_key: order_key,
        contract_side: specification.side,
        action: specification.action,
        quantity: specification.quantity,
        mode,
        limit_price,
        reduce_only: specification.reduce_only,
        sequence_group,
        levels,
        gross_debit,
        gross_proceeds,
        exact_fees,
        expected_net_leg_value,
        reason: specification.reason.to_owned(),
    })
}

fn choose_expression(
    inputs: &MakerTakerInputs,
    maker_fee: Decimal,
    taker_fee: Decimal,
    maker_price_advantage: Decimal,
) -> Result<(ExpressionMode, Decimal), String> {
    for value in [
        inputs.maker_fill_probability,
        inputs.quote_survival_probability,
    ] {
        if !(Decimal::ZERO..=Decimal::ONE).contains(&value) {
            return Err("probability input outside [0,1]".into());
        }
    }
    for value in [
        inputs.maker_adverse_selection,
        inputs.taker_adverse_selection,
        inputs.urgency_delay_loss,
        inputs.remaining_leg_value,
    ] {
        if value < Decimal::ZERO {
            return Err("maker/taker value input is negative".into());
        }
    }
    let maker = inputs.remaining_leg_value
        * inputs.maker_fill_probability
        * inputs.quote_survival_probability
        + maker_price_advantage
        - inputs.maker_adverse_selection
        - inputs.urgency_delay_loss
        - maker_fee;
    let taker = inputs.remaining_leg_value - inputs.taker_adverse_selection - taker_fee;
    match inputs.queue_evidence {
        QueueEvidence::Estimated if maker > Decimal::ZERO && maker >= taker => {
            Ok((ExpressionMode::Maker, maker))
        }
        _ if taker > Decimal::ZERO => Ok((ExpressionMode::Taker, taker)),
        _ => {
            Err("neither maker nor taker expression preserves positive remaining leg value".into())
        }
    }
}

fn resting_price(
    market: &ExecutableMarketState,
    side: ContractSide,
    action: OrderAction,
) -> Option<Decimal> {
    let liquidity = match side {
        ContractSide::Yes => &market.microstructure.yes,
        ContractSide::No => &market.microstructure.no,
    };
    match action {
        OrderAction::Buy => liquidity.best_bid,
        OrderAction::Sell => liquidity.best_ask,
    }
}

fn levels_without_own_liquidity(
    market: &ExecutableMarketState,
    path: ExecutablePath,
) -> Vec<(Decimal, Decimal)> {
    let side = path.contract_side();
    let action = path.action();
    market
        .curve(path)
        .levels
        .iter()
        .filter_map(|level| {
            let own_quantity = market
                .microstructure
                .own_orders
                .values()
                .filter(|order| {
                    order.contract_side == side
                        && order.action != action
                        && order.price == level.price
                })
                .map(|order| order.remaining_quantity)
                .sum::<Decimal>();
            let available = (level.available_quantity - own_quantity).max(Decimal::ZERO);
            (available > Decimal::ZERO).then_some((level.price, available))
        })
        .collect()
}

fn executable_path(side: ContractSide, action: OrderAction) -> ExecutablePath {
    match (side, action) {
        (ContractSide::Yes, OrderAction::Buy) => ExecutablePath::YesBuy,
        (ContractSide::Yes, OrderAction::Sell) => ExecutablePath::YesSell,
        (ContractSide::No, OrderAction::Buy) => ExecutablePath::NoBuy,
        (ContractSide::No, OrderAction::Sell) => ExecutablePath::NoSell,
    }
}

fn validate_request(request: &PlanRequest<'_>) -> Result<(), PlanError> {
    if request.target.market_generation != request.portfolio.market_generation
        || request.target.market_generation != request.book_generation
        || request.target.market_ticker != request.portfolio.ledger.market_ticker
        || request.target.market_ticker != request.market.market_ticker
    {
        return Err(PlanError::IdentityMismatch);
    }
    if request.now_monotonic_ns > request.target.control_snapshot_deadline_ns {
        return Err(PlanError::StaleTarget);
    }
    if request.market.quote_age_ns(request.now_monotonic_ns) > request.limits.maximum_quote_age_ns {
        return Err(PlanError::StaleBook);
    }
    if request.limits.maximum_gross_contracts <= Decimal::ZERO
        || request.limits.maximum_transition_debit <= Decimal::ZERO
        || request.limits.maximum_quote_age_ns == 0
        || request.limits.write_tokens_per_message <= Decimal::ZERO
    {
        return Err(PlanError::InvalidExternalLimits);
    }
    request
        .fee_model
        .validate()
        .map_err(|_| PlanError::InvalidFeeSchedule)?;
    Ok(())
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PlanError {
    #[error("target, account, book, or generation identity mismatch")]
    IdentityMismatch,
    #[error("active target is past its causal control deadline")]
    StaleTarget,
    #[error("executable book is outside the external freshness budget")]
    StaleBook,
    #[error("external execution limits are invalid")]
    InvalidExternalLimits,
    #[error("fee schedule is invalid")]
    InvalidFeeSchedule,
    #[error("projected exposure is ambiguous in interval [{low}, {high}]")]
    ReconciliationRequired { low: Decimal, high: Decimal },
    #[error("complete economic plan cannot be expressed: {missing:?}")]
    IncompletePlan { missing: Vec<String> },
    #[error("requested gross {requested} exceeds external limit {limit}")]
    ExternalGrossLimit { requested: Decimal, limit: Decimal },
    #[error("requested debit plus fees {requested} exceeds external limit {limit}")]
    ExternalDebitLimit { requested: Decimal, limit: Decimal },
    #[error(transparent)]
    Rate(#[from] RateError),
}
