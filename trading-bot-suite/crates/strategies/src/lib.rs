//! Fourteen causal strategies behind one small interface.

use std::collections::BTreeMap;

use bot_domain::{
    Asset, CausalMarketState, EntryTimeInForce, LifecycleCandidate, LifecycleExitBasis,
    LifecycleKind, MoneyMicros, Outcome, PriceMicros, QuantityCenticontracts, QuantityRounding,
    TargetDecision, TargetSide,
};
use kalshi_runtime::{FeeSchedule, estimate_taker_fee};
use thiserror::Error;

pub mod btc_dual_clock;
pub mod btc_execution;
pub mod btc_fusion;
pub mod btc_incremental;
pub mod btc_odds;
pub mod btc_reference;
pub mod doge_lean;
pub mod executable_leg;
pub mod load_harness;
mod math;
pub mod production;
pub mod production_lifecycle;
pub mod runtime_data_plane;
pub mod shared_economics;
pub mod sol_graph;
pub mod sol_imitation;
pub mod sol_slot;
pub mod sol_transfer;
pub mod stream_adapters;

#[derive(Debug, Clone)]
pub struct StrategyConfig {
    pub strategy_id: String,
    pub asset: Asset,
    pub preferred_funds: MoneyMicros,
    pub horizons: [u64; 2],
    pub stale_after_ms: u64,
    /// Attributable economic margin in dollars per contract. It is subtracted
    /// inside candidate expected net and is never a second readiness predicate.
    pub economic_margin_per_contract: f64,
    pub fees: FeeSchedule,
    pub required_sources: Vec<String>,
    pub source_max_age_ms: BTreeMap<String, u64>,
    pub params: BTreeMap<String, f64>,
    #[cfg(test)]
    pub inactive_forecast_test_double: bool,
}

impl StrategyConfig {
    #[must_use]
    pub fn parameter(&self, name: &str, fallback: f64) -> f64 {
        self.params.get(name).copied().unwrap_or(fallback)
    }
}

pub trait Strategy: Send {
    fn id(&self) -> &'static str;
    fn requirements(&self) -> &[String];
    fn update(&mut self, state: &CausalMarketState) -> TargetDecision;
    fn set_fee_schedule(&mut self, fees: FeeSchedule);
    fn reset_interval(&mut self);
    fn alpha_digest(&self) -> u64;
}

#[cfg(test)]
struct InactiveForecastStrategy {
    production: Box<dyn Strategy>,
}

#[cfg(test)]
impl Strategy for InactiveForecastStrategy {
    fn id(&self) -> &'static str {
        self.production.id()
    }

    fn requirements(&self) -> &[String] {
        self.production.requirements()
    }

    fn update(&mut self, state: &CausalMarketState) -> TargetDecision {
        let production = self.production.update(state);
        TargetDecision::flat(
            state.version,
            production.requested_funds,
            "production module with deliberately inactive forecast builder",
        )
    }

    fn set_fee_schedule(&mut self, fees: FeeSchedule) {
        self.production.set_fee_schedule(fees);
    }

    fn reset_interval(&mut self) {
        self.production.reset_interval();
    }

    fn alpha_digest(&self) -> u64 {
        self.production.alpha_digest()
    }
}

#[derive(Debug, Error)]
pub enum StrategyError {
    #[error("unknown strategy id: {0}")]
    Unknown(String),
    #[error("strategy {0} is owned by the event-driven desktop production runtime")]
    RuntimeOwned(String),
}

pub fn create(config: StrategyConfig) -> Result<Box<dyn Strategy>, StrategyError> {
    #[cfg(test)]
    let inactive_forecast_test_double = config.inactive_forecast_test_double;
    let id = config.strategy_id.as_str();
    let production: Box<dyn Strategy> = match id {
        "btc-latency-rescue" | "doge-aggressive-extremum" | "sol-flow-exhaustion" => {
            return Err(StrategyError::RuntimeOwned(id.to_owned()));
        }
        "btc-incremental-state" => Box::new(btc_incremental::BtcIncrementalState::new(config)),
        "btc-dual-clock" => Box::new(btc_dual_clock::BtcDualClock::new(config)),
        "btc-execution-owner" => Box::new(btc_execution::BtcExecutionOwner::new(config)),
        "btc-family-fusion" => Box::new(btc_fusion::BtcFamilyFusion::new(config)),
        "btc-odds-catchup" => Box::new(btc_odds::BtcOddsCatchup::new(config)),
        "btc-reference-dislocation" => {
            Box::new(btc_reference::BtcReferenceDislocation::new(config))
        }
        "doge-lean-forecaster" => Box::new(doge_lean::DogeLeanForecaster::new(config)),
        "sol-corrected-transfer" => Box::new(sol_transfer::SolCorrectedTransfer::new(config)),
        "sol-hybrid-slot" => Box::new(sol_slot::SolHybridSlot::new(config)),
        "sol-liquidity-graph" => Box::new(sol_graph::SolLiquidityGraph::new(config)),
        "sol-oracle-imitation" => Box::new(sol_imitation::SolOracleImitation::new(config)),
        other => return Err(StrategyError::Unknown(other.to_owned())),
    };
    #[cfg(test)]
    if inactive_forecast_test_double {
        return Ok(Box::new(InactiveForecastStrategy { production }));
    }
    Ok(production)
}

#[must_use]
pub fn all_ids() -> [&'static str; 14] {
    [
        "btc-latency-rescue",
        "btc-incremental-state",
        "btc-dual-clock",
        "btc-execution-owner",
        "btc-family-fusion",
        "btc-odds-catchup",
        "btc-reference-dislocation",
        "doge-lean-forecaster",
        "doge-aggressive-extremum",
        "sol-corrected-transfer",
        "sol-hybrid-slot",
        "sol-liquidity-graph",
        "sol-flow-exhaustion",
        "sol-oracle-imitation",
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MechanismDescriptor {
    pub strategy_id: &'static str,
    pub name: &'static str,
    pub form: &'static str,
    pub description: &'static str,
}

/// Registry-owned UI identity. Keeping this beside `create` makes it
/// impossible for a frontend-only map to advertise a different engine than
/// the Rust module selected for the profile.
#[must_use]
pub fn mechanism_descriptor(strategy_id: &str) -> Option<MechanismDescriptor> {
    let (name, form, description) = match strategy_id {
        "btc-latency-rescue" | "doge-aggressive-extremum" | "sol-flow-exhaustion" => {
            executable_leg::mechanism_identity(strategy_id)?
        }
        "btc-incremental-state" => (
            "Incremental Causal State",
            "source version -> family version -> cached forecast generation",
            "Versioned source and family dependencies selectively recompute capped future-odds forecasts; unrelated callbacks cannot mutate them.",
        ),
        "btc-dual-clock" => (
            "Four-Clock Causal Lead/Lag",
            "delta_odds = innovation * f(event, receive, publish, decide, tau)",
            "Event, receive, publication, and decision clocks price unincorporated response while delay changes forecast weight, not readiness.",
        ),
        "btc-execution-owner" => (
            "Executable Spread Residual",
            "future_bid = current_bid + residual_path(fair - Kalshi, response jet)",
            "The strategy forecasts response residuals; the separate shared execution owner remains the only order writer.",
        ),
        "btc-family-fusion" => (
            "Robust Rao-Blackwell Family Fusion",
            "conditional common move + family median - disagreement and variance cost",
            "Precision-conditioned venue returns, family caps, robust disagreement, and conditional variance feed the exact future-odds candidate.",
        ),
        "btc-odds-catchup" => (
            "Two-Horizon Odds Catch-Up",
            "argmax over horizon and quantity of future executable bid minus exact costs",
            "Fast and slow Kalshi-odds response surfaces compete across legal quantity and visible depth.",
        ),
        "btc-reference-dislocation" => (
            "Reference Dislocation",
            "argmax of independent CatchUp(reference lead) and Settle(rule geometry)",
            "Official-average dislocation and settlement geometry create distinct lifecycle candidates; CatchUp cannot silently become Settle.",
        ),
        "doge-lean-forecaster" => (
            "Two-Horizon Constituent RLS",
            "future_bid_h = RLS_h(features) blended with supplied source fallback",
            "Frozen causal features mature separately at two horizons before direct prospective YES/NO bid forecasts.",
        ),
        "sol-corrected-transfer" => (
            "Corrected Cross-Venue Transfer",
            "target = dual-path phase, signed area, residual, turn and continuation",
            "Multiscale SOL/Kalshi paths preserve causal phase, signed area, response residual, and supplied turn-controller state.",
        ),
        "sol-hybrid-slot" => (
            "RPC Slot Saltation",
            "delta_odds = price impulse * commitment inclusion * slot phase/reset",
            "Mandatory processed/confirmed/finalized RPC state drives commitment geometry, fork reset, and bounded future odds.",
        ),
        "sol-liquidity-graph" => (
            "Reduced Constituent Liquidity Graph",
            "response = tropical best/second + venue gradient - executable cycle defect",
            "Only configured venue/reference nodes are used; without a route producer no capacity or DEX coverage is claimed.",
        ),
        "sol-oracle-imitation" => (
            "Fixed Oracle Imitation Basis",
            "score = tanh(sum of 16 fixed weights times causal features)",
            "The supplied fixed causal student consumes multiscale/path state without a live teacher, future field, or invented route prior.",
        ),
        _ => return None,
    };
    Some(MechanismDescriptor {
        strategy_id: all_ids()
            .into_iter()
            .find(|candidate| *candidate == strategy_id)?,
        name,
        form,
        description,
    })
}

fn missing_required(state: &CausalMarketState, config: &StrategyConfig) -> Option<String> {
    config
        .required_sources
        .iter()
        .find(|id| {
            state.sources.get(*id).is_none_or(|source| {
                source.status != bot_domain::SourceStatus::Ready
                    || matches!(source.value, bot_domain::SourceValue::Heartbeat)
                    || source.age_ms(state.now_ns)
                        > config.source_max_age_ms.get(*id).copied().unwrap_or(5_000)
            })
        })
        .cloned()
}

fn optional_source_weight(
    state: &CausalMarketState,
    config: &StrategyConfig,
    source_id: &str,
) -> f64 {
    let Some(source) = state.sources.get(source_id) else {
        return 0.0;
    };
    if source.status != bot_domain::SourceStatus::Ready {
        return 0.0;
    }
    let maximum_age_ms = config
        .source_max_age_ms
        .get(source_id)
        .copied()
        .unwrap_or(5_000)
        .max(1);
    (1.0 - source.age_ms(state.now_ns) as f64 / maximum_age_ms as f64).clamp(0.0, 1.0)
}

#[derive(Debug, Clone)]
struct WalkEconomics {
    average_price: PriceMicros,
    limit_price: PriceMicros,
    notional: MoneyMicros,
    fees: MoneyMicros,
}

fn target_side(outcome: Outcome) -> TargetSide {
    match outcome {
        Outcome::Yes => TargetSide::Yes,
        Outcome::No => TargetSide::No,
    }
}

fn scaled_cost(per_contract: f64, quantity: QuantityCenticontracts) -> MoneyMicros {
    if !per_contract.is_finite() || per_contract <= 0.0 || quantity.is_zero() {
        return MoneyMicros::ZERO;
    }
    let raw = (per_contract * quantity.as_f64() * 1_000_000.0).ceil();
    MoneyMicros::from_raw(raw.clamp(0.0, i64::MAX as f64) as i64)
}

fn walk_levels(
    levels: &[bot_domain::market::BookLevel],
    quantity: QuantityCenticontracts,
    fees: FeeSchedule,
) -> Option<WalkEconomics> {
    if quantity.is_zero() {
        return None;
    }
    let mut remaining = quantity.raw();
    let mut notional_raw = 0_i64;
    let mut fee_raw = 0_i64;
    let mut limit_price = None;
    for level in levels {
        if remaining == 0 {
            break;
        }
        let take_raw = remaining.min(level.quantity.raw());
        if take_raw <= 0 {
            continue;
        }
        let take = QuantityCenticontracts::from_raw(take_raw);
        notional_raw = notional_raw.saturating_add(
            level
                .price
                .raw()
                .saturating_mul(take_raw)
                .saturating_div(100),
        );
        fee_raw = fee_raw.saturating_add(estimate_taker_fee(level.price, take, fees).raw());
        remaining = remaining.saturating_sub(take_raw);
        limit_price = Some(level.price);
    }
    if remaining != 0 {
        return None;
    }
    let average_raw = notional_raw
        .saturating_mul(100)
        .saturating_add(quantity.raw().saturating_sub(1))
        .saturating_div(quantity.raw());
    Some(WalkEconomics {
        average_price: PriceMicros::from_raw(average_raw.clamp(0, 1_000_000)),
        limit_price: limit_price?,
        notional: MoneyMicros::from_raw(notional_raw),
        fees: MoneyMicros::from_raw(fee_raw),
    })
}

fn shifted_exit_levels(
    state: &CausalMarketState,
    outcome: Outcome,
    predicted_top_bid: PriceMicros,
) -> Vec<bot_domain::market::BookLevel> {
    let levels = state.kalshi_book.sell_levels(outcome);
    let Some(current_top) = levels.first().map(|level| level.price) else {
        return Vec::new();
    };
    let shift = predicted_top_bid.raw().saturating_sub(current_top.raw());
    levels
        .into_iter()
        .map(|level| bot_domain::market::BookLevel {
            price: PriceMicros::from_raw(level.price.raw().saturating_add(shift).clamp(1, 999_999)),
            quantity: level.quantity,
        })
        .collect()
}

fn candidate_quantities(
    config: &StrategyConfig,
    state: &CausalMarketState,
    outcome: Outcome,
) -> Vec<QuantityCenticontracts> {
    let levels = state.kalshi_book.buy_levels(outcome);
    let total_raw = levels.iter().fold(0_i64, |total, level| {
        total.saturating_add(level.quantity.raw())
    });
    let Some(best) = levels.first() else {
        return Vec::new();
    };
    let calibrated = execution_owner::size_for_calibration(
        config.preferred_funds,
        state.account.available_balance,
        best.price,
        state.quantity_step,
        QuantityCenticontracts::from_raw(total_raw),
        config.fees,
        QuantityRounding::Nearest,
    )
    .quantity;
    let step = state.quantity_step.raw().max(1);
    let maximum = calibrated.raw().min(total_raw);
    (step..=maximum)
        .step_by(usize::try_from(step).unwrap_or(usize::MAX))
        .map(QuantityCenticontracts::from_raw)
        .collect()
}

fn build_catch_up_candidates(
    config: &StrategyConfig,
    state: &CausalMarketState,
    predicted_yes_top_bid: PriceMicros,
    predicted_no_top_bid: PriceMicros,
    horizon_ms: u64,
    uncertainty_per_contract: f64,
) -> Vec<LifecycleCandidate> {
    let mut candidates = Vec::new();
    for (outcome, predicted_top) in [
        (Outcome::Yes, predicted_yes_top_bid),
        (Outcome::No, predicted_no_top_bid),
    ] {
        let entry_levels = state.kalshi_book.buy_levels(outcome);
        let exit_levels = shifted_exit_levels(state, outcome, predicted_top);
        for quantity in candidate_quantities(config, state, outcome) {
            let Some(entry) = walk_levels(&entry_levels, quantity, config.fees) else {
                continue;
            };
            let entry_debit = execution_owner::entry_debit(entry.notional, entry.fees);
            let Some(exit) = walk_levels(&exit_levels, quantity, config.fees) else {
                continue;
            };
            let uncertainty_cost = scaled_cost(uncertainty_per_contract, quantity);
            let economic_margin_cost = scaled_cost(config.economic_margin_per_contract, quantity);
            let entry_balance_rounding_cost = MoneyMicros::from_raw(
                entry_debit
                    .raw()
                    .saturating_sub(entry.notional.raw())
                    .saturating_sub(entry.fees.raw()),
            );
            let expected_raw = exit
                .notional
                .raw()
                .saturating_sub(entry_debit.raw())
                .saturating_sub(exit.fees.raw())
                .saturating_sub(uncertainty_cost.raw())
                .saturating_sub(economic_margin_cost.raw());
            candidates.push(LifecycleCandidate {
                candidate_id: format!(
                    "{}:catch_up:{}:{horizon_ms}:{outcome:?}:{}",
                    config.strategy_id,
                    state.version,
                    quantity.raw()
                ),
                structural_identity: None,
                kind: LifecycleKind::CatchUp,
                exit_basis: LifecycleExitBasis::FutureExecutableBid,
                side: target_side(outcome),
                quantity,
                entry_time_in_force: EntryTimeInForce::GoodTillCanceled,
                entry_limit_price: entry.limit_price,
                entry_average_price: entry.average_price,
                predicted_exit_top_price: predicted_top,
                predicted_exit_average_price: exit.average_price,
                entry_notional: entry.notional,
                predicted_exit_notional: exit.notional,
                deadline_ms: state
                    .wall_time_ms
                    .saturating_add(i64::try_from(horizon_ms).unwrap_or(i64::MAX)),
                entry_fee: entry.fees,
                entry_balance_rounding_cost,
                exit_fee: exit.fees,
                exit_balance_rounding_cost: MoneyMicros::ZERO,
                uncertainty_cost,
                economic_margin_cost,
                expected_net: MoneyMicros::from_raw(expected_raw),
            });
        }
    }
    candidates
}

fn hold_candidate(
    config: &StrategyConfig,
    state: &CausalMarketState,
    fresh: &LifecycleCandidate,
) -> Option<LifecycleCandidate> {
    let owned = state.account.owned_lifecycle.as_ref()?;
    if owned.side != fresh.side {
        return None;
    }
    if owned.kind != fresh.kind || owned.exit_basis != fresh.exit_basis {
        // Continuing value must be evaluated under the lifecycle that owns the
        // exposure. A CatchUp position cannot silently turn into a Settle hold
        // (or the reverse) while remaining on the same side.
        return None;
    }
    let outcome = fresh.side.outcome()?;
    let quantity = match outcome {
        Outcome::Yes => state.account.yes_position,
        Outcome::No => state.account.no_position,
    };
    if quantity.is_zero() {
        return None;
    }
    let expired = owned.deadline_ms > 0 && state.wall_time_ms >= owned.deadline_ms;
    if expired {
        // A horizon expiry is an unconditional exit boundary. Even a newer
        // source version must first produce an observable Flat transition;
        // it may be selected as a new lifecycle only after exposure is gone.
        return None;
    }
    let candidate_id = owned.candidate_id.clone();
    let deadline_ms = owned.deadline_ms;
    let current_levels = state.kalshi_book.sell_levels(outcome);
    let current = walk_levels(&current_levels, quantity, config.fees)?;
    let scaled_uncertainty = if fresh.quantity.is_zero() {
        MoneyMicros::ZERO
    } else {
        MoneyMicros::from_raw(
            fresh
                .uncertainty_cost
                .raw()
                .saturating_mul(quantity.raw())
                .saturating_add(fresh.quantity.raw().saturating_sub(1))
                .saturating_div(fresh.quantity.raw()),
        )
    };
    let scaled_margin = if fresh.quantity.is_zero() {
        MoneyMicros::ZERO
    } else {
        MoneyMicros::from_raw(
            fresh
                .economic_margin_cost
                .raw()
                .saturating_mul(quantity.raw())
                .saturating_add(fresh.quantity.raw().saturating_sub(1))
                .saturating_div(fresh.quantity.raw()),
        )
    };
    let liquidation_net = current.notional.raw().saturating_sub(current.fees.raw());
    let (future_average, future_notional, future_fee) = match fresh.exit_basis {
        LifecycleExitBasis::FutureExecutableBid => {
            let future_levels = shifted_exit_levels(state, outcome, fresh.predicted_exit_top_price);
            let future = walk_levels(&future_levels, quantity, config.fees)?;
            (future.average_price, future.notional, future.fees)
        }
        LifecycleExitBasis::SettlementValue => {
            let raw = fresh
                .predicted_exit_average_price
                .raw()
                .saturating_mul(quantity.raw())
                .saturating_div(100);
            (
                fresh.predicted_exit_average_price,
                MoneyMicros::from_raw(raw),
                MoneyMicros::ZERO,
            )
        }
        LifecycleExitBasis::StructuralTransition => {
            let raw = fresh
                .predicted_exit_average_price
                .raw()
                .saturating_mul(quantity.raw())
                .saturating_div(100);
            let notional = MoneyMicros::from_raw(raw);
            (
                fresh.predicted_exit_average_price,
                notional,
                estimate_taker_fee(fresh.predicted_exit_average_price, quantity, config.fees),
            )
        }
    };
    let expected_raw = future_notional
        .raw()
        .saturating_sub(future_fee.raw())
        .saturating_sub(liquidation_net)
        .saturating_sub(scaled_uncertainty.raw())
        .saturating_sub(scaled_margin.raw());
    Some(LifecycleCandidate {
        candidate_id,
        structural_identity: fresh.structural_identity,
        kind: fresh.kind,
        exit_basis: fresh.exit_basis,
        side: fresh.side,
        quantity,
        entry_time_in_force: EntryTimeInForce::GoodTillCanceled,
        entry_limit_price: current.limit_price,
        entry_average_price: current.average_price,
        predicted_exit_top_price: fresh.predicted_exit_top_price,
        predicted_exit_average_price: future_average,
        entry_notional: MoneyMicros::from_raw(liquidation_net),
        predicted_exit_notional: future_notional,
        deadline_ms,
        entry_fee: MoneyMicros::ZERO,
        entry_balance_rounding_cost: MoneyMicros::ZERO,
        exit_fee: future_fee,
        exit_balance_rounding_cost: MoneyMicros::ZERO,
        uncertainty_cost: scaled_uncertainty,
        economic_margin_cost: scaled_margin,
        expected_net: MoneyMicros::from_raw(expected_raw),
    })
}

fn select_candidate(
    config: &StrategyConfig,
    state: &CausalMarketState,
    candidates: Vec<LifecycleCandidate>,
    horizon_ms: u64,
    reason: &str,
) -> TargetDecision {
    let held_side = match (
        state.account.yes_position.is_zero(),
        state.account.no_position.is_zero(),
    ) {
        (false, true) => Some(TargetSide::Yes),
        (true, false) => Some(TargetSide::No),
        _ => None,
    };
    if let Some(owned) = state.account.owned_lifecycle.as_ref()
        && held_side == Some(owned.side)
        && owned.deadline_ms > 0
        && state.wall_time_ms >= owned.deadline_ms
    {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            format!(
                "{reason}; Flat: owned {:?} lifecycle expired and must be authoritatively flat before reselection",
                owned.kind
            ),
        );
    }
    let mut eligible = Vec::new();
    for candidate in candidates {
        if Some(candidate.side) == held_side {
            if let Some(hold) = hold_candidate(config, state, &candidate) {
                eligible.push((hold, true));
            }
        } else {
            eligible.push((candidate, false));
        }
    }
    let Some((selected, is_hold)) = eligible
        .into_iter()
        .filter(|(candidate, _)| candidate.expected_net.raw() > 0)
        .max_by_key(|(candidate, _)| candidate.expected_net.raw())
    else {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            format!("{reason}; Flat: no lifecycle candidate has positive expected net"),
        );
    };
    let gross_edge =
        selected.predicted_exit_average_price.as_f64() - selected.entry_average_price.as_f64();
    TargetDecision {
        version: state.version,
        side: selected.side,
        requested_funds: config.preferred_funds,
        requested_quantity: Some(selected.quantity),
        preferred_price: (!is_hold).then_some(selected.entry_limit_price),
        exit_time_in_force: None,
        observed_liquidation_limit: None,
        observed_liquidation_proceeds: None,
        observed_liquidation_notional: None,
        strength: (selected.expected_net.raw() as f64 / config.preferred_funds.raw().max(1) as f64
            * 100.0)
            .clamp(0.0, 100.0),
        gross_edge,
        expected_net: selected.expected_net,
        lifecycle: Some(selected.clone()),
        horizon_ms,
        reason: format!(
            "{reason}; lifecycle={:?}; candidate={}; hold={is_hold}; entry_avg={:.6}; predicted_exit_avg={:.6}; entry_fee={}; entry_balance_rounding={}; exit_fee={}; uncertainty={}; economic_margin={}; expected_net={}",
            selected.kind,
            selected.candidate_id,
            selected.entry_average_price.as_f64(),
            selected.predicted_exit_average_price.as_f64(),
            selected.entry_fee.to_decimal(),
            selected.entry_balance_rounding_cost.to_decimal(),
            selected.exit_fee.to_decimal(),
            selected.uncertainty_cost.to_decimal(),
            selected.economic_margin_cost.to_decimal(),
            selected.expected_net.to_decimal(),
        ),
        stale_after_ms: config.stale_after_ms.max(100),
    }
}

fn catch_up_decision(
    config: &StrategyConfig,
    state: &CausalMarketState,
    predicted_yes_mid: f64,
    horizon_ms: u64,
    uncertainty_per_contract: f64,
    reason: impl Into<String>,
) -> TargetDecision {
    if let Some(missing) = missing_required(state, config) {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            format!("mandatory source missing: {missing}"),
        );
    }
    if !predicted_yes_mid.is_finite() {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            "invalid future-odds forecast",
        );
    }
    let Some(yes_bid) = state.kalshi_book.best_wire_bid(Outcome::Yes) else {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            "waiting for executable Kalshi book",
        );
    };
    let Some(no_bid) = state.kalshi_book.best_wire_bid(Outcome::No) else {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            "waiting for symmetric executable Kalshi book",
        );
    };
    let yes_ask = state.kalshi_book.best_wire_ask(Outcome::Yes);
    let current_mid = yes_ask.map_or(yes_bid.price.as_f64(), |ask| {
        f64::midpoint(yes_bid.price.as_f64(), ask.price.as_f64())
    });
    let response_fraction = config
        .parameter("odds_response_fraction", 0.65)
        .clamp(0.0, 1.0);
    let shift = response_fraction * (predicted_yes_mid.clamp(1e-6, 1.0 - 1e-6) - current_mid);
    let predicted_yes_top = PriceMicros::from_raw(
        ((yes_bid.price.as_f64() + shift).clamp(1e-6, 1.0 - 1e-6) * 1_000_000.0).floor() as i64,
    );
    let predicted_no_top = PriceMicros::from_raw(
        ((no_bid.price.as_f64() - shift).clamp(1e-6, 1.0 - 1e-6) * 1_000_000.0).floor() as i64,
    );
    catch_up_bid_decision(
        config,
        state,
        predicted_yes_top.as_f64(),
        predicted_no_top.as_f64(),
        horizon_ms,
        uncertainty_per_contract,
        reason,
    )
}

fn catch_up_bid_decision(
    config: &StrategyConfig,
    state: &CausalMarketState,
    predicted_yes_top_bid: f64,
    predicted_no_top_bid: f64,
    horizon_ms: u64,
    uncertainty_per_contract: f64,
    reason: impl Into<String>,
) -> TargetDecision {
    if let Some(missing) = missing_required(state, config) {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            format!("mandatory source missing: {missing}"),
        );
    }
    if !predicted_yes_top_bid.is_finite() || !predicted_no_top_bid.is_finite() {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            "invalid future executable-bid forecast",
        );
    }
    let predicted_yes_top = PriceMicros::from_raw(
        (predicted_yes_top_bid.clamp(1e-6, 1.0 - 1e-6) * 1_000_000.0).floor() as i64,
    );
    let predicted_no_top = PriceMicros::from_raw(
        (predicted_no_top_bid.clamp(1e-6, 1.0 - 1e-6) * 1_000_000.0).floor() as i64,
    );
    let candidates = build_catch_up_candidates(
        config,
        state,
        predicted_yes_top,
        predicted_no_top,
        horizon_ms,
        uncertainty_per_contract,
    );
    let reason = reason.into();
    select_candidate(config, state, candidates, horizon_ms, &reason)
}

fn settle_decision(
    config: &StrategyConfig,
    state: &CausalMarketState,
    yes_probability: f64,
    uncertainty_per_contract: f64,
    reason: impl Into<String>,
) -> TargetDecision {
    if let Some(missing) = missing_required(state, config) {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            format!("mandatory source missing: {missing}"),
        );
    }
    if !yes_probability.is_finite() {
        return TargetDecision::flat(
            state.version,
            config.preferred_funds,
            "invalid settlement forecast",
        );
    }
    let yes_probability = yes_probability.clamp(1e-6, 1.0 - 1e-6);
    let remaining_ms = state.close_time_ms.map_or(config.horizons[1], |close| {
        u64::try_from(
            close
                .saturating_sub((state.now_ns / 1_000_000) as i64)
                .max(0),
        )
        .unwrap_or(u64::MAX)
    });
    let deadline_ms = state
        .wall_time_ms
        .saturating_add(i64::try_from(remaining_ms).unwrap_or(i64::MAX));
    let mut candidates = Vec::new();
    for (outcome, fair) in [
        (Outcome::Yes, yes_probability),
        (Outcome::No, 1.0 - yes_probability),
    ] {
        let entry_levels = state.kalshi_book.buy_levels(outcome);
        let fair_price = PriceMicros::from_raw((fair * 1_000_000.0).floor() as i64);
        for quantity in candidate_quantities(config, state, outcome) {
            let Some(entry) = walk_levels(&entry_levels, quantity, config.fees) else {
                continue;
            };
            let entry_debit = execution_owner::entry_debit(entry.notional, entry.fees);
            let exit_notional = MoneyMicros::from_raw(
                fair_price
                    .raw()
                    .saturating_mul(quantity.raw())
                    .saturating_div(100),
            );
            let uncertainty_cost = scaled_cost(uncertainty_per_contract, quantity);
            let economic_margin_cost = scaled_cost(config.economic_margin_per_contract, quantity);
            let entry_balance_rounding_cost = MoneyMicros::from_raw(
                entry_debit
                    .raw()
                    .saturating_sub(entry.notional.raw())
                    .saturating_sub(entry.fees.raw()),
            );
            let expected_net = MoneyMicros::from_raw(
                exit_notional
                    .raw()
                    .saturating_sub(entry_debit.raw())
                    .saturating_sub(uncertainty_cost.raw())
                    .saturating_sub(economic_margin_cost.raw()),
            );
            candidates.push(LifecycleCandidate {
                candidate_id: format!(
                    "{}:settle:{}:{outcome:?}:{}",
                    config.strategy_id,
                    state.version,
                    quantity.raw()
                ),
                structural_identity: None,
                kind: LifecycleKind::Settle,
                exit_basis: LifecycleExitBasis::SettlementValue,
                side: target_side(outcome),
                quantity,
                entry_time_in_force: EntryTimeInForce::GoodTillCanceled,
                entry_limit_price: entry.limit_price,
                entry_average_price: entry.average_price,
                predicted_exit_top_price: fair_price,
                predicted_exit_average_price: fair_price,
                entry_notional: entry.notional,
                predicted_exit_notional: exit_notional,
                deadline_ms,
                entry_fee: entry.fees,
                entry_balance_rounding_cost,
                exit_fee: MoneyMicros::ZERO,
                exit_balance_rounding_cost: MoneyMicros::ZERO,
                uncertainty_cost,
                economic_margin_cost,
                expected_net,
            });
        }
    }
    let reason = reason.into();
    select_candidate(config, state, candidates, remaining_ms, &reason)
}

fn prefer_decision(left: TargetDecision, right: TargetDecision) -> TargetDecision {
    if right.expected_net.raw() > left.expected_net.raw() {
        right
    } else {
        left
    }
}

#[must_use]
pub fn base_config(strategy_id: &str, asset: Asset) -> StrategyConfig {
    StrategyConfig {
        strategy_id: strategy_id.to_owned(),
        asset,
        preferred_funds: MoneyMicros::from_decimal("0.10").expect("constant funds"),
        horizons: [250, 1_000],
        stale_after_ms: 1_500,
        economic_margin_per_contract: 0.0,
        fees: FeeSchedule::default(),
        required_sources: [
            "kalshi-active-market",
            "coinbase-spot",
            "kraken-spot",
            "settlement-reference-state",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
        source_max_age_ms: BTreeMap::from([
            ("kalshi-active-market".to_owned(), 3_000),
            ("coinbase-spot".to_owned(), 3_000),
            ("kraken-spot".to_owned(), 3_000),
            ("settlement-reference-state".to_owned(), 5_000),
        ]),
        params: BTreeMap::new(),
        #[cfg(test)]
        inactive_forecast_test_double: false,
    }
}

pub(crate) use catch_up_bid_decision as make_direct_catch_up_decision;
pub(crate) use catch_up_decision as make_catch_up_decision;
pub(crate) use optional_source_weight as freshness_weight;
pub(crate) use prefer_decision as prefer_lifecycle_decision;
pub(crate) use settle_decision as make_settle_decision;

#[cfg(test)]
mod tests {
    use super::{
        Strategy, StrategyConfig, StrategyError, all_ids, base_config, freshness_weight,
        make_catch_up_decision, mechanism_descriptor, missing_required,
    };
    use bot_domain::{
        Asset, CausalMarketState, EntryTimeInForce, ExecutableBook, LifecycleExitBasis,
        LifecycleKind, MoneyMicros, Outcome, OwnedLifecycle, PriceMicros, QuantityCenticontracts,
        SourceFamily, SourceSnapshot, SourceStatus, SourceValue, TargetSide,
    };

    fn create(config: StrategyConfig) -> Result<Box<dyn Strategy>, StrategyError> {
        super::create(config)
    }

    fn frozen_strategy_ids() -> [&'static str; 11] {
        [
            "btc-incremental-state",
            "btc-dual-clock",
            "btc-execution-owner",
            "btc-family-fusion",
            "btc-odds-catchup",
            "btc-reference-dislocation",
            "doge-lean-forecaster",
            "sol-corrected-transfer",
            "sol-hybrid-slot",
            "sol-liquidity-graph",
            "sol-oracle-imitation",
        ]
    }

    fn snapshot(
        asset: Asset,
        id: &str,
        family: SourceFamily,
        value: SourceValue,
        version: u64,
        received_at_ns: u64,
        source_time_ms: i64,
    ) -> SourceSnapshot {
        SourceSnapshot {
            source_id: id.to_owned(),
            asset,
            family,
            source_time_ms: Some(source_time_ms),
            received_at_ns,
            version,
            status: SourceStatus::Ready,
            value,
        }
    }

    fn fixture_state(asset: Asset, shocked: bool) -> CausalMarketState {
        let now_ns = if shocked {
            2_000_000_000
        } else {
            1_000_000_000
        };
        let mut state = CausalMarketState::empty(asset, now_ns);
        state.wall_time_ms = if shocked { 2_000 } else { 1_000 };
        let spot = if shocked { 100.20 } else { 100.0 };
        let reference = 100.0;
        let version = if shocked { 2 } else { 1 };
        state.strike = Some(100.0);
        state.close_time_ms = Some((now_ns / 1_000_000 + 60_000) as i64);
        state.settlement_decimals = match asset {
            Asset::Btc => 2,
            Asset::Doge => 7,
            Asset::Sol => 4,
        };
        state.equality_resolves_yes = false;
        state.publish(snapshot(
            asset,
            "coinbase-spot",
            SourceFamily::Spot,
            SourceValue::Spot {
                price: spot,
                bid: Some(spot - 0.005),
                ask: Some(spot + 0.005),
                signed_flow: if shocked { 0.4 } else { 0.1 },
            },
            version,
            now_ns,
            if shocked { 1_001 } else { 1_000 },
        ));
        state.publish(snapshot(
            asset,
            "kraken-spot",
            SourceFamily::Spot,
            SourceValue::Spot {
                price: if shocked { 100.14 } else { 100.0 },
                bid: None,
                ask: None,
                signed_flow: if shocked { 0.3 } else { 0.1 },
            },
            version,
            now_ns,
            if shocked { 1_001 } else { 1_000 },
        ));
        state.publish(snapshot(
            asset,
            "settlement-reference-state",
            SourceFamily::OfficialReference,
            SourceValue::Reference {
                value: reference,
                official: false,
                window_average: None,
                window_count: None,
            },
            version,
            now_ns,
            if shocked { 1_001 } else { 1_000 },
        ));
        let mut book = ExecutableBook::default();
        book.set_bid(
            Outcome::Yes,
            PriceMicros::from_decimal(if shocked { "0.43" } else { "0.40" }).unwrap(),
            QuantityCenticontracts::from_decimal("100.00").unwrap(),
        )
        .unwrap();
        book.set_bid(
            Outcome::No,
            PriceMicros::from_decimal(if shocked { "0.39" } else { "0.40" }).unwrap(),
            QuantityCenticontracts::from_decimal("100.00").unwrap(),
        )
        .unwrap();
        if shocked {
            book.set_bid(
                Outcome::Yes,
                PriceMicros::from_decimal("0.44").unwrap(),
                QuantityCenticontracts::from_decimal("100.00").unwrap(),
            )
            .unwrap();
        }
        state.publish(snapshot(
            asset,
            "kalshi-active-market",
            SourceFamily::Kalshi,
            SourceValue::KalshiBook { book },
            version,
            now_ns,
            if shocked { 1_001 } else { 1_000 },
        ));
        state.publish(snapshot(
            asset,
            "solana-mainnet-rpc",
            SourceFamily::SolanaRpc,
            SourceValue::Rpc {
                processed_slot: if shocked { 1_001 } else { 1_000 },
                confirmed_slot: if shocked { 1_000 } else { 995 },
                finalized_slot: if shocked { 998 } else { 990 },
                commitment: if shocked { 0.9 } else { 0.7 },
                fork_epoch: 0,
            },
            version,
            now_ns,
            if shocked { 1_001 } else { 1_000 },
        ));
        state.publish(snapshot(
            asset,
            "route-quotes",
            SourceFamily::Route,
            SourceValue::Route {
                best_margin: if shocked { 0.15 } else { 0.02 },
                capacity: 10.0,
                defect: if shocked { 0.01 } else { 0.0 },
            },
            version,
            now_ns,
            if shocked { 1_001 } else { 1_000 },
        ));
        state.publish(snapshot(
            asset,
            "marked-flow",
            SourceFamily::Flow,
            SourceValue::Flow {
                signed_intensity: if shocked { 0.8 } else { 0.1 },
                impact_efficiency: if shocked { 0.6 } else { 0.9 },
            },
            version,
            now_ns,
            if shocked { 1_001 } else { 1_000 },
        ));
        state
    }

    fn lifecycle_state(
        strategy_id: &str,
        asset: Asset,
        step: u64,
        direction: f64,
    ) -> CausalMarketState {
        let now_ns = 1_000_000_000_u64.saturating_add(step.saturating_mul(100_000_000));
        let wall_time_ms =
            1_000_i64.saturating_add(i64::try_from(step.saturating_mul(100)).unwrap_or(i64::MAX));
        let move_size = direction * step as f64 * 0.035;
        let (coinbase_log_move, kraken_log_move, reference_log_move) =
            if strategy_id == "btc-reference-dislocation" {
                (0.35 * move_size, 0.33 * move_size, 1.25 * move_size)
            } else if strategy_id == "sol-liquidity-graph" {
                (1.0 * move_size, 0.96 * move_size, 0.20 * move_size)
            } else {
                (1.0 * move_size, 0.98 * move_size, 0.65 * move_size)
            };
        let coinbase = 100.0 * coinbase_log_move.exp();
        let kraken = 100.0 * kraken_log_move.exp();
        let reference = 100.0 * reference_log_move.exp();
        let version = step.saturating_add(1);
        let mut state = CausalMarketState::empty(asset, now_ns);
        state.wall_time_ms = wall_time_ms;
        state.settlement_decimals = match asset {
            Asset::Btc => 2,
            Asset::Doge => 7,
            Asset::Sol => 4,
        };
        state.equality_resolves_yes = false;
        // Neutralize settlement geometry in the shared lifecycle fixture. At
        // the one-second horizon structural_probability clamps drift to
        // +/-0.002. Place the rounded settlement boundary exactly at that
        // forward reference, so the only directional input left is the
        // profile-owned CatchUp mechanism.
        let settlement_unit = 10_f64.powi(-(state.settlement_decimals as i32));
        let drift = if step == 0 { 0.0 } else { direction * 0.002 };
        state.strike = Some(reference * drift.exp() - 0.5 * settlement_unit);
        state.close_time_ms = Some(
            i64::try_from(now_ns / 1_000_000)
                .unwrap_or(i64::MAX)
                .saturating_add(1_000),
        );
        state.publish(snapshot(
            asset,
            "coinbase-spot",
            SourceFamily::Spot,
            SourceValue::Spot {
                price: coinbase,
                bid: Some(coinbase * 0.9999),
                ask: Some(coinbase * 1.0001),
                signed_flow: direction * 3.0,
            },
            version,
            now_ns,
            wall_time_ms,
        ));
        state.publish(snapshot(
            asset,
            "kraken-spot",
            SourceFamily::Spot,
            SourceValue::Spot {
                price: kraken,
                bid: Some(kraken * 0.9999),
                ask: Some(kraken * 1.0001),
                signed_flow: direction * 2.7,
            },
            version,
            now_ns,
            wall_time_ms,
        ));
        state.publish(snapshot(
            asset,
            "settlement-reference-state",
            SourceFamily::OfficialReference,
            SourceValue::Reference {
                value: reference,
                official: false,
                window_average: None,
                window_count: None,
            },
            version,
            now_ns,
            wall_time_ms,
        ));
        let mut book = ExecutableBook::default();
        let (yes_bid, no_bid) = if strategy_id == "btc-execution-owner" {
            // This engine's named input is the residual between the structural
            // response and lagged Kalshi odds, so force the lag in odds rather
            // than borrowing a settlement edge from the strike.
            if direction > 0.0 {
                ("0.19", "0.79")
            } else {
                ("0.79", "0.19")
            }
        } else if matches!(
            strategy_id,
            "doge-lean-forecaster" | "doge-aggressive-extremum"
        ) {
            // Fair-minus-Kalshi residual is a named feature in both supplied
            // DOGE response engines. This row proves that residual CatchUp;
            // profile-specific tests below hold it fixed while forcing the
            // reference and CUSUM coordinates into the selected target.
            if direction > 0.0 {
                ("0.099", "0.899")
            } else {
                ("0.899", "0.099")
            }
        } else {
            ("0.49", "0.49")
        };
        for (outcome, price) in [(Outcome::Yes, yes_bid), (Outcome::No, no_bid)] {
            book.set_bid(
                outcome,
                PriceMicros::from_decimal(price).unwrap(),
                QuantityCenticontracts::from_decimal("100.00").unwrap(),
            )
            .unwrap();
        }
        state.publish(snapshot(
            asset,
            "kalshi-active-market",
            SourceFamily::Kalshi,
            SourceValue::KalshiBook { book },
            version,
            now_ns,
            wall_time_ms,
        ));
        state.publish(snapshot(
            asset,
            "solana-mainnet-rpc",
            SourceFamily::SolanaRpc,
            SourceValue::Rpc {
                processed_slot: 10_000 + step * 4,
                confirmed_slot: 9_999 + step * 4,
                finalized_slot: 9_997 + step * 4,
                commitment: (0.8 + 0.02 * direction).clamp(0.0, 1.0),
                fork_epoch: 0,
            },
            version,
            now_ns,
            wall_time_ms,
        ));
        state.publish(snapshot(
            asset,
            "marked-flow",
            SourceFamily::Flow,
            SourceValue::Flow {
                signed_intensity: direction * 4.0,
                impact_efficiency: 1.0,
            },
            version,
            now_ns,
            wall_time_ms,
        ));
        state
    }

    fn lifecycle_config(strategy_id: &str, asset: Asset) -> super::StrategyConfig {
        let mut config = base_config(strategy_id, asset);
        // Match the installed profile default so YES/NO reachability proves a
        // legal exact quantity at the real first-run budget rather than only
        // at an inflated test spend.
        config.preferred_funds = MoneyMicros::from_decimal("0.10").unwrap();
        if strategy_id == "sol-hybrid-slot" {
            config
                .required_sources
                .push("solana-mainnet-rpc".to_owned());
            config
                .source_max_age_ms
                .insert("solana-mainnet-rpc".to_owned(), 3_000);
        }
        config
    }

    fn try_reach_profile_catch_up(
        strategy: &mut dyn super::Strategy,
        strategy_id: &str,
        asset: Asset,
        direction: f64,
    ) -> Result<
        (CausalMarketState, bot_domain::TargetDecision),
        Box<Option<bot_domain::TargetDecision>>,
    > {
        let expected_side = if direction > 0.0 {
            TargetSide::Yes
        } else {
            TargetSide::No
        };
        strategy.update(&lifecycle_state(strategy_id, asset, 0, direction));
        let mut last = None;
        for step in 1..=5 {
            let state = lifecycle_state(strategy_id, asset, step, direction);
            let decision = strategy.update(&state);
            if decision.side == expected_side
                && decision
                    .lifecycle
                    .as_ref()
                    .is_some_and(|candidate| candidate.kind == LifecycleKind::CatchUp)
            {
                return Ok((state, decision));
            }
            last = Some(decision);
        }
        Err(Box::new(last))
    }

    fn reach_profile_catch_up(
        strategy_id: &str,
        asset: Asset,
        direction: f64,
    ) -> (
        Box<dyn super::Strategy>,
        CausalMarketState,
        bot_domain::TargetDecision,
    ) {
        let expected_side = if direction > 0.0 {
            TargetSide::Yes
        } else {
            TargetSide::No
        };
        let mut strategy = create(lifecycle_config(strategy_id, asset)).unwrap();
        let (state, decision) =
            try_reach_profile_catch_up(strategy.as_mut(), strategy_id, asset, direction)
                .unwrap_or_else(|last| {
                    panic!(
                        "{strategy_id} never reached {expected_side:?} CatchUp: {}",
                        (*last).map_or_else(|| "no decision".to_owned(), |value| value.reason)
                    )
                });
        (strategy, state, decision)
    }

    fn owned(candidate: &bot_domain::LifecycleCandidate) -> OwnedLifecycle {
        OwnedLifecycle {
            candidate_id: candidate.candidate_id.clone(),
            structural_identity: candidate.structural_identity,
            kind: candidate.kind,
            exit_basis: candidate.exit_basis,
            side: candidate.side,
            quantity: candidate.quantity,
            entry_time_in_force: candidate.entry_time_in_force,
            entry_debit: candidate.entry_notional
                + candidate.entry_fee
                + candidate.entry_balance_rounding_cost,
            entry_average_price: candidate.entry_average_price,
            entry_notional: candidate.entry_notional,
            entry_fee: candidate.entry_fee,
            entry_rebate: MoneyMicros::ZERO,
            entry_balance_rounding_cost: candidate.entry_balance_rounding_cost,
            private_revision: 0,
            peak_executable_bid: PriceMicros::ZERO,
            peak_liquidation_proceeds: MoneyMicros::ZERO,
            origin_liquidation_notional: MoneyMicros::ZERO,
            peak_liquidation_notional: MoneyMicros::ZERO,
            owned_leg_has_progressed: false,
            deadline_ms: candidate.deadline_ms,
            predicted_exit_average_price: candidate.predicted_exit_average_price,
        }
    }

    fn republish(
        state: &mut CausalMarketState,
        source_id: &str,
        version: u64,
        received_at_ns: u64,
        edit: impl FnOnce(&mut SourceSnapshot),
    ) {
        let mut source = state.sources[source_id].clone();
        source.version = version;
        source.received_at_ns = received_at_ns;
        edit(&mut source);
        state.publish(source);
    }

    #[test]
    fn frozen_registry_has_eleven_distinct_implementations() {
        let mut pointers = Vec::new();
        for id in frozen_strategy_ids() {
            let mut config = base_config(
                id,
                if id.starts_with("sol-") {
                    Asset::Sol
                } else if id.starts_with("doge-") {
                    Asset::Doge
                } else {
                    Asset::Btc
                },
            );
            config.strategy_id = id.to_owned();
            let strategy = create(config).unwrap();
            pointers.push(strategy.id());
        }
        pointers.sort_unstable();
        pointers.dedup();
        assert_eq!(pointers.len(), 11);
    }

    #[test]
    fn selected_three_abc_strategy_factory_is_fail_closed() {
        for (id, asset) in [
            ("btc-latency-rescue", Asset::Btc),
            ("doge-aggressive-extremum", Asset::Doge),
            ("sol-flow-exhaustion", Asset::Sol),
        ] {
            assert!(matches!(
                super::create(base_config(id, asset)),
                Err(StrategyError::RuntimeOwned(actual)) if actual == id
            ));
        }
    }

    #[test]
    fn every_registry_strategy_has_nonempty_rust_owned_ui_identity() {
        for id in all_ids() {
            let descriptor = mechanism_descriptor(id).unwrap();
            assert_eq!(descriptor.strategy_id, id);
            assert!(!descriptor.name.trim().is_empty(), "{id}");
            assert!(!descriptor.form.trim().is_empty(), "{id}");
            assert!(!descriptor.description.trim().is_empty(), "{id}");
        }
        assert!(mechanism_descriptor("not-a-strategy").is_none());
    }

    #[test]
    fn every_profile_reaches_exact_positive_catch_up_yes_and_no() {
        for id in frozen_strategy_ids() {
            let asset = if id.starts_with("sol-") {
                Asset::Sol
            } else if id.starts_with("doge-") {
                Asset::Doge
            } else {
                Asset::Btc
            };
            for (direction, expected_side) in [(1.0, TargetSide::Yes), (-1.0, TargetSide::No)] {
                let (_, _, decision) = reach_profile_catch_up(id, asset, direction);
                let candidate = decision.lifecycle.as_ref().unwrap();
                assert!(candidate.is_internally_consistent(), "{id}");
                assert_eq!(
                    candidate.expected_net,
                    candidate.computed_expected_net(),
                    "{id}"
                );
                assert!(candidate.expected_net.raw() > 0, "{id}");
                assert_eq!(
                    candidate.exit_basis,
                    LifecycleExitBasis::FutureExecutableBid
                );
                assert_eq!(candidate.side, expected_side);
                assert_eq!(decision.requested_quantity, Some(candidate.quantity));
                assert_eq!(decision.preferred_price, Some(candidate.entry_limit_price));
            }
        }
    }

    #[test]
    fn non_residual_btc_engines_cannot_turn_settlement_dislocation_into_catch_up() {
        let ids = [
            "btc-incremental-state",
            "btc-dual-clock",
            "btc-family-fusion",
            "btc-odds-catchup",
        ];
        for id in ids {
            for (yes_bid, no_bid, strike) in [("0.01", "0.97", 50.0), ("0.97", "0.01", 150.0)] {
                let mut strategy = create(lifecycle_config(id, Asset::Btc)).unwrap();
                let mut state = lifecycle_state(id, Asset::Btc, 0, 1.0);
                state.strike = Some(strike);
                for source_id in ["coinbase-spot", "kraken-spot"] {
                    republish(&mut state, source_id, 50, 1_000_000_000, |source| {
                        if let SourceValue::Spot { signed_flow, .. } = &mut source.value {
                            *signed_flow = 0.0;
                        }
                    });
                }
                let mut book = ExecutableBook::default();
                for (outcome, price) in [(Outcome::Yes, yes_bid), (Outcome::No, no_bid)] {
                    book.set_bid(
                        outcome,
                        PriceMicros::from_decimal(price).unwrap(),
                        QuantityCenticontracts::from_decimal("100.00").unwrap(),
                    )
                    .unwrap();
                }
                republish(
                    &mut state,
                    "kalshi-active-market",
                    50,
                    1_000_000_000,
                    |source| source.value = SourceValue::KalshiBook { book },
                );
                let decision = strategy.update(&state);
                assert_eq!(
                    decision.side,
                    TargetSide::Flat,
                    "{id} converted settlement disagreement into CatchUp with its named state zero: {}",
                    decision.reason
                );
                assert!(decision.lifecycle.is_none(), "{id}: {decision:?}");
                match id {
                    "btc-latency-rescue" => {
                        assert!(decision.reason.contains("impulse=0.000000"));
                        assert!(decision.reason.contains("turn=0.00000"));
                    }
                    "btc-incremental-state" => {
                        assert!(decision.reason.contains("innovation=0.00000"));
                    }
                    "btc-dual-clock" => {
                        assert!(decision.reason.contains("price innovation=0.000000"));
                    }
                    "btc-family-fusion" => {
                        assert!(decision.reason.contains("score=0.00000"));
                    }
                    "btc-odds-catchup" => {
                        assert!(decision.reason.contains("fast_net_utility=0"));
                        assert!(decision.reason.contains("slow_net_utility=0"));
                    }
                    _ => unreachable!(),
                }
            }
        }
    }

    #[test]
    fn btc_reference_zero_dislocation_cannot_borrow_its_settlement_candidate() {
        for (yes_bid, no_bid, strike) in [("0.01", "0.97", 50.0), ("0.97", "0.01", 150.0)] {
            let mut strategy =
                create(lifecycle_config("btc-reference-dislocation", Asset::Btc)).unwrap();
            let mut state = lifecycle_state("btc-reference-dislocation", Asset::Btc, 0, 1.0);
            state.strike = Some(strike);
            let mut book = ExecutableBook::default();
            for (outcome, price) in [(Outcome::Yes, yes_bid), (Outcome::No, no_bid)] {
                book.set_bid(
                    outcome,
                    PriceMicros::from_decimal(price).unwrap(),
                    QuantityCenticontracts::from_decimal("100.00").unwrap(),
                )
                .unwrap();
            }
            republish(
                &mut state,
                "kalshi-active-market",
                50,
                1_000_000_000,
                |source| source.value = SourceValue::KalshiBook { book },
            );
            let decision = strategy.update(&state);
            assert!(decision.reason.contains("reference dislocation=0.000000"));
            assert!(
                decision
                    .lifecycle
                    .as_ref()
                    .is_none_or(|candidate| candidate.kind != LifecycleKind::CatchUp),
                "zero reference dislocation borrowed settlement residual into CatchUp: {decision:?}"
            );
        }
    }

    #[test]
    fn every_profile_holds_exits_on_expiry_and_reverses_from_catch_up() {
        for id in frozen_strategy_ids() {
            let asset = if id.starts_with("sol-") {
                Asset::Sol
            } else if id.starts_with("doge-") {
                Asset::Doge
            } else {
                Asset::Btc
            };
            let (mut strategy, selected_state, entry) = reach_profile_catch_up(id, asset, 1.0);
            let entry_candidate = entry.lifecycle.as_ref().unwrap().clone();

            let mut held_state = selected_state.clone();
            held_state.now_ns = held_state.now_ns.saturating_add(1_000_000);
            held_state.wall_time_ms = held_state.wall_time_ms.saturating_add(1);
            held_state.account.yes_position = entry_candidate.quantity;
            held_state.account.owned_lifecycle = Some(owned(&entry_candidate));
            let hold = strategy.update(&held_state);
            assert_eq!(hold.side, TargetSide::Yes, "{id}: {}", hold.reason);
            assert!(hold.reason.contains("hold=true"), "{id}: {}", hold.reason);
            let hold_candidate = hold.lifecycle.as_ref().unwrap();
            assert_eq!(
                hold_candidate.candidate_id, entry_candidate.candidate_id,
                "{id}"
            );
            assert_eq!(
                hold_candidate.expected_net,
                hold_candidate.computed_expected_net(),
                "{id}"
            );

            let mut expired_state = held_state.clone();
            expired_state.wall_time_ms = entry_candidate.deadline_ms;
            let expired = strategy.update(&expired_state);
            assert_eq!(
                expired.side,
                TargetSide::Flat,
                "{id} silently renewed an expired lifecycle: {}",
                expired.reason
            );

            let mut advanced_expiry = lifecycle_state(id, asset, 20, 1.0);
            advanced_expiry.wall_time_ms = entry_candidate.deadline_ms.saturating_add(1);
            advanced_expiry.account.yes_position = entry_candidate.quantity;
            advanced_expiry.account.owned_lifecycle = Some(owned(&entry_candidate));
            let advanced = strategy.update(&advanced_expiry);
            assert_eq!(
                advanced.side,
                TargetSide::Flat,
                "{id} renewed an expired CatchUp after a source-version advance: {}",
                advanced.reason
            );

            let mut opposite_at_expiry = lifecycle_state(id, asset, 21, -1.0);
            opposite_at_expiry.wall_time_ms = entry_candidate.deadline_ms.saturating_add(1);
            opposite_at_expiry.account.yes_position = entry_candidate.quantity;
            opposite_at_expiry.account.owned_lifecycle = Some(owned(&entry_candidate));
            let opposite = strategy.update(&opposite_at_expiry);
            assert_eq!(
                opposite.side,
                TargetSide::Flat,
                "{id} selected an opposite lifecycle before the expired exposure was Flat: {}",
                opposite.reason
            );

            let (mut reversal_strategy, _, reversal_entry) = reach_profile_catch_up(id, asset, 1.0);
            let reversal_owned = reversal_entry.lifecycle.as_ref().unwrap().clone();
            let mut reversed = None;
            let mut last_reversal_attempt = None;
            for step in 10..=15 {
                let mut state = lifecycle_state(id, asset, step, -1.0);
                state.wall_time_ms = reversal_owned.deadline_ms.saturating_sub(1);
                // Force the economic reversal rather than merely a crypto
                // price reversal: the causal crypto/reference state points
                // down while Kalshi still prices roughly 60% YES. NO is
                // therefore executable near 41 cents if the named engine
                // forecasts odds convergence strongly enough after costs.
                republish(
                    &mut state,
                    "kalshi-active-market",
                    100 + step,
                    1_000_000_000_u64.saturating_add(step.saturating_mul(100_000_000)),
                    |source| {
                        let mut book = ExecutableBook::default();
                        // Reference Dislocation has an independently valued
                        // Settle candidate. Keep settlement near break-even
                        // there so the reversal row cannot pass through the
                        // settlement-only branch; its separate dislocation
                        // forecast must make the CatchUp reversal positive.
                        let (yes_bid, no_bid) = if id == "btc-reference-dislocation" {
                            ("0.49", "0.49")
                        } else if id == "btc-execution-owner" {
                            ("0.79", "0.19")
                        } else if matches!(id, "doge-lean-forecaster" | "doge-aggressive-extremum")
                        {
                            ("0.899", "0.099")
                        } else if id == "sol-flow-exhaustion" {
                            ("0.949", "0.049")
                        } else {
                            ("0.59", "0.39")
                        };
                        book.set_bid(
                            Outcome::Yes,
                            PriceMicros::from_decimal(yes_bid).unwrap(),
                            QuantityCenticontracts::from_decimal("100.00").unwrap(),
                        )
                        .unwrap();
                        book.set_bid(
                            Outcome::No,
                            PriceMicros::from_decimal(no_bid).unwrap(),
                            QuantityCenticontracts::from_decimal("100.00").unwrap(),
                        )
                        .unwrap();
                        source.value = SourceValue::KalshiBook { book };
                    },
                );
                state.account.yes_position = reversal_owned.quantity;
                state.account.owned_lifecycle = Some(owned(&reversal_owned));
                let decision = reversal_strategy.update(&state);
                if decision.side == TargetSide::No
                    && decision
                        .lifecycle
                        .as_ref()
                        .is_some_and(|candidate| candidate.kind == LifecycleKind::CatchUp)
                {
                    reversed = Some(decision);
                    break;
                }
                last_reversal_attempt = Some(decision);
            }
            let reversal = reversed.unwrap_or_else(|| {
                panic!("{id} never selected NO reversal: {last_reversal_attempt:?}")
            });
            assert!(reversal.expected_net.raw() > 0, "{id}");
            let reversal_candidate = reversal.lifecycle.as_ref().unwrap();
            assert_eq!(
                reversal_candidate.expected_net,
                reversal_candidate.computed_expected_net(),
                "{id} reversal identity"
            );
        }
    }

    #[test]
    fn every_profile_interval_reset_discards_old_target_state_and_relearns_both_sides() {
        for id in frozen_strategy_ids() {
            let asset = if id.starts_with("sol-") {
                Asset::Sol
            } else if id.starts_with("doge-") {
                Asset::Doge
            } else {
                Asset::Btc
            };
            let (mut strategy, _, old_entry) = reach_profile_catch_up(id, asset, 1.0);
            let old_candidate_id = old_entry.lifecycle.as_ref().unwrap().candidate_id.clone();
            strategy.reset_interval();

            let reset_baseline = strategy.update(&lifecycle_state(id, asset, 0, -1.0));
            assert!(
                reset_baseline
                    .lifecycle
                    .as_ref()
                    .is_none_or(|candidate| candidate.candidate_id != old_candidate_id),
                "{id} replayed a pre-rollover candidate"
            );

            let mut relearned_no = None;
            for step in 1..=5 {
                let decision = strategy.update(&lifecycle_state(id, asset, step, -1.0));
                if decision.side == TargetSide::No
                    && decision
                        .lifecycle
                        .as_ref()
                        .is_some_and(|candidate| candidate.kind == LifecycleKind::CatchUp)
                {
                    relearned_no = Some(decision);
                    break;
                }
            }
            assert!(
                relearned_no.is_some(),
                "{id} did not relearn NO after reset"
            );
        }
    }

    #[test]
    fn every_profile_goes_flat_when_exact_venue_fees_erase_the_opportunity() {
        let prohibitive = kalshi_runtime::FeeSchedule {
            taker_rate_bps: kalshi_runtime::fees::DEFAULT_TAKER_RATE_BPS,
            multiplier_micros: kalshi_runtime::fees::ONE_MULTIPLIER_MICROS * 100,
        };
        for id in frozen_strategy_ids() {
            let asset = if id.starts_with("sol-") {
                Asset::Sol
            } else if id.starts_with("doge-") {
                Asset::Doge
            } else {
                Asset::Btc
            };
            let mut strategy = create(lifecycle_config(id, asset)).unwrap();
            strategy.set_fee_schedule(prohibitive);
            strategy.update(&lifecycle_state(id, asset, 0, 1.0));
            for step in 1..=5 {
                let decision = strategy.update(&lifecycle_state(id, asset, step, 1.0));
                assert_eq!(
                    decision.side,
                    TargetSide::Flat,
                    "{id} ignored exact venue costs: {}",
                    decision.reason
                );
                assert!(decision.lifecycle.is_none(), "{id}");
            }
        }
    }

    #[test]
    fn an_inactive_strategy_cannot_satisfy_the_lifecycle_contract() {
        for id in frozen_strategy_ids() {
            let asset = if id.starts_with("sol-") {
                Asset::Sol
            } else if id.starts_with("doge-") {
                Asset::Doge
            } else {
                Asset::Btc
            };
            for direction in [1.0, -1.0] {
                let mut config = lifecycle_config(id, asset);
                config.inactive_forecast_test_double = true;
                let mut inactive = create(config).unwrap();
                assert!(
                    try_reach_profile_catch_up(inactive.as_mut(), id, asset, direction).is_err(),
                    "production registry module with inactive forecast satisfied {id} direction {direction}"
                );
            }
        }
    }

    #[test]
    fn every_strategy_fixture_responds_to_a_causal_state_change() {
        for id in frozen_strategy_ids() {
            let asset = if id.starts_with("sol-") {
                Asset::Sol
            } else if id.starts_with("doge-") {
                Asset::Doge
            } else {
                Asset::Btc
            };
            let mut config = base_config(id, asset);
            config
                .required_sources
                .extend(["solana-mainnet-rpc", "route-quotes", "marked-flow"].map(str::to_owned));
            let mut strategy = create(config).unwrap();
            strategy.update(&fixture_state(asset, false));
            let before = strategy.alpha_digest();
            strategy.update(&fixture_state(asset, true));
            assert_ne!(
                before,
                strategy.alpha_digest(),
                "strategy {id} did not respond to the causal fixture shock"
            );
        }
    }

    #[test]
    fn stale_required_sources_are_not_treated_as_ready() {
        let mut state = fixture_state(Asset::Btc, false);
        state.sources.get_mut("coinbase-spot").unwrap().status = SourceStatus::Stale;
        assert_eq!(
            missing_required(&state, &base_config("btc-latency-rescue", Asset::Btc)),
            Some("coinbase-spot".to_owned())
        );
        let source = state.sources.get_mut("coinbase-spot").unwrap();
        source.status = SourceStatus::Ready;
        source.value = SourceValue::Heartbeat;
        assert_eq!(
            missing_required(&state, &base_config("btc-latency-rescue", Asset::Btc)),
            Some("coinbase-spot".to_owned())
        );
    }

    #[test]
    fn stale_mandatory_input_cannot_mutate_any_strategy_alpha() {
        for id in frozen_strategy_ids() {
            let asset = if id.starts_with("sol-") {
                Asset::Sol
            } else if id.starts_with("doge-") {
                Asset::Doge
            } else {
                Asset::Btc
            };
            let mut strategy = create(base_config(id, asset)).unwrap();
            strategy.update(&fixture_state(asset, false));
            let before = strategy.alpha_digest();
            let mut stale = fixture_state(asset, true);
            stale.sources.get_mut("coinbase-spot").unwrap().status = SourceStatus::Stale;
            let decision = strategy.update(&stale);
            assert_eq!(decision.side, TargetSide::Flat, "{id} did not fail closed");
            assert_eq!(
                strategy.alpha_digest(),
                before,
                "{id} mutated alpha from stale mandatory evidence"
            );
        }
    }

    #[test]
    fn optional_source_weight_fades_to_zero_at_its_age_limit() {
        let mut state = fixture_state(Asset::Sol, false);
        let mut config = base_config("sol-oracle-imitation", Asset::Sol);
        config
            .source_max_age_ms
            .insert("solana-mainnet-rpc".to_owned(), 1_000);
        assert_eq!(freshness_weight(&state, &config, "solana-mainnet-rpc"), 1.0);

        state.now_ns += 500_000_000;
        assert!((freshness_weight(&state, &config, "solana-mainnet-rpc") - 0.5).abs() < 1e-12);
        state.now_ns += 500_000_000;
        assert_eq!(freshness_weight(&state, &config, "solana-mainnet-rpc"), 0.0);

        state.now_ns = 1_000_000_000;
        state.sources.get_mut("solana-mainnet-rpc").unwrap().status = SourceStatus::Stale;
        assert_eq!(freshness_weight(&state, &config, "solana-mainnet-rpc"), 0.0);
        assert_eq!(freshness_weight(&state, &config, "not-produced"), 0.0);
    }

    #[test]
    fn sol_oracle_optional_rpc_fades_to_neutral_without_a_readiness_gate() {
        fn score(decision: &bot_domain::TargetDecision) -> f64 {
            decision
                .reason
                .split("score=")
                .nth(1)
                .and_then(|tail| tail.split(';').next())
                .unwrap()
                .parse()
                .unwrap()
        }

        let mut config = base_config("sol-oracle-imitation", Asset::Sol);
        config
            .source_max_age_ms
            .insert("solana-mainnet-rpc".to_owned(), 1_000);
        let mut strategy = create(config).unwrap();
        strategy.update(&fixture_state(Asset::Sol, false));

        let fresh_state = fixture_state(Asset::Sol, true);
        let fresh = strategy.update(&fresh_state);
        let mut midpoint_state = fresh_state.clone();
        midpoint_state.now_ns = midpoint_state.now_ns.saturating_add(500_000_000);
        let midpoint = strategy.update(&midpoint_state);
        let mut expired_state = fresh_state.clone();
        expired_state.now_ns = expired_state.now_ns.saturating_add(1_000_000_000);
        let expired = strategy.update(&expired_state);
        let expired_digest = strategy.alpha_digest();

        let mut absent_state = expired_state;
        absent_state.sources.remove("solana-mainnet-rpc");
        absent_state
            .source_publication_ns
            .remove("solana-mainnet-rpc");
        let absent = strategy.update(&absent_state);

        let fresh_score = score(&fresh);
        let midpoint_score = score(&midpoint);
        let expired_score = score(&expired);
        assert_ne!(fresh_score, expired_score);
        assert!(
            midpoint_score >= fresh_score.min(expired_score)
                && midpoint_score <= fresh_score.max(expired_score),
            "optional RPC influence did not decay smoothly: fresh={fresh_score}, midpoint={midpoint_score}, expired={expired_score}"
        );
        assert_eq!(expired_score, score(&absent));
        assert_eq!(expired_digest, strategy.alpha_digest());
        for decision in [&fresh, &midpoint, &expired, &absent] {
            assert!(decision.reason.contains("fixed oracle imitation score="));
            assert!(!decision.reason.contains("mandatory source"));
            assert!(!decision.reason.contains("waiting for"));
        }
    }

    #[test]
    fn sol_oracle_unconfigured_route_is_neutral_and_cannot_inject_a_prior() {
        let mut absent_baseline = fixture_state(Asset::Sol, false);
        absent_baseline.sources.remove("route-quotes");
        let mut absent_shock = fixture_state(Asset::Sol, true);
        absent_shock.sources.remove("route-quotes");
        let mut absent = create(base_config("sol-oracle-imitation", Asset::Sol)).unwrap();
        let mut injected = create(base_config("sol-oracle-imitation", Asset::Sol)).unwrap();
        absent.update(&absent_baseline);
        injected.update(&fixture_state(Asset::Sol, false));
        let absent_decision = absent.update(&absent_shock);
        let injected_decision = injected.update(&fixture_state(Asset::Sol, true));
        assert_eq!(absent.alpha_digest(), injected.alpha_digest());
        assert_eq!(absent_decision.lifecycle, injected_decision.lifecycle);
        assert!(
            absent_decision
                .reason
                .contains("graph_coverage=neutral-no-route")
        );
        assert!(
            injected_decision
                .reason
                .contains("graph_coverage=neutral-no-route")
        );
    }

    #[test]
    fn every_strategy_emits_a_named_output_level_explanation() {
        let cases = [
            (
                "btc-incremental-state",
                Asset::Btc,
                "incremental dependency graph",
            ),
            ("btc-dual-clock", Asset::Btc, "dual-clock price innovation"),
            (
                "btc-execution-owner",
                Asset::Btc,
                "executable response residual",
            ),
            ("btc-family-fusion", Asset::Btc, "family median fusion"),
            ("btc-odds-catchup", Asset::Btc, "two-horizon odds catch-up"),
            (
                "btc-reference-dislocation",
                Asset::Btc,
                "reference dislocation",
            ),
            (
                "doge-lean-forecaster",
                Asset::Doge,
                "DOGE lean constituent RLS",
            ),
            (
                "sol-corrected-transfer",
                Asset::Sol,
                "corrected transfer residual",
            ),
            ("sol-hybrid-slot", Asset::Sol, "hybrid slot price_signal"),
            ("sol-liquidity-graph", Asset::Sol, "liquidity graph tension"),
            (
                "sol-oracle-imitation",
                Asset::Sol,
                "fixed oracle imitation score",
            ),
        ];
        for (id, asset, marker) in cases {
            let mut strategy = create(base_config(id, asset)).unwrap();
            strategy.update(&fixture_state(asset, false));
            let decision = strategy.update(&fixture_state(asset, true));
            assert!(
                decision.reason.contains(marker),
                "{id}: {}",
                decision.reason
            );
            assert!(
                decision.gross_edge.is_finite(),
                "{id} emitted a non-finite edge"
            );
            match decision.lifecycle.as_ref().map(|candidate| candidate.kind) {
                Some(LifecycleKind::CatchUp) | None => assert!(
                    decision.horizon_ms <= 1_000,
                    "{id} emitted an unbounded CatchUp horizon"
                ),
                Some(LifecycleKind::Settle) => assert!(
                    decision.horizon_ms <= 60_000,
                    "{id} emitted a Settle horizon beyond close"
                ),
                Some(LifecycleKind::SwingLeg) => assert_eq!(
                    decision.horizon_ms, 0,
                    "{id} emitted a fixed horizon for a structural swing leg"
                ),
            }
        }
    }

    #[test]
    fn every_named_mechanism_ablation_changes_forecast_and_selected_target() {
        let cases = [
            ("btc-incremental-state", Asset::Btc, "decay"),
            ("btc-dual-clock", Asset::Btc, "fast_weight"),
            ("btc-execution-owner", Asset::Btc, "execution_penalty"),
            ("btc-family-fusion", Asset::Btc, "disagreement_penalty"),
            ("btc-odds-catchup", Asset::Btc, "catchup_gain"),
            ("btc-reference-dislocation", Asset::Btc, "reference_weight"),
            ("doge-lean-forecaster", Asset::Doge, "lean_gain"),
            ("sol-corrected-transfer", Asset::Sol, "transfer_gain"),
            ("sol-hybrid-slot", Asset::Sol, "slot_gain"),
            ("sol-liquidity-graph", Asset::Sol, "graph_gain"),
            ("sol-oracle-imitation", Asset::Sol, "imitation_gain"),
        ];
        for (id, asset, parameter) in cases {
            let mut off_config = lifecycle_config(id, asset);
            off_config.params.insert(parameter.to_owned(), 0.0);
            let mut on_config = lifecycle_config(id, asset);
            on_config.params.insert(parameter.to_owned(), 3.0);
            let mut off = create(off_config).unwrap();
            let mut on = create(on_config).unwrap();
            let mut forecast_changed = false;
            let mut selected_target_changed = false;
            let mut last_targets = None;
            for step in 0..=5 {
                // Keep the ablation away from probability clamps: the lifecycle
                // matrix uses full shocks to prove reachability, while this row
                // must preserve enough headroom to observe forecast sensitivity.
                let ablation_shock = match id {
                    "btc-reference-dislocation" => 1.0,
                    // The dual-clock innovation is intentionally translated
                    // into odds at high gain. Use a sub-basis-point causal
                    // move so the ablation is observed before the probability
                    // boundary, rather than letting both forecasts clamp.
                    "btc-dual-clock" => 0.05,
                    _ => 0.2,
                };
                let state = lifecycle_state(id, asset, step, ablation_shock);
                let off_decision = off.update(&state);
                let on_decision = on.update(&state);
                forecast_changed |= off.alpha_digest() != on.alpha_digest();
                selected_target_changed |= off_decision.side != on_decision.side
                    || off_decision.requested_quantity != on_decision.requested_quantity
                    || off_decision.preferred_price != on_decision.preferred_price
                    || off_decision.expected_net != on_decision.expected_net
                    || off_decision.horizon_ms != on_decision.horizon_ms
                    || off_decision.lifecycle != on_decision.lifecycle;
                last_targets = Some((off_decision, on_decision));
            }
            assert!(
                forecast_changed,
                "{id} mechanism ablation {parameter}=0 did not change its intermediate forecast"
            );
            assert!(
                selected_target_changed,
                "{id} mechanism ablation {parameter}=0 never reached the selected target contract: {last_targets:?}"
            );
        }
    }

    #[test]
    fn decision_quantity_is_cost_aware_and_optimizes_within_visible_liquidity() {
        let mut state = fixture_state(Asset::Btc, false);
        state
            .kalshi_book
            .set_bid(
                Outcome::No,
                PriceMicros::from_decimal("0.40").unwrap(),
                QuantityCenticontracts::from_decimal("0.25").unwrap(),
            )
            .unwrap();
        let mut config = base_config("btc-latency-rescue", Asset::Btc);
        config.preferred_funds = bot_domain::MoneyMicros::from_decimal("100").unwrap();
        config.economic_margin_per_contract = 0.0;
        let decision = make_catch_up_decision(&config, &state, 0.90, 250, 0.0, "cost fixture");
        assert_eq!(
            decision.requested_quantity,
            Some(QuantityCenticontracts::from_decimal("0.21").unwrap())
        );
        assert!(decision.requested_quantity.unwrap().raw() <= 25);
        assert!(decision.expected_net.raw() > 0);
    }

    #[test]
    fn decision_fails_closed_when_exchange_costs_erase_the_edge() {
        let state = fixture_state(Asset::Btc, false);
        let mut config = base_config("btc-latency-rescue", Asset::Btc);
        config.economic_margin_per_contract = 0.0;
        let decision =
            make_catch_up_decision(&config, &state, 0.605, 250, 0.0, "cost-erased fixture");
        assert_eq!(decision.side, TargetSide::Flat);
        assert!(decision.reason.contains("no lifecycle candidate"));
    }

    #[test]
    fn whole_cent_entry_debit_can_erase_a_fractional_positive_unrounded_edge() {
        let mut state = fixture_state(Asset::Btc, false);
        state.quantity_step = QuantityCenticontracts::from_decimal("0.01").unwrap();
        let mut book = ExecutableBook::default();
        for (outcome, price) in [(Outcome::Yes, "0.40"), (Outcome::No, "0.49")] {
            book.set_bid(
                outcome,
                PriceMicros::from_decimal(price).unwrap(),
                QuantityCenticontracts::from_decimal("0.01").unwrap(),
            )
            .unwrap();
        }
        state.kalshi_book = book;
        let mut config = base_config("btc-latency-rescue", Asset::Btc);
        config.economic_margin_per_contract = 0.0;

        let candidates = super::build_catch_up_candidates(
            &config,
            &state,
            PriceMicros::from_decimal("0.60").unwrap(),
            PriceMicros::from_decimal("0.40").unwrap(),
            250,
            0.0,
        );
        let fractional = candidates
            .iter()
            .find(|candidate| {
                candidate.side == TargetSide::Yes
                    && candidate.quantity == QuantityCenticontracts::from_decimal("0.01").unwrap()
            })
            .unwrap();
        let unrounded_net = fractional
            .predicted_exit_notional
            .raw()
            .saturating_sub(fractional.entry_notional.raw())
            .saturating_sub(fractional.entry_fee.raw())
            .saturating_sub(fractional.exit_fee.raw());
        assert!(unrounded_net > 0);
        assert!(fractional.entry_balance_rounding_cost > MoneyMicros::ZERO);
        assert!(fractional.expected_net < MoneyMicros::ZERO);
        assert_eq!(fractional.expected_net, fractional.computed_expected_net());

        let decision = super::catch_up_bid_decision(
            &config,
            &state,
            0.60,
            0.40,
            250,
            0.0,
            "whole-cent debit fixture",
        );
        assert_eq!(decision.side, TargetSide::Flat, "{decision:?}");
    }

    #[test]
    fn uncertainty_and_economic_margin_scale_separately_with_exact_quantity() {
        let state = fixture_state(Asset::Btc, false);
        let mut config = base_config("btc-latency-rescue", Asset::Btc);
        config.preferred_funds = MoneyMicros::from_decimal("100.00").unwrap();
        config.economic_margin_per_contract = 0.003;
        config.fees = kalshi_runtime::FeeSchedule {
            taker_rate_bps: 0,
            multiplier_micros: kalshi_runtime::fees::ONE_MULTIPLIER_MICROS,
        };
        let candidates = super::build_catch_up_candidates(
            &config,
            &state,
            PriceMicros::from_decimal("0.70").unwrap(),
            PriceMicros::from_decimal("0.30").unwrap(),
            250,
            0.004,
        );
        let find = |quantity: &str| {
            candidates
                .iter()
                .find(|candidate| {
                    candidate.side == TargetSide::Yes
                        && candidate.quantity
                            == QuantityCenticontracts::from_decimal(quantity).unwrap()
                })
                .unwrap()
        };
        let one = find("1.00");
        let two = find("2.00");
        assert_eq!(one.uncertainty_cost, MoneyMicros::from_raw(4_000));
        assert_eq!(two.uncertainty_cost, MoneyMicros::from_raw(8_000));
        assert_eq!(one.economic_margin_cost, MoneyMicros::from_raw(3_000));
        assert_eq!(two.economic_margin_cost, MoneyMicros::from_raw(6_000));
        assert_eq!(one.expected_net, one.computed_expected_net());
        assert_eq!(two.expected_net, two.computed_expected_net());
        assert_eq!(two.expected_net.raw(), one.expected_net.raw() * 2);
    }

    #[test]
    fn decision_uses_the_live_quantity_increment_and_fee_rounded_debit() {
        let mut state = fixture_state(Asset::Btc, false);
        state.quantity_step = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let mut config = base_config("btc-latency-rescue", Asset::Btc);
        config.economic_margin_per_contract = 0.0;
        let decision =
            make_catch_up_decision(&config, &state, 0.90, 250, 0.0, "quantity-step fixture");
        assert_eq!(decision.side, TargetSide::Flat);
        assert!(decision.reason.contains("no lifecycle candidate"));

        state.quantity_step = QuantityCenticontracts::from_decimal("0.01").unwrap();
        let decision =
            make_catch_up_decision(&config, &state, 0.90, 250, 0.0, "fractional fixture");
        let expected = execution_owner::size_for_spend(
            config.preferred_funds,
            config.preferred_funds,
            decision.preferred_price.unwrap(),
            state.quantity_step,
            QuantityCenticontracts::from_decimal("100").unwrap(),
            config.fees,
        );
        assert_eq!(decision.requested_quantity, Some(expected.quantity));
        assert!(expected.estimated_debit <= config.preferred_funds);
    }

    #[test]
    fn decision_math_is_symmetric_between_yes_and_no() {
        let state = fixture_state(Asset::Btc, false);
        let mut config = base_config("btc-latency-rescue", Asset::Btc);
        config.economic_margin_per_contract = 0.0;
        let yes = make_catch_up_decision(&config, &state, 0.90, 250, 0.0, "YES symmetry fixture");
        let no = make_catch_up_decision(&config, &state, 0.10, 250, 0.0, "NO symmetry fixture");
        assert_eq!(yes.side, TargetSide::Yes);
        assert_eq!(no.side, TargetSide::No);
        assert_eq!(yes.preferred_price, no.preferred_price);
        assert_eq!(yes.requested_quantity, no.requested_quantity);
        assert_eq!(yes.expected_net, no.expected_net);
        assert!((yes.gross_edge - no.gross_edge).abs() < 1e-12);
    }

    #[test]
    fn held_position_is_compared_with_its_executable_exit_not_a_new_entry_ask() {
        let mut state = fixture_state(Asset::Btc, false);
        state.account.yes_position = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let mut config = base_config("btc-execution-owner", Asset::Btc);
        config.economic_margin_per_contract = 0.0;
        config.preferred_funds = MoneyMicros::from_decimal("10").unwrap();
        state.account.owned_lifecycle = Some(OwnedLifecycle {
            candidate_id: "existing-catch-up".to_owned(),
            structural_identity: None,
            kind: LifecycleKind::CatchUp,
            exit_basis: LifecycleExitBasis::FutureExecutableBid,
            side: TargetSide::Yes,
            quantity: QuantityCenticontracts::from_decimal("1.00").unwrap(),
            entry_time_in_force: EntryTimeInForce::GoodTillCanceled,
            entry_debit: MoneyMicros::from_decimal("0.50").unwrap(),
            entry_average_price: PriceMicros::from_decimal("0.50").unwrap(),
            entry_notional: MoneyMicros::from_decimal("0.50").unwrap(),
            entry_fee: MoneyMicros::ZERO,
            entry_rebate: MoneyMicros::ZERO,
            entry_balance_rounding_cost: MoneyMicros::ZERO,
            private_revision: 0,
            peak_executable_bid: PriceMicros::from_decimal("0.50").unwrap(),
            peak_liquidation_proceeds: MoneyMicros::ZERO,
            origin_liquidation_notional: MoneyMicros::ZERO,
            peak_liquidation_notional: MoneyMicros::ZERO,
            owned_leg_has_progressed: false,
            deadline_ms: 2_000,
            predicted_exit_average_price: PriceMicros::from_decimal("0.60").unwrap(),
        });

        let hold = make_catch_up_decision(&config, &state, 0.80, 250, 0.0, "hold fixture");
        assert_eq!(hold.side, TargetSide::Yes);
        assert!(hold.reason.contains("hold=true"));
        assert_eq!(
            hold.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert!(hold.expected_net.raw() > 0);

        let switch = make_catch_up_decision(&config, &state, 0.10, 250, 0.0, "switch fixture");
        assert_eq!(switch.side, TargetSide::No);
        assert!(switch.expected_net.raw() > hold.expected_net.raw());
    }

    #[test]
    fn multi_level_hold_walk_anchors_on_forecast_top_not_forecast_average() {
        let mut state = fixture_state(Asset::Btc, false);
        state.quantity_step = QuantityCenticontracts::from_decimal("1.00").unwrap();
        let mut book = ExecutableBook::default();
        for (outcome, price) in [
            (Outcome::Yes, "0.40"),
            (Outcome::Yes, "0.30"),
            (Outcome::No, "0.50"),
            (Outcome::No, "0.40"),
        ] {
            book.set_bid(
                outcome,
                PriceMicros::from_decimal(price).unwrap(),
                QuantityCenticontracts::from_decimal("1.00").unwrap(),
            )
            .unwrap();
        }
        state.kalshi_book = book;
        let mut config = base_config("btc-execution-owner", Asset::Btc);
        config.preferred_funds = MoneyMicros::from_decimal("10.00").unwrap();
        config.fees = kalshi_runtime::FeeSchedule {
            taker_rate_bps: 0,
            multiplier_micros: kalshi_runtime::fees::ONE_MULTIPLIER_MICROS,
        };
        let candidates = super::build_catch_up_candidates(
            &config,
            &state,
            PriceMicros::from_decimal("0.70").unwrap(),
            PriceMicros::from_decimal("0.30").unwrap(),
            250,
            0.0,
        );
        let fresh = candidates
            .iter()
            .find(|candidate| {
                candidate.side == TargetSide::Yes
                    && candidate.quantity == QuantityCenticontracts::from_decimal("2.00").unwrap()
            })
            .unwrap();
        state.account.yes_position = fresh.quantity;
        state.account.owned_lifecycle = Some(OwnedLifecycle::from(fresh));
        let hold = super::hold_candidate(&config, &state, fresh).unwrap();
        assert_eq!(
            hold.predicted_exit_top_price,
            PriceMicros::from_decimal("0.70").unwrap()
        );
        assert_eq!(
            hold.predicted_exit_average_price,
            PriceMicros::from_decimal("0.65").unwrap()
        );
        assert_eq!(hold.expected_net, hold.computed_expected_net());
    }

    #[test]
    #[cfg(any())]
    fn dossier_btc_latency_retains_a_spot_impulse_across_a_book_only_update() {
        let mut strategy = create(base_config("btc-latency-rescue", Asset::Btc)).unwrap();
        strategy.update(&fixture_state(Asset::Btc, false));
        let shock = fixture_state(Asset::Btc, true);
        strategy.update(&shock);
        let mut book_only = shock.clone();
        book_only.now_ns = 2_100_000_000;
        republish(
            &mut book_only,
            "kalshi-active-market",
            3,
            2_100_000_000,
            |_| {},
        );
        let decision = strategy.update(&book_only);
        assert!(decision.reason.contains("latency catch-up impulse="));
        assert!(
            !decision
                .reason
                .contains("latency catch-up impulse=0.000000")
        );
    }

    #[test]
    #[cfg(any())]
    fn dossier_btc_latency_ingress_age_changes_the_selected_catch_up_target() {
        let baseline = lifecycle_state("btc-latency-rescue", Asset::Btc, 0, 0.02);
        let fresh_state = lifecycle_state("btc-latency-rescue", Asset::Btc, 1, 0.02);
        let mut aged_state = fresh_state.clone();
        for id in ["coinbase-spot", "kraken-spot"] {
            aged_state.sources.get_mut(id).unwrap().received_at_ns =
                aged_state.now_ns.saturating_sub(200_000_000);
        }
        let mut fresh = create(lifecycle_config("btc-latency-rescue", Asset::Btc)).unwrap();
        let mut aged = create(lifecycle_config("btc-latency-rescue", Asset::Btc)).unwrap();
        fresh.update(&baseline);
        aged.update(&baseline);
        let fresh_decision = fresh.update(&fresh_state);
        let aged_decision = aged.update(&aged_state);

        assert_eq!(fresh_decision.side, TargetSide::Yes);
        assert_eq!(aged_decision.side, TargetSide::Flat);
        assert_eq!(
            fresh_decision.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert!(aged_decision.lifecycle.is_none());
        assert_ne!(fresh.alpha_digest(), aged.alpha_digest());
        assert_ne!(fresh_decision.lifecycle, aged_decision.lifecycle);
        assert!(fresh_decision.expected_net > aged_decision.expected_net);
    }

    #[test]
    #[cfg(any())]
    fn dossier_btc_latency_causal_turn_changes_the_selected_target() {
        let mut without_turn = lifecycle_config("btc-latency-rescue", Asset::Btc);
        without_turn.params.insert("arrival_weight".to_owned(), 0.0);
        without_turn.params.insert("turn_weight".to_owned(), 0.0);
        let mut with_turn = lifecycle_config("btc-latency-rescue", Asset::Btc);
        with_turn.params.insert("arrival_weight".to_owned(), 0.0);
        with_turn.params.insert("turn_weight".to_owned(), 3.0);
        let mut without_turn = create(without_turn).unwrap();
        let mut with_turn = create(with_turn).unwrap();

        let baseline = lifecycle_state("btc-latency-rescue", Asset::Btc, 0, 0.0);
        let decline = lifecycle_state("btc-latency-rescue", Asset::Btc, 1, -0.2);
        let rebound = lifecycle_state("btc-latency-rescue", Asset::Btc, 2, 0.2);
        for state in [&baseline, &decline] {
            without_turn.update(state);
            with_turn.update(state);
        }
        let ablated = without_turn.update(&rebound);
        let live = with_turn.update(&rebound);

        assert!(live.reason.contains("turn="), "{}", live.reason);
        assert_ne!(without_turn.alpha_digest(), with_turn.alpha_digest());
        assert_ne!(ablated.lifecycle, live.lifecycle);
        assert!(live.expected_net > ablated.expected_net);
    }

    #[test]
    fn dossier_btc_incremental_ignores_non_dependency_versions() {
        let mut strategy = create(base_config("btc-incremental-state", Asset::Btc)).unwrap();
        strategy.update(&fixture_state(Asset::Btc, false));
        let shock = fixture_state(Asset::Btc, true);
        strategy.update(&shock);
        let before = strategy.alpha_digest();
        let mut optional_only = shock.clone();
        optional_only.now_ns = 2_100_000_000;
        republish(&mut optional_only, "route-quotes", 3, 2_100_000_000, |_| {});
        strategy.update(&optional_only);
        assert_eq!(strategy.alpha_digest(), before);
    }

    #[test]
    fn dossier_btc_incremental_tracks_each_member_of_a_same_family() {
        let mut strategy = create(lifecycle_config("btc-incremental-state", Asset::Btc)).unwrap();
        let mut state = lifecycle_state("btc-incremental-state", Asset::Btc, 0, 1.0);
        republish(&mut state, "coinbase-spot", 100, 1_000_000_000, |_| {});
        strategy.update(&state);
        let baseline_digest = strategy.alpha_digest();
        let mut selected = None;
        for step in 1..=6_u64 {
            state.now_ns = 1_000_000_000 + step * 100_000_000;
            state.wall_time_ms = 1_000 + i64::try_from(step * 100).unwrap();
            let received_at_ns = state.now_ns;
            let kraken = 100.0 * (0.035 * step as f64).exp();
            republish(
                &mut state,
                "kraken-spot",
                step + 1,
                received_at_ns,
                |source| {
                    if let SourceValue::Spot {
                        price, bid, ask, ..
                    } = &mut source.value
                    {
                        *price = kraken;
                        *bid = Some(kraken * 0.9999);
                        *ask = Some(kraken * 1.0001);
                    }
                },
            );
            let decision = strategy.update(&state);
            assert!(
                decision.reason.contains("family_changes=1"),
                "same-family member version was hidden at step {step}: {}",
                decision.reason
            );
            if decision.side == TargetSide::Yes
                && decision
                    .lifecycle
                    .as_ref()
                    .is_some_and(|candidate| candidate.kind == LifecycleKind::CatchUp)
            {
                selected = Some(decision);
                break;
            }
        }
        assert_ne!(strategy.alpha_digest(), baseline_digest);
        assert!(
            selected.is_some(),
            "same-family Kraken changes never reached the production target"
        );
    }

    #[test]
    fn dossier_btc_dual_clock_penalizes_source_receive_divergence() {
        let baseline = fixture_state(Asset::Btc, false);
        let mut aligned_state = fixture_state(Asset::Btc, true);
        for id in ["coinbase-spot", "kraken-spot"] {
            aligned_state.sources.get_mut(id).unwrap().source_time_ms = Some(2_000);
        }
        let divergent_state = fixture_state(Asset::Btc, true);
        let mut aligned = create(base_config("btc-dual-clock", Asset::Btc)).unwrap();
        let mut divergent = create(base_config("btc-dual-clock", Asset::Btc)).unwrap();
        aligned.update(&baseline);
        divergent.update(&baseline);
        let aligned_decision = aligned.update(&aligned_state);
        let divergent_decision = divergent.update(&divergent_state);
        assert!(aligned_decision.reason.contains("clock_consistency=1.000"));
        assert_ne!(aligned.alpha_digest(), divergent.alpha_digest());
        assert_ne!(aligned_decision.reason, divergent_decision.reason);
    }

    #[test]
    fn dossier_btc_dual_clock_publication_delay_changes_the_selected_target() {
        let mut baseline = lifecycle_state("btc-dual-clock", Asset::Btc, 0, 0.04);
        let mut immediate = lifecycle_state("btc-dual-clock", Asset::Btc, 1, 0.04);
        let mut admission_delayed = immediate.clone();
        for state in [&mut baseline, &mut immediate, &mut admission_delayed] {
            for id in ["coinbase-spot", "kraken-spot"] {
                let source = state.sources.get_mut(id).unwrap();
                source.received_at_ns = state.now_ns.saturating_sub(100_000_000);
            }
        }
        for id in ["coinbase-spot", "kraken-spot"] {
            let received = immediate.sources[id].received_at_ns;
            immediate
                .source_publication_ns
                .insert(id.to_owned(), received);
            admission_delayed
                .source_publication_ns
                .insert(id.to_owned(), admission_delayed.now_ns);
        }

        let mut immediate_strategy =
            create(lifecycle_config("btc-dual-clock", Asset::Btc)).unwrap();
        let mut delayed_strategy = create(lifecycle_config("btc-dual-clock", Asset::Btc)).unwrap();
        immediate_strategy.update(&baseline);
        delayed_strategy.update(&baseline);
        let immediate_decision = immediate_strategy.update(&immediate);
        let delayed_decision = delayed_strategy.update(&admission_delayed);

        assert_eq!(immediate_decision.side, TargetSide::Yes);
        assert_eq!(delayed_decision.side, TargetSide::Yes);
        assert_eq!(
            immediate_decision.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert_eq!(
            delayed_decision.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert_ne!(
            immediate_strategy.alpha_digest(),
            delayed_strategy.alpha_digest()
        );
        assert_ne!(immediate_decision.lifecycle, delayed_decision.lifecycle);
        assert!(immediate_decision.expected_net > delayed_decision.expected_net);
        assert!(
            immediate_decision
                .reason
                .contains("receive_to_publication=0ms")
        );
        assert!(
            delayed_decision
                .reason
                .contains("receive_to_publication=100ms")
        );
    }

    #[test]
    fn dossier_btc_execution_residual_reacts_to_executable_spread() {
        let baseline = lifecycle_state("btc-execution-owner", Asset::Btc, 0, 0.2);
        let narrow = lifecycle_state("btc-execution-owner", Asset::Btc, 3, 0.2);
        let mut wide = narrow.clone();
        let mut book = ExecutableBook::default();
        book.set_bid(
            Outcome::Yes,
            PriceMicros::from_decimal("0.49").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
        )
        .unwrap();
        book.set_bid(
            Outcome::No,
            PriceMicros::from_decimal("0.35").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
        )
        .unwrap();
        republish(
            &mut wide,
            "kalshi-active-market",
            5,
            1_300_000_000,
            |source| source.value = SourceValue::KalshiBook { book },
        );
        let mut narrow_strategy =
            create(lifecycle_config("btc-execution-owner", Asset::Btc)).unwrap();
        let mut wide_strategy =
            create(lifecycle_config("btc-execution-owner", Asset::Btc)).unwrap();
        narrow_strategy.update(&baseline);
        wide_strategy.update(&baseline);
        let narrow_decision = narrow_strategy.update(&narrow);
        let wide_decision = wide_strategy.update(&wide);
        assert_ne!(narrow_strategy.alpha_digest(), wide_strategy.alpha_digest());
        assert_ne!(narrow_decision.lifecycle, wide_decision.lifecycle);
        assert_eq!(
            narrow_decision.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
    }

    #[test]
    fn dossier_btc_family_fusion_prices_cross_venue_disagreement() {
        let baseline = lifecycle_state("btc-family-fusion", Asset::Btc, 0, 0.2);
        let agreed = lifecycle_state("btc-family-fusion", Asset::Btc, 3, 0.2);
        let mut disagreed = agreed.clone();
        republish(&mut disagreed, "kraken-spot", 5, 1_300_000_000, |source| {
            if let SourceValue::Spot {
                price, bid, ask, ..
            } = &mut source.value
            {
                *price = 98.0;
                *bid = Some(97.99);
                *ask = Some(98.01);
            }
        });
        let mut agreed_strategy =
            create(lifecycle_config("btc-family-fusion", Asset::Btc)).unwrap();
        let mut disagreed_strategy =
            create(lifecycle_config("btc-family-fusion", Asset::Btc)).unwrap();
        agreed_strategy.update(&baseline);
        disagreed_strategy.update(&baseline);
        let agreed_decision = agreed_strategy.update(&agreed);
        let disagreed_decision = disagreed_strategy.update(&disagreed);
        assert_ne!(
            agreed_strategy.alpha_digest(),
            disagreed_strategy.alpha_digest()
        );
        assert_ne!(agreed_decision.lifecycle, disagreed_decision.lifecycle);
        assert_eq!(
            agreed_decision.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
    }

    #[test]
    fn dossier_btc_family_fusion_conditional_variance_prices_candidate_uncertainty() {
        let mut no_variance_cost = lifecycle_config("btc-family-fusion", Asset::Btc);
        no_variance_cost
            .params
            .insert("rao_blackwell_variance_scale".to_owned(), 0.0);
        let mut variance_cost = lifecycle_config("btc-family-fusion", Asset::Btc);
        variance_cost
            .params
            .insert("rao_blackwell_variance_scale".to_owned(), 1.0);
        let mut no_variance_cost = create(no_variance_cost).unwrap();
        let mut variance_cost = create(variance_cost).unwrap();
        let baseline = lifecycle_state("btc-family-fusion", Asset::Btc, 0, 0.2);
        let impulse = lifecycle_state("btc-family-fusion", Asset::Btc, 3, 0.2);
        no_variance_cost.update(&baseline);
        variance_cost.update(&baseline);
        let unpriced = no_variance_cost.update(&impulse);
        let priced = variance_cost.update(&impulse);
        let unpriced_candidate = unpriced.lifecycle.as_ref().unwrap();
        let priced_candidate = priced.lifecycle.as_ref().unwrap();

        assert_eq!(unpriced_candidate.uncertainty_cost, MoneyMicros::ZERO);
        assert!(priced_candidate.uncertainty_cost > MoneyMicros::ZERO);
        assert!(priced.expected_net < unpriced.expected_net);
        assert_ne!(priced.lifecycle, unpriced.lifecycle);
        assert!(priced.reason.contains("conditional_uncertainty="));
    }

    #[test]
    fn dossier_btc_odds_compares_fee_aware_horizon_utilities() {
        let mut strategy = create(base_config("btc-odds-catchup", Asset::Btc)).unwrap();
        strategy.update(&fixture_state(Asset::Btc, false));
        let decision = strategy.update(&fixture_state(Asset::Btc, true));
        assert!(decision.reason.contains("fast_net_utility="));
        assert!(decision.reason.contains("slow_net_utility="));
        assert!(decision.reason.contains("selected="));
    }

    #[test]
    fn dossier_btc_odds_selects_fast_spot_and_slow_reference_horizons() {
        let baseline = lifecycle_state("btc-odds-catchup", Asset::Btc, 0, 0.0);
        let mut fast_state = baseline.clone();
        fast_state.now_ns = 1_100_000_000;
        fast_state.wall_time_ms = 1_100;
        for (id, price) in [("coinbase-spot", 100.10), ("kraken-spot", 100.09)] {
            republish(&mut fast_state, id, 2, 1_100_000_000, |source| {
                source.source_time_ms = Some(1_100);
                if let SourceValue::Spot {
                    price: value,
                    bid,
                    ask,
                    ..
                } = &mut source.value
                {
                    *value = price;
                    *bid = Some(price * 0.9999);
                    *ask = Some(price * 1.0001);
                }
            });
        }

        let mut slow_state = baseline.clone();
        slow_state.now_ns = 1_100_000_000;
        slow_state.wall_time_ms = 1_100;
        slow_state.strike = Some(100.30);
        republish(
            &mut slow_state,
            "settlement-reference-state",
            2,
            1_100_000_000,
            |source| {
                source.source_time_ms = Some(1_100);
                source.value = SourceValue::Reference {
                    value: 100.30,
                    official: false,
                    window_average: None,
                    window_count: None,
                };
            },
        );

        let mut fast_strategy = create(lifecycle_config("btc-odds-catchup", Asset::Btc)).unwrap();
        let mut slow_strategy = create(lifecycle_config("btc-odds-catchup", Asset::Btc)).unwrap();
        fast_strategy.update(&baseline);
        slow_strategy.update(&baseline);
        let fast = fast_strategy.update(&fast_state);
        let slow = slow_strategy.update(&slow_state);
        assert_eq!(fast.side, TargetSide::Yes);
        assert_eq!(slow.side, TargetSide::Yes);
        assert_eq!(
            fast.horizon_ms,
            lifecycle_config("x", Asset::Btc).horizons[0]
        );
        assert_eq!(
            slow.horizon_ms,
            lifecycle_config("x", Asset::Btc).horizons[1]
        );
        assert_eq!(
            fast.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert_eq!(
            slow.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert!(fast.reason.contains("selected=fast"));
        assert!(slow.reason.contains("selected=slow"));
    }

    #[test]
    fn dossier_btc_reference_uses_official_window_coverage() {
        let baseline = fixture_state(Asset::Btc, false);
        let provisional = fixture_state(Asset::Btc, true);
        let mut official = provisional.clone();
        republish(
            &mut official,
            "settlement-reference-state",
            3,
            2_000_000_000,
            |source| {
                source.value = SourceValue::Reference {
                    value: 100.0,
                    official: true,
                    window_average: Some(100.0),
                    window_count: Some(59),
                };
            },
        );
        let mut provisional_strategy =
            create(base_config("btc-reference-dislocation", Asset::Btc)).unwrap();
        let mut official_strategy =
            create(base_config("btc-reference-dislocation", Asset::Btc)).unwrap();
        provisional_strategy.update(&baseline);
        official_strategy.update(&baseline);
        provisional_strategy.update(&provisional);
        let decision = official_strategy.update(&official);
        assert!(decision.reason.contains("samples=59"));
        assert_ne!(
            provisional_strategy.alpha_digest(),
            official_strategy.alpha_digest()
        );
    }

    #[test]
    fn dossier_doge_lean_emits_both_source_parity_response_horizons() {
        let mut strategy = create(base_config("doge-lean-forecaster", Asset::Doge)).unwrap();
        strategy.update(&fixture_state(Asset::Doge, false));
        let mut dispersed = fixture_state(Asset::Doge, true);
        republish(&mut dispersed, "kraken-spot", 3, 2_000_000_000, |source| {
            if let SourceValue::Spot {
                price, bid, ask, ..
            } = &mut source.value
            {
                *price = 90.0;
                *bid = Some(89.99);
                *ask = Some(90.01);
            }
        });
        let mut book = dispersed.kalshi_book.clone();
        book.set_bid(
            Outcome::Yes,
            PriceMicros::from_decimal("0.80").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
        )
        .unwrap();
        republish(
            &mut dispersed,
            "kalshi-active-market",
            3,
            2_000_000_000,
            |source| source.value = SourceValue::KalshiBook { book },
        );
        let decision = strategy.update(&dispersed);
        assert!(decision.reason.contains("fast_change="));
        assert!(decision.reason.contains("slow_change="));
        assert!(decision.reason.contains("fast_bids="));
        assert!(decision.reason.contains("slow_bids="));
        assert!([250, 1_000].contains(&decision.horizon_ms));
    }

    #[test]
    fn dossier_doge_lean_reference_lead_changes_target_with_fair_residual_fixed() {
        let book = || {
            let mut book = ExecutableBook::default();
            for (outcome, price) in [(Outcome::Yes, "0.30"), (Outcome::No, "0.68")] {
                book.set_bid(
                    outcome,
                    PriceMicros::from_decimal(price).unwrap(),
                    QuantityCenticontracts::from_decimal("100.00").unwrap(),
                )
                .unwrap();
            }
            book
        };
        let mut baseline = lifecycle_state("doge-lean-forecaster", Asset::Doge, 0, 1.0);
        let mut positive = lifecycle_state("doge-lean-forecaster", Asset::Doge, 1, 1.0);
        let mut negative = lifecycle_state("doge-lean-forecaster", Asset::Doge, 1, -1.0);
        for (version, state) in [
            (40, &mut baseline),
            (41, &mut positive),
            (41, &mut negative),
        ] {
            let received_at_ns = state.now_ns;
            republish(
                state,
                "kalshi-active-market",
                version,
                received_at_ns,
                |source| source.value = SourceValue::KalshiBook { book: book() },
            );
        }

        let mut positive_strategy =
            create(lifecycle_config("doge-lean-forecaster", Asset::Doge)).unwrap();
        let mut negative_strategy =
            create(lifecycle_config("doge-lean-forecaster", Asset::Doge)).unwrap();
        positive_strategy.update(&baseline);
        negative_strategy.update(&baseline);
        let positive_target = positive_strategy.update(&positive);
        let negative_target = negative_strategy.update(&negative);

        assert!(
            positive_target.reason.contains("reference_lead=5.000000"),
            "{}",
            positive_target.reason
        );
        assert!(
            negative_target.reason.contains("reference_lead=-5.000000"),
            "{}",
            negative_target.reason
        );
        let positive_fair_residual = positive_target
            .reason
            .split("fair_residual=")
            .nth(1)
            .and_then(|suffix| suffix.split(',').next())
            .expect("positive fair-residual field");
        let negative_fair_residual = negative_target
            .reason
            .split("fair_residual=")
            .nth(1)
            .and_then(|suffix| suffix.split(',').next())
            .expect("negative fair-residual field");
        assert_eq!(positive_fair_residual, negative_fair_residual);
        assert_eq!(positive_target.side, TargetSide::Yes);
        assert_eq!(negative_target.side, TargetSide::Yes);
        assert_eq!(
            positive_target.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert_eq!(
            negative_target.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert_ne!(
            positive_strategy.alpha_digest(),
            negative_strategy.alpha_digest()
        );
        assert_ne!(positive_target.expected_net, negative_target.expected_net);
        assert_ne!(positive_target.horizon_ms, 0);
    }

    #[test]
    #[cfg(any())]
    fn dossier_doge_extremum_cusum_changes_target_with_probability_gap_fixed() {
        let mut baseline = lifecycle_state("doge-aggressive-extremum", Asset::Doge, 0, 1.0);
        let mut book = ExecutableBook::default();
        for (outcome, price) in [(Outcome::Yes, "0.40"), (Outcome::No, "0.58")] {
            book.set_bid(
                outcome,
                PriceMicros::from_decimal(price).unwrap(),
                QuantityCenticontracts::from_decimal("100.00").unwrap(),
            )
            .unwrap();
        }
        republish(
            &mut baseline,
            "kalshi-active-market",
            40,
            1_000_000_000,
            |source| source.value = SourceValue::KalshiBook { book: book.clone() },
        );
        let mut quiet = baseline.clone();
        quiet.now_ns = 1_100_000_000;
        quiet.wall_time_ms = 1_100;
        let mut accumulated = quiet.clone();
        republish(
            &mut accumulated,
            "kalshi-active-market",
            41,
            1_100_000_000,
            |source| source.value = SourceValue::KalshiBook { book },
        );

        let mut quiet_strategy =
            create(lifecycle_config("doge-aggressive-extremum", Asset::Doge)).unwrap();
        let mut accumulated_strategy =
            create(lifecycle_config("doge-aggressive-extremum", Asset::Doge)).unwrap();
        quiet_strategy.update(&baseline);
        accumulated_strategy.update(&baseline);
        let quiet_target = quiet_strategy.update(&quiet);
        let accumulated_target = accumulated_strategy.update(&accumulated);

        assert!(
            quiet_target.reason.contains("cusum=(0.0000,0.0000)"),
            "{}",
            quiet_target.reason
        );
        assert!(
            !accumulated_target.reason.contains("cusum=(0.0000,0.0000)"),
            "{}",
            accumulated_target.reason
        );
        assert_eq!(quiet_target.side, TargetSide::Yes);
        assert_eq!(accumulated_target.side, TargetSide::Yes);
        assert_eq!(
            accumulated_target.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
        assert_ne!(
            quiet_strategy.alpha_digest(),
            accumulated_strategy.alpha_digest()
        );
        assert_ne!(quiet_target.expected_net, accumulated_target.expected_net);
    }

    #[test]
    fn dossier_doge_lean_fast_forecast_matures_before_older_slow_item() {
        let zero_fees = kalshi_runtime::FeeSchedule {
            taker_rate_bps: 0,
            multiplier_micros: kalshi_runtime::fees::ONE_MULTIPLIER_MICROS,
        };
        let mut learned_config = lifecycle_config("doge-lean-forecaster", Asset::Doge);
        learned_config.fees = zero_fees;
        // This row discriminates learned maturity from the fallback at a
        // subtle forecast delta. The common 14-profile lifecycle matrix
        // separately proves executable YES/NO reachability at the installed
        // $0.10 budget with deliberately strong causal opportunities.
        learned_config.preferred_funds = MoneyMicros::from_decimal("10.00").unwrap();
        let mut fallback_config = learned_config.clone();
        fallback_config.fees = zero_fees;
        let mut learned = create(learned_config).unwrap();
        let mut fallback = create(fallback_config).unwrap();
        let mut baseline = lifecycle_state("doge-lean-forecaster", Asset::Doge, 0, 1.0);
        let mut baseline_book = ExecutableBook::default();
        for outcome in [Outcome::Yes, Outcome::No] {
            baseline_book
                .set_bid(
                    outcome,
                    PriceMicros::from_decimal("0.49").unwrap(),
                    QuantityCenticontracts::from_decimal("100").unwrap(),
                )
                .unwrap();
        }
        republish(
            &mut baseline,
            "kalshi-active-market",
            10,
            1_000_000_000,
            |source| {
                source.value = SourceValue::KalshiBook {
                    book: baseline_book,
                }
            },
        );
        learned.update(&baseline);

        let mut matured = baseline.clone();
        matured.now_ns = 1_300_000_000;
        matured.wall_time_ms = 1_300;
        let mut book = ExecutableBook::default();
        book.set_bid(
            Outcome::Yes,
            PriceMicros::from_decimal("0.60").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
        )
        .unwrap();
        book.set_bid(
            Outcome::No,
            PriceMicros::from_decimal("0.40").unwrap(),
            QuantityCenticontracts::from_decimal("100").unwrap(),
        )
        .unwrap();
        republish(
            &mut matured,
            "kalshi-active-market",
            11,
            1_300_000_000,
            |source| {
                source.source_time_ms = Some(1_300);
                source.value = SourceValue::KalshiBook { book };
            },
        );
        let matured_decision = learned.update(&matured);
        fallback.update(&matured);
        assert!(
            matured_decision.reason.contains("updates=(1,0)"),
            "fast maturity was blocked by the older slow item: {}",
            matured_decision.reason
        );
        assert!(matured_decision.reason.contains("learned_weights=("));
        assert!(
            !matured_decision
                .reason
                .contains("learned_weights=(0.0000,0.0000)")
        );

        let mut evaluation = matured.clone();
        evaluation.now_ns = 1_400_000_000;
        evaluation.wall_time_ms = 1_400;
        let mut neutral_book = ExecutableBook::default();
        for outcome in [Outcome::Yes, Outcome::No] {
            neutral_book
                .set_bid(
                    outcome,
                    PriceMicros::from_decimal("0.4999").unwrap(),
                    QuantityCenticontracts::from_decimal("100").unwrap(),
                )
                .unwrap();
        }
        republish(
            &mut evaluation,
            "kalshi-active-market",
            12,
            1_400_000_000,
            |source| {
                source.source_time_ms = Some(1_400);
                source.value = SourceValue::KalshiBook { book: neutral_book };
            },
        );
        let learned_target = learned.update(&evaluation);
        let fallback_target = fallback.update(&evaluation);
        assert!(learned_target.reason.contains("updates=(1,0)"));
        assert!(fallback_target.reason.contains("updates=(0,0)"));
        assert_ne!(
            learned_target.lifecycle, fallback_target.lifecycle,
            "learned={} fallback={}",
            learned_target.reason, fallback_target.reason
        );
        assert_eq!(
            learned_target.lifecycle.as_ref().unwrap().kind,
            LifecycleKind::CatchUp
        );
    }

    #[test]
    fn dossier_sol_transfer_does_not_replay_filters_on_rpc_only_updates() {
        let mut strategy = create(base_config("sol-corrected-transfer", Asset::Sol)).unwrap();
        strategy.update(&fixture_state(Asset::Sol, false));
        let shock = fixture_state(Asset::Sol, true);
        strategy.update(&shock);
        let before = strategy.alpha_digest();
        let mut rpc_only = shock.clone();
        rpc_only.now_ns = 2_100_000_000;
        republish(
            &mut rpc_only,
            "solana-mainnet-rpc",
            3,
            2_100_000_000,
            |_| {},
        );
        strategy.update(&rpc_only);
        assert_eq!(strategy.alpha_digest(), before);
    }

    #[test]
    fn dossier_sol_slot_resets_transient_state_on_fork_epoch() {
        let mut config = base_config("sol-hybrid-slot", Asset::Sol);
        config
            .required_sources
            .push("solana-mainnet-rpc".to_owned());
        config
            .source_max_age_ms
            .insert("solana-mainnet-rpc".to_owned(), 3_000);
        let mut strategy = create(config).unwrap();
        strategy.update(&fixture_state(Asset::Sol, false));
        strategy.update(&fixture_state(Asset::Sol, true));
        let before = strategy.alpha_digest();
        let mut fork = fixture_state(Asset::Sol, true);
        fork.now_ns = 3_000_000_000;
        republish(
            &mut fork,
            "solana-mainnet-rpc",
            3,
            3_000_000_000,
            |source| {
                source.value = SourceValue::Rpc {
                    processed_slot: 900,
                    confirmed_slot: 899,
                    finalized_slot: 898,
                    commitment: 0.7,
                    fork_epoch: 1,
                };
            },
        );
        let decision = strategy.update(&fork);
        assert!(decision.reason.contains("fork_epoch=1"));
        assert_ne!(strategy.alpha_digest(), before);
    }

    #[test]
    fn dossier_sol_slot_parser_stale_recovery_and_fork_reach_the_runtime_target() {
        let mut tracker = market_data::solana_rpc::ProjectionTracker::default();
        let mut strategy = create(lifecycle_config("sol-hybrid-slot", Asset::Sol)).unwrap();

        let mut baseline = lifecycle_state("sol-hybrid-slot", Asset::Sol, 0, 1.0);
        baseline.publish(
            tracker
                .observe(
                    r#"{"projection":{"processed":110,"confirmed":108,"finalized":100}}"#,
                    baseline.now_ns,
                    100,
                )
                .unwrap(),
        );
        strategy.update(&baseline);
        let before_stale = strategy.alpha_digest();

        let mut stale = lifecycle_state("sol-hybrid-slot", Asset::Sol, 1, 1.0);
        stale.publish(
            tracker
                .observe(
                    r#"{"projection":{"processed":109,"confirmed":107,"finalized":99}}"#,
                    stale.now_ns,
                    101,
                )
                .unwrap(),
        );
        let stale_decision = strategy.update(&stale);
        assert_eq!(stale_decision.side, TargetSide::Flat);
        assert_eq!(strategy.alpha_digest(), before_stale);

        let mut recovered = lifecycle_state("sol-hybrid-slot", Asset::Sol, 2, 1.0);
        recovered.publish(
            tracker
                .observe(
                    r#"{"projection":{"processed":111,"confirmed":109,"finalized":100}}"#,
                    recovered.now_ns,
                    102,
                )
                .unwrap(),
        );
        let recovered_decision = strategy.update(&recovered);
        assert!(!recovered_decision.reason.contains("mandatory Solana RPC"));

        let mut fork = lifecycle_state("sol-hybrid-slot", Asset::Sol, 3, 1.0);
        fork.publish(
            tracker
                .observe(
                    r#"{"projection":{"processed":110,"confirmed":108,"finalized":100}}"#,
                    fork.now_ns,
                    103,
                )
                .unwrap(),
        );
        let fork_decision = strategy.update(&fork);
        assert!(fork_decision.reason.contains("fork_epoch=1"));
        assert!(fork_decision.reason.contains("fork_reset=true"));
        assert_eq!(
            fork_decision
                .lifecycle
                .as_ref()
                .map(|candidate| candidate.kind),
            Some(LifecycleKind::CatchUp),
            "{fork_decision:?}"
        );
    }

    #[test]
    fn dossier_sol_graph_is_honest_about_reduced_coverage_without_a_route_producer() {
        let mut fallback = create(base_config("sol-liquidity-graph", Asset::Sol)).unwrap();
        let mut injected = create(base_config("sol-liquidity-graph", Asset::Sol)).unwrap();
        let mut baseline_fallback = fixture_state(Asset::Sol, false);
        baseline_fallback.sources.remove("route-quotes");
        let mut shock_fallback = fixture_state(Asset::Sol, true);
        shock_fallback.sources.remove("route-quotes");
        fallback.update(&baseline_fallback);
        injected.update(&fixture_state(Asset::Sol, false));
        let fallback_decision = fallback.update(&shock_fallback);
        let injected_decision = injected.update(&fixture_state(Asset::Sol, true));
        assert!(
            fallback_decision
                .reason
                .contains("coverage=reduced-constituent-no-route-capacity")
        );
        assert!(
            injected_decision
                .reason
                .contains("coverage=reduced-constituent-no-route-capacity")
        );
        assert_eq!(fallback.alpha_digest(), injected.alpha_digest());
    }

    #[test]
    fn dossier_sol_graph_branch_and_executable_defect_reach_the_selected_target() {
        let baseline = lifecycle_state("sol-liquidity-graph", Asset::Sol, 0, 0.2);
        let graph_state = |coinbase_wins: bool, wide: bool| {
            let mut state = lifecycle_state("sol-liquidity-graph", Asset::Sol, 1, 0.2);
            let received = state.now_ns;
            republish(
                &mut state,
                "settlement-reference-state",
                40,
                received,
                |source| {
                    source.value = SourceValue::Reference {
                        value: 100.0,
                        official: false,
                        window_average: None,
                        window_count: None,
                    };
                },
            );
            let (coinbase, kraken) = if coinbase_wins {
                (101.0, 100.0)
            } else {
                (100.0, 101.0)
            };
            republish(&mut state, "coinbase-spot", 41, received, |source| {
                let (bid, ask) = if wide {
                    (coinbase - 0.5, coinbase + 0.5)
                } else {
                    (coinbase - 0.0001, coinbase + 0.0001)
                };
                source.value = SourceValue::Spot {
                    price: coinbase,
                    bid: Some(bid),
                    ask: Some(ask),
                    signed_flow: 1.0,
                };
            });
            republish(&mut state, "kraken-spot", 42, received, |source| {
                let (bid, ask) = if wide {
                    (kraken - 0.5, kraken + 0.5)
                } else {
                    (kraken - 0.0001, kraken + 0.0001)
                };
                source.value = SourceValue::Spot {
                    price: kraken,
                    bid: Some(bid),
                    ask: Some(ask),
                    signed_flow: 1.0,
                };
            });
            state
        };

        let tight_coinbase = graph_state(true, false);
        let wide_coinbase = graph_state(true, true);
        let tight_kraken = graph_state(false, false);
        let mut strategies: Vec<_> = (0..3)
            .map(|_| {
                let mut config = lifecycle_config("sol-liquidity-graph", Asset::Sol);
                config.fees = kalshi_runtime::FeeSchedule {
                    taker_rate_bps: 0,
                    multiplier_micros: kalshi_runtime::fees::ONE_MULTIPLIER_MICROS,
                };
                create(config).unwrap()
            })
            .collect();
        for strategy in &mut strategies {
            strategy.update(&baseline);
        }
        let coinbase = strategies[0].update(&tight_coinbase);
        let wide = strategies[1].update(&wide_coinbase);
        let kraken = strategies[2].update(&tight_kraken);
        assert!(coinbase.reason.contains("branch=coinbase-reference"));
        assert!(kraken.reason.contains("branch=kraken-reference"));
        assert_ne!(coinbase.lifecycle, kraken.lifecycle);
        assert_ne!(coinbase.lifecycle, wide.lifecycle);
    }

    #[test]
    #[cfg(any())]
    fn dossier_sol_flow_exposes_marked_flow_coverage_fallback() {
        let mut fallback = create(base_config("sol-flow-exhaustion", Asset::Sol)).unwrap();
        let mut full_config = base_config("sol-flow-exhaustion", Asset::Sol);
        full_config
            .source_max_age_ms
            .insert("marked-flow".to_owned(), 3_000);
        let mut full = create(full_config).unwrap();
        let mut baseline_fallback = fixture_state(Asset::Sol, false);
        baseline_fallback.sources.remove("marked-flow");
        let mut shock_fallback = fixture_state(Asset::Sol, true);
        shock_fallback.sources.remove("marked-flow");
        fallback.update(&baseline_fallback);
        full.update(&fixture_state(Asset::Sol, false));
        let fallback_decision = fallback.update(&shock_fallback);
        let full_decision = full.update(&fixture_state(Asset::Sol, true));
        assert!(fallback_decision.reason.contains("coverage=spot-derived"));
        assert!(full_decision.reason.contains("coverage=spot+flow"));
    }

    #[test]
    #[cfg(any())]
    fn dossier_sol_flow_exhaustion_and_resumption_reach_a_catch_up_target() {
        let mut config = lifecycle_config("sol-flow-exhaustion", Asset::Sol);
        config
            .source_max_age_ms
            .insert("marked-flow".to_owned(), 3_000);
        let mut strategy = create(config).unwrap();
        let mut last = None;
        for step in 0..=5 {
            let mut state = lifecycle_state("sol-flow-exhaustion", Asset::Sol, step, 1.0);
            let received = state.now_ns;
            republish(&mut state, "marked-flow", 100 + step, received, |source| {
                source.value = SourceValue::Flow {
                    signed_intensity: 4.0,
                    impact_efficiency: 0.0,
                };
            });
            last = Some(strategy.update(&state));
        }
        assert!(
            last.as_ref().unwrap().reason.contains("exhaustion="),
            "missing exhausted state: {last:?}"
        );

        let mut resumed_state = lifecycle_state("sol-flow-exhaustion", Asset::Sol, 6, 1.0);
        let received = resumed_state.now_ns;
        republish(&mut resumed_state, "marked-flow", 106, received, |source| {
            source.value = SourceValue::Flow {
                signed_intensity: 4.0,
                impact_efficiency: 2.0,
            };
        });
        let resumed = strategy.update(&resumed_state);
        assert!(resumed.reason.contains("resumed=true"), "{resumed:?}");
        assert_eq!(
            resumed.lifecycle.as_ref().map(|candidate| candidate.kind),
            Some(LifecycleKind::CatchUp),
            "{resumed:?}"
        );
    }
}
