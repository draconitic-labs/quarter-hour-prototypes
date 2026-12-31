use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    circular_history::CircularHistory,
    domain::{
        AccountPosition, AccountTargetVersion, CancelRequested, ContractSide, FillUpdate,
        OrderAction, OrderStatus, OwnOrderUpdate,
    },
    order_book::{ExecutableBookError, ExecutableMarketState, ExecutablePath, ExecutionTier},
};

const ACCOUNT_SNAPSHOT_CAPACITY: usize = 4_096;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountOrder {
    pub order_id: String,
    pub client_order_id: String,
    pub transition_id: Option<String>,
    pub target_version: Option<u64>,
    pub market_ticker: String,
    pub contract_side: ContractSide,
    pub action: Option<OrderAction>,
    pub price_dollars: Decimal,
    pub original_quantity: Decimal,
    pub filled_quantity: Decimal,
    pub remaining_quantity: Decimal,
    pub status: OrderStatus,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountSnapshot {
    pub account_version: u64,
    pub cause_event_id: String,
    pub market_ticker: Option<String>,
    pub latest_target_version: Option<u64>,
    pub gross_yes: Decimal,
    pub gross_no: Decimal,
    pub net_directional: Decimal,
    pub locked_cash: Decimal,
    pub fees_paid: Decimal,
    pub rebates_earned: Decimal,
    pub open_order_ids: Vec<String>,
    pub pending_cancel_ids: Vec<String>,
    pub unknown_disposition_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccountTruth {
    pub market_ticker: Option<String>,
    pub gross_yes: Decimal,
    pub gross_no: Decimal,
    pub net_directional: Decimal,
    pub locked_cash: Decimal,
    pub fees_paid: Decimal,
    pub rebates_earned: Decimal,
    pub realized_pnl_dollars: Decimal,
    pub orders_by_id: BTreeMap<String, AccountOrder>,
    pub order_id_by_client_id: BTreeMap<String, String>,
    pub pending_cancels: BTreeSet<String>,
    pub fills_by_id: BTreeMap<String, FillUpdate>,
    pub target_versions: BTreeMap<u64, AccountTargetVersion>,
    pub transition_ids: BTreeSet<String>,
    pub snapshots: CircularHistory<AccountSnapshot>,
    pub account_version: u64,
}

impl Default for AccountTruth {
    fn default() -> Self {
        Self {
            market_ticker: None,
            gross_yes: Decimal::ZERO,
            gross_no: Decimal::ZERO,
            net_directional: Decimal::ZERO,
            locked_cash: Decimal::ZERO,
            fees_paid: Decimal::ZERO,
            rebates_earned: Decimal::ZERO,
            realized_pnl_dollars: Decimal::ZERO,
            orders_by_id: BTreeMap::new(),
            order_id_by_client_id: BTreeMap::new(),
            pending_cancels: BTreeSet::new(),
            fills_by_id: BTreeMap::new(),
            target_versions: BTreeMap::new(),
            transition_ids: BTreeSet::new(),
            snapshots: CircularHistory::with_capacity(ACCOUNT_SNAPSHOT_CAPACITY),
            account_version: 0,
        }
    }
}

impl AccountTruth {
    pub fn apply_position(&mut self, position: &AccountPosition, cause_event_id: &str) {
        self.market_ticker = Some(position.market_ticker.clone());
        self.net_directional = position.signed_contracts;
        self.gross_yes = position.signed_contracts.max(Decimal::ZERO);
        self.gross_no = (-position.signed_contracts).max(Decimal::ZERO);
        self.realized_pnl_dollars = position.realized_pnl_dollars;
        self.changed(cause_event_id);
    }

    pub fn apply_reconciliation_totals(
        &mut self,
        realized_pnl_dollars: Option<Decimal>,
        fees_paid_dollars: Option<Decimal>,
    ) {
        if let Some(realized) = realized_pnl_dollars {
            self.realized_pnl_dollars = realized;
        }
        if let Some(fees) = fees_paid_dollars {
            self.fees_paid = fees.max(Decimal::ZERO);
        }
    }

    pub fn apply_order(&mut self, order: &OwnOrderUpdate, cause_event_id: &str) {
        self.apply_order_fields(
            AccountOrder {
                order_id: order.order_id.clone(),
                client_order_id: order.client_order_id.clone(),
                transition_id: None,
                target_version: None,
                market_ticker: order.market_ticker.clone(),
                contract_side: order.contract_side,
                action: Some(order.action),
                price_dollars: order.price_dollars,
                original_quantity: order.original_quantity,
                filled_quantity: order.filled_quantity,
                remaining_quantity: order.remaining_quantity,
                status: order.status,
            },
            cause_event_id,
        );
    }

    pub fn apply_order_fields(&mut self, mut order: AccountOrder, cause_event_id: &str) {
        self.market_ticker = Some(order.market_ticker.clone());
        if let Some(prior) = self.orders_by_id.get(&order.order_id) {
            order.transition_id = order.transition_id.or_else(|| prior.transition_id.clone());
            order.target_version = order.target_version.or(prior.target_version);
            order.action = order.action.or(prior.action);
        } else if let Some((version, target)) = self.target_versions.last_key_value() {
            order.target_version = Some(*version);
            order.transition_id = Some(target.transition_id.clone());
        }
        self.order_id_by_client_id
            .insert(order.client_order_id.clone(), order.order_id.clone());
        if is_terminal(order.status) {
            self.pending_cancels.remove(&order.order_id);
        }
        self.orders_by_id.insert(order.order_id.clone(), order);
        self.recompute_locked_cash();
        self.changed(cause_event_id);
    }

    pub fn apply_fill(&mut self, fill: &FillUpdate, cause_event_id: &str) {
        if self.fills_by_id.contains_key(&fill.fill_id) {
            return;
        }
        self.market_ticker = Some(fill.market_ticker.clone());
        match (fill.contract_side, fill.action) {
            (ContractSide::Yes, OrderAction::Buy) => self.gross_yes += fill.quantity,
            (ContractSide::Yes, OrderAction::Sell) => {
                self.gross_yes = (self.gross_yes - fill.quantity).max(Decimal::ZERO)
            }
            (ContractSide::No, OrderAction::Buy) => self.gross_no += fill.quantity,
            (ContractSide::No, OrderAction::Sell) => {
                self.gross_no = (self.gross_no - fill.quantity).max(Decimal::ZERO)
            }
        }
        self.net_directional = self.gross_yes - self.gross_no;
        if fill.fee_dollars >= Decimal::ZERO {
            self.fees_paid += fill.fee_dollars;
        } else {
            self.rebates_earned += -fill.fee_dollars;
        }
        if let Some(order) = self.orders_by_id.get_mut(&fill.order_id) {
            order.filled_quantity =
                (order.filled_quantity + fill.quantity).min(order.original_quantity);
            order.remaining_quantity =
                (order.original_quantity - order.filled_quantity).max(Decimal::ZERO);
            order.status = if order.remaining_quantity.is_zero() {
                OrderStatus::Filled
            } else {
                OrderStatus::PartiallyFilled
            };
            if order.status == OrderStatus::Filled {
                self.pending_cancels.remove(&fill.order_id);
            }
        }
        self.fills_by_id.insert(fill.fill_id.clone(), fill.clone());
        self.recompute_locked_cash();
        self.changed(cause_event_id);
    }

    pub fn apply_target(&mut self, target: &AccountTargetVersion, cause_event_id: &str) {
        self.market_ticker = Some(target.market_ticker.clone());
        self.transition_ids.insert(target.transition_id.clone());
        self.target_versions
            .entry(target.target_version)
            .or_insert_with(|| target.clone());
        self.changed(cause_event_id);
    }

    pub fn apply_cancel_requested(&mut self, cancel: &CancelRequested, cause_event_id: &str) {
        self.market_ticker = Some(cancel.market_ticker.clone());
        self.pending_cancels.insert(cancel.order_id.clone());
        self.changed(cause_event_id);
    }

    pub fn latest_target_version(&self) -> Option<u64> {
        self.target_versions
            .last_key_value()
            .map(|(version, _)| *version)
    }

    pub fn signed_position(&self) -> Option<Decimal> {
        self.market_ticker.as_ref().map(|_| self.net_directional)
    }

    pub fn unknown_interval(&self) -> Option<(Decimal, Decimal)> {
        let mut low = self.net_directional;
        let mut high = self.net_directional;
        for order in self
            .orders_by_id
            .values()
            .filter(|order| order.status == OrderStatus::UnknownDisposition)
        {
            let action = order.action?;
            let delta = signed_delta(order.contract_side, action, order.remaining_quantity);
            low += delta.min(Decimal::ZERO);
            high += delta.max(Decimal::ZERO);
        }
        Some((low, high))
    }

    pub fn authorize(&self, action: AccountAction) -> ActionAuthorization {
        match action {
            AccountAction::Cancel | AccountAction::Reconcile | AccountAction::Kill => {
                ActionAuthorization::Allowed
            }
            AccountAction::Place {
                contract_side,
                action,
                quantity,
            } => {
                if quantity <= Decimal::ZERO {
                    return ActionAuthorization::Denied("order quantity is not positive".into());
                }
                let has_unknown = self
                    .orders_by_id
                    .values()
                    .any(|order| order.status == OrderStatus::UnknownDisposition);
                if !has_unknown {
                    return ActionAuthorization::Allowed;
                }
                if self.classify_place(contract_side, action, quantity) == RiskEffect::RiskReducing
                {
                    ActionAuthorization::AllowedVerifiedReduction
                } else {
                    ActionAuthorization::Denied(
                        "unknown disposition blocks only this unverified risk increase".into(),
                    )
                }
            }
        }
    }

    pub fn classify_place(
        &self,
        contract_side: ContractSide,
        action: OrderAction,
        quantity: Decimal,
    ) -> RiskEffect {
        let Some((low, high)) = self.unknown_interval() else {
            return RiskEffect::Ambiguous;
        };
        let delta = signed_delta(contract_side, action, quantity);
        if reduces_absolute_exposure(low, delta) && reduces_absolute_exposure(high, delta) {
            RiskEffect::RiskReducing
        } else if increases_absolute_exposure(low, delta)
            && increases_absolute_exposure(high, delta)
        {
            RiskEffect::RiskIncreasing
        } else {
            RiskEffect::Ambiguous
        }
    }

    fn recompute_locked_cash(&mut self) {
        self.locked_cash = self
            .orders_by_id
            .values()
            .filter(|order| is_open(order.status))
            .filter_map(|order| {
                (order.action == Some(OrderAction::Buy))
                    .then_some(order.price_dollars * order.remaining_quantity)
            })
            .sum();
    }

    fn changed(&mut self, cause_event_id: &str) {
        self.account_version = self.account_version.saturating_add(1);
        self.snapshots.push(AccountSnapshot {
            account_version: self.account_version,
            cause_event_id: cause_event_id.to_owned(),
            market_ticker: self.market_ticker.clone(),
            latest_target_version: self.latest_target_version(),
            gross_yes: self.gross_yes,
            gross_no: self.gross_no,
            net_directional: self.net_directional,
            locked_cash: self.locked_cash,
            fees_paid: self.fees_paid,
            rebates_earned: self.rebates_earned,
            open_order_ids: self
                .orders_by_id
                .values()
                .filter(|order| is_open(order.status))
                .map(|order| order.order_id.clone())
                .collect(),
            pending_cancel_ids: self.pending_cancels.iter().cloned().collect(),
            unknown_disposition_ids: self
                .orders_by_id
                .values()
                .filter(|order| order.status == OrderStatus::UnknownDisposition)
                .map(|order| order.order_id.clone())
                .collect(),
        });
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountAction {
    Place {
        contract_side: ContractSide,
        action: OrderAction,
        quantity: Decimal,
    },
    Cancel,
    Reconcile,
    Kill,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RiskEffect {
    RiskIncreasing,
    RiskReducing,
    Ambiguous,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActionAuthorization {
    Allowed,
    AllowedVerifiedReduction,
    Denied(String),
}

impl ActionAuthorization {
    pub fn is_allowed(&self) -> bool {
        !matches!(self, Self::Denied(_))
    }
}

pub fn signed_delta(side: ContractSide, action: OrderAction, quantity: Decimal) -> Decimal {
    match (side, action) {
        (ContractSide::Yes, OrderAction::Buy) | (ContractSide::No, OrderAction::Sell) => quantity,
        (ContractSide::Yes, OrderAction::Sell) | (ContractSide::No, OrderAction::Buy) => -quantity,
    }
}

fn reduces_absolute_exposure(position: Decimal, delta: Decimal) -> bool {
    (position + delta).abs() <= position.abs()
}

fn increases_absolute_exposure(position: Decimal, delta: Decimal) -> bool {
    (position + delta).abs() > position.abs()
}

fn is_open(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Planned
            | OrderStatus::Submitted
            | OrderStatus::Acknowledged
            | OrderStatus::PartiallyFilled
            | OrderStatus::Resting
            | OrderStatus::CancelRequested
            | OrderStatus::UnknownDisposition
    )
}

fn is_terminal(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::CancelAcknowledged
            | OrderStatus::Replaced
            | OrderStatus::Filled
            | OrderStatus::Rejected
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiquidityRole {
    Maker,
    Taker,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuadraticFeeModel {
    pub fee_type: String,
    pub maker_coefficient: Decimal,
    pub taker_coefficient: Decimal,
    pub multiplier: Decimal,
    pub centicent_increment: Decimal,
    pub balance_increment: Decimal,
    pub rebate_increment: Decimal,
    pub source_hash: String,
}

impl QuadraticFeeModel {
    pub fn validate(&self) -> Result<(), FeeError> {
        if self.fee_type != "quadratic_contract_fee" {
            return Err(FeeError::UnsupportedFeeType(self.fee_type.clone()));
        }
        if self.maker_coefficient < Decimal::ZERO
            || self.taker_coefficient < Decimal::ZERO
            || self.multiplier < Decimal::ZERO
            || self.centicent_increment <= Decimal::ZERO
            || self.balance_increment <= Decimal::ZERO
            || self.rebate_increment <= Decimal::ZERO
        {
            return Err(FeeError::InvalidSchedule);
        }
        Ok(())
    }

    pub fn raw_trade_fee(
        &self,
        price: Decimal,
        quantity: Decimal,
        liquidity: LiquidityRole,
    ) -> Result<Decimal, FeeError> {
        self.validate()?;
        if !(Decimal::ZERO..=Decimal::ONE).contains(&price) {
            return Err(FeeError::InvalidPrice(price));
        }
        if quantity <= Decimal::ZERO {
            return Err(FeeError::InvalidQuantity(quantity));
        }
        let coefficient = match liquidity {
            LiquidityRole::Maker => self.maker_coefficient,
            LiquidityRole::Taker => self.taker_coefficient,
        };
        Ok(coefficient * self.multiplier * quantity * price * (Decimal::ONE - price))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeBreakdown {
    pub order_id: String,
    pub fee_group_id: String,
    pub liquidity: LiquidityRole,
    pub revenue: Decimal,
    pub raw_trade_fee: Decimal,
    pub trade_fee: Decimal,
    pub rounding_fee: Decimal,
    pub rebate: Decimal,
    pub net_fee: Decimal,
    /// Exchange-aligned fill balance change before any separately issued rebate.
    pub balance_change: Decimal,
    /// Net account cash movement including the rebate credit.
    pub net_cash_change: Decimal,
    pub accumulator_after: Decimal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeeAccumulatorBook {
    pub fee_group_by_order: BTreeMap<String, String>,
    pub rounding_accumulator_by_group: BTreeMap<String, Decimal>,
}

impl FeeAccumulatorBook {
    pub fn register_order(&mut self, order_id: impl Into<String>) {
        let order_id = order_id.into();
        self.fee_group_by_order
            .entry(order_id.clone())
            .or_insert(order_id);
    }

    pub fn replace_order(
        &mut self,
        old_order_id: &str,
        new_order_id: impl Into<String>,
        preserve_fee_group: bool,
    ) {
        let new_order_id = new_order_id.into();
        let group = if preserve_fee_group {
            self.fee_group_by_order
                .get(old_order_id)
                .cloned()
                .unwrap_or_else(|| old_order_id.to_owned())
        } else {
            new_order_id.clone()
        };
        self.fee_group_by_order.insert(new_order_id, group);
    }

    pub fn apply_fill(
        &mut self,
        model: &QuadraticFeeModel,
        order_id: &str,
        action: OrderAction,
        price: Decimal,
        quantity: Decimal,
        liquidity: LiquidityRole,
    ) -> Result<FeeBreakdown, FeeError> {
        let raw_trade_fee = model.raw_trade_fee(price, quantity, liquidity)?;
        self.apply_fill_with_raw_trade_fee(
            model,
            order_id,
            action,
            price,
            quantity,
            liquidity,
            raw_trade_fee,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn apply_fill_with_raw_trade_fee(
        &mut self,
        model: &QuadraticFeeModel,
        order_id: &str,
        action: OrderAction,
        price: Decimal,
        quantity: Decimal,
        liquidity: LiquidityRole,
        raw_trade_fee: Decimal,
    ) -> Result<FeeBreakdown, FeeError> {
        model.validate()?;
        if !(Decimal::ZERO..=Decimal::ONE).contains(&price) {
            return Err(FeeError::InvalidPrice(price));
        }
        if quantity <= Decimal::ZERO {
            return Err(FeeError::InvalidQuantity(quantity));
        }
        if raw_trade_fee < Decimal::ZERO {
            return Err(FeeError::InvalidReportedFee(raw_trade_fee));
        }
        self.register_order(order_id.to_owned());
        let fee_group_id = self
            .fee_group_by_order
            .get(order_id)
            .cloned()
            .expect("register_order establishes a fee group");
        let trade_fee = ceil_to_increment(raw_trade_fee, model.centicent_increment);
        let unsigned_revenue = price * quantity;
        let revenue = match action {
            OrderAction::Buy => -unsigned_revenue,
            OrderAction::Sell => unsigned_revenue,
        };
        let before_alignment = revenue - trade_fee;
        let aligned = floor_to_increment(before_alignment, model.balance_increment);
        let rounding_fee = before_alignment - aligned;
        let accumulator = self
            .rounding_accumulator_by_group
            .entry(fee_group_id.clone())
            .or_default();
        *accumulator += rounding_fee;
        let accumulated_rebate = floor_to_increment(*accumulator, model.rebate_increment);
        let current_fee_rebate =
            floor_to_increment(trade_fee + rounding_fee, model.rebate_increment);
        let rebate = accumulated_rebate.min(current_fee_rebate);
        *accumulator -= rebate;
        let net_fee = trade_fee + rounding_fee - rebate;
        debug_assert!(net_fee >= Decimal::ZERO);
        let balance_change = aligned;
        let net_cash_change = aligned + rebate;
        Ok(FeeBreakdown {
            order_id: order_id.to_owned(),
            fee_group_id,
            liquidity,
            revenue,
            raw_trade_fee,
            trade_fee,
            rounding_fee,
            rebate,
            net_fee,
            balance_change,
            net_cash_change,
            accumulator_after: *accumulator,
        })
    }
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum FeeError {
    #[error("fee schedule is invalid")]
    InvalidSchedule,
    #[error("unsupported fee type {0}")]
    UnsupportedFeeType(String),
    #[error("fee price {0} is outside [0, 1]")]
    InvalidPrice(Decimal),
    #[error("fee quantity {0} is not positive")]
    InvalidQuantity(Decimal),
    #[error("reported fee {0} is negative")]
    InvalidReportedFee(Decimal),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerFill {
    pub fill_id: String,
    pub order_id: String,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub price: Decimal,
    pub quantity: Decimal,
    pub fees: FeeBreakdown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PayoutVector {
    pub if_yes: Decimal,
    pub if_no: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementScenarios {
    pub cash_if_yes: Decimal,
    pub cash_if_no: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiquidationMark {
    pub yes_proceeds: Decimal,
    pub no_proceeds: Decimal,
    pub total_proceeds: Decimal,
    pub fees: Decimal,
    pub sufficient_depth: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExactLedger {
    pub market_ticker: String,
    pub realized_cash: Decimal,
    pub gross_yes: Decimal,
    pub gross_no: Decimal,
    pub net_directional: Decimal,
    pub yes_carrying_cost: Decimal,
    pub no_carrying_cost: Decimal,
    pub realized_trading_pnl: Decimal,
    pub purchase_debits: Decimal,
    pub sale_proceeds: Decimal,
    pub trade_fees: Decimal,
    pub rounding_fees: Decimal,
    pub rebates: Decimal,
    pub adjustments: Decimal,
    pub settlement_payouts: Decimal,
    pub fills_by_id: BTreeMap<String, LedgerFill>,
}

impl ExactLedger {
    pub fn new(market_ticker: impl Into<String>) -> Self {
        Self {
            market_ticker: market_ticker.into(),
            realized_cash: Decimal::ZERO,
            gross_yes: Decimal::ZERO,
            gross_no: Decimal::ZERO,
            net_directional: Decimal::ZERO,
            yes_carrying_cost: Decimal::ZERO,
            no_carrying_cost: Decimal::ZERO,
            realized_trading_pnl: Decimal::ZERO,
            purchase_debits: Decimal::ZERO,
            sale_proceeds: Decimal::ZERO,
            trade_fees: Decimal::ZERO,
            rounding_fees: Decimal::ZERO,
            rebates: Decimal::ZERO,
            adjustments: Decimal::ZERO,
            settlement_payouts: Decimal::ZERO,
            fills_by_id: BTreeMap::new(),
        }
    }

    pub fn apply_fill(&mut self, fill: LedgerFill) -> Result<(), LedgerError> {
        if self.fills_by_id.contains_key(&fill.fill_id) {
            return Ok(());
        }
        if fill.quantity <= Decimal::ZERO {
            return Err(LedgerError::InvalidQuantity(fill.quantity));
        }
        if fill.fees.order_id != fill.order_id {
            return Err(LedgerError::FeeOrderMismatch);
        }
        let gross_cash = fill.price * fill.quantity;
        let net_fee = fill.fees.net_fee;
        match (fill.contract_side, fill.action) {
            (ContractSide::Yes, OrderAction::Buy) => {
                self.gross_yes += fill.quantity;
                self.yes_carrying_cost += gross_cash + net_fee;
                self.purchase_debits += gross_cash;
            }
            (ContractSide::No, OrderAction::Buy) => {
                self.gross_no += fill.quantity;
                self.no_carrying_cost += gross_cash + net_fee;
                self.purchase_debits += gross_cash;
            }
            (ContractSide::Yes, OrderAction::Sell) => {
                realize_sale(
                    &mut self.gross_yes,
                    &mut self.yes_carrying_cost,
                    &mut self.realized_trading_pnl,
                    fill.quantity,
                    gross_cash - net_fee,
                )?;
                self.sale_proceeds += gross_cash;
            }
            (ContractSide::No, OrderAction::Sell) => {
                realize_sale(
                    &mut self.gross_no,
                    &mut self.no_carrying_cost,
                    &mut self.realized_trading_pnl,
                    fill.quantity,
                    gross_cash - net_fee,
                )?;
                self.sale_proceeds += gross_cash;
            }
        }
        self.realized_cash += fill.fees.net_cash_change;
        self.trade_fees += fill.fees.trade_fee;
        self.rounding_fees += fill.fees.rounding_fee;
        self.rebates += fill.fees.rebate;
        self.net_directional = self.gross_yes - self.gross_no;
        self.fills_by_id.insert(fill.fill_id.clone(), fill);
        Ok(())
    }

    pub fn apply_adjustment(&mut self, amount: Decimal) {
        self.adjustments += amount;
        self.realized_cash += amount;
    }

    pub fn payout_vector(&self) -> PayoutVector {
        PayoutVector {
            if_yes: self.gross_yes,
            if_no: self.gross_no,
        }
    }

    pub fn settlement_scenarios(&self) -> SettlementScenarios {
        let payout = self.payout_vector();
        SettlementScenarios {
            cash_if_yes: self.realized_cash + payout.if_yes,
            cash_if_no: self.realized_cash + payout.if_no,
        }
    }

    pub fn apply_settlement(&mut self, outcome: ContractSide) -> Decimal {
        let payout = match outcome {
            ContractSide::Yes => self.gross_yes,
            ContractSide::No => self.gross_no,
        };
        self.settlement_payouts += payout;
        self.realized_cash += payout;
        self.gross_yes = Decimal::ZERO;
        self.gross_no = Decimal::ZERO;
        self.net_directional = Decimal::ZERO;
        self.yes_carrying_cost = Decimal::ZERO;
        self.no_carrying_cost = Decimal::ZERO;
        payout
    }

    pub fn executable_liquidation_mark(
        &self,
        market: &ExecutableMarketState,
        model: &QuadraticFeeModel,
        liquidity: LiquidityRole,
    ) -> Result<LiquidationMark, LedgerError> {
        let mut fee_book = FeeAccumulatorBook::default();
        let mut yes_proceeds = Decimal::ZERO;
        let mut no_proceeds = Decimal::ZERO;
        let mut fees = Decimal::ZERO;
        let mut sufficient_depth = true;
        for (side, quantity, path, order_id) in [
            (
                ContractSide::Yes,
                self.gross_yes,
                ExecutablePath::YesSell,
                "liquidate-yes",
            ),
            (
                ContractSide::No,
                self.gross_no,
                ExecutablePath::NoSell,
                "liquidate-no",
            ),
        ] {
            if quantity <= Decimal::ZERO {
                continue;
            }
            let quote = market.quote(path, ExecutionTier::Quantity(quantity))?;
            sufficient_depth &= quote.sufficient;
            let mut side_proceeds = Decimal::ZERO;
            for fill in quote.fills {
                let breakdown = fee_book.apply_fill(
                    model,
                    order_id,
                    OrderAction::Sell,
                    fill.price,
                    fill.quantity,
                    liquidity,
                )?;
                side_proceeds += breakdown.net_cash_change;
                fees += breakdown.net_fee;
            }
            match side {
                ContractSide::Yes => yes_proceeds = side_proceeds,
                ContractSide::No => no_proceeds = side_proceeds,
            }
        }
        Ok(LiquidationMark {
            yes_proceeds,
            no_proceeds,
            total_proceeds: yes_proceeds + no_proceeds,
            fees,
            sufficient_depth,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("ledger quantity {0} is invalid")]
    InvalidQuantity(Decimal),
    #[error("a sell exceeds authoritative gross inventory")]
    InsufficientInventory,
    #[error("fee attribution does not match the fill order")]
    FeeOrderMismatch,
    #[error(transparent)]
    Fee(#[from] FeeError),
    #[error(transparent)]
    Book(#[from] ExecutableBookError),
}

fn realize_sale(
    inventory: &mut Decimal,
    carrying_cost: &mut Decimal,
    realized_pnl: &mut Decimal,
    quantity: Decimal,
    net_proceeds: Decimal,
) -> Result<(), LedgerError> {
    if quantity > *inventory {
        return Err(LedgerError::InsufficientInventory);
    }
    let released_cost = if quantity == *inventory {
        *carrying_cost
    } else {
        *carrying_cost * quantity / *inventory
    };
    *inventory -= quantity;
    *carrying_cost -= released_cost;
    *realized_pnl += net_proceeds - released_cost;
    Ok(())
}

fn ceil_to_increment(value: Decimal, increment: Decimal) -> Decimal {
    if value.is_zero() {
        Decimal::ZERO
    } else {
        (value / increment).ceil() * increment
    }
}

fn floor_to_increment(value: Decimal, increment: Decimal) -> Decimal {
    (value / increment).floor() * increment
}
