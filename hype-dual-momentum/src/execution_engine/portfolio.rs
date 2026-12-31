use std::collections::{BTreeMap, BTreeSet};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    account::{
        signed_delta, ExactLedger, FeeAccumulatorBook, LedgerFill, LiquidityRole, QuadraticFeeModel,
    },
    domain::{ContractSide, OrderAction},
};

use super::lifecycle::{LifecycleError, OrderLifecycle};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackedOrder {
    pub order_id: String,
    pub original_order_id: String,
    pub replaces_order_id: Option<String>,
    pub client_order_id: String,
    pub transition_id: String,
    pub target_version: u64,
    pub market_generation: String,
    pub contract_side: ContractSide,
    pub action: OrderAction,
    pub price: Decimal,
    pub original_quantity: Decimal,
    pub filled_quantity: Decimal,
    pub remaining_quantity: Decimal,
    pub lifecycle: OrderLifecycle,
    pub possible_late_fill: bool,
}

impl TrackedOrder {
    pub fn advance(&mut self, next: OrderLifecycle) -> Result<(), LifecycleError> {
        self.lifecycle.advance(next)?;
        self.possible_late_fill = next.may_receive_late_fill();
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectedExposureInterval {
    pub low: Decimal,
    pub high: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationWatermarks {
    pub order_watermark: String,
    pub fill_watermark: String,
    pub received_monotonic_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BothSidePositionTruth {
    pub gross_yes: Decimal,
    pub gross_no: Decimal,
    pub yes_carrying_cost: Decimal,
    pub no_carrying_cost: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationSnapshot {
    pub market_generation: String,
    pub position: BothSidePositionTruth,
    pub open_order_ids: BTreeSet<String>,
    pub watermarks: ReconciliationWatermarks,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionPortfolio {
    pub market_generation: String,
    pub ledger: ExactLedger,
    pub fee_accumulators: FeeAccumulatorBook,
    pub orders: BTreeMap<String, TrackedOrder>,
    pub order_id_by_client_id: BTreeMap<String, String>,
    pub pending_cancels: BTreeSet<String>,
    pub unknown_orders: BTreeSet<String>,
    pub reconciliation: Option<ReconciliationWatermarks>,
}

impl ExecutionPortfolio {
    pub fn new(market_ticker: impl Into<String>, market_generation: impl Into<String>) -> Self {
        Self {
            market_generation: market_generation.into(),
            ledger: ExactLedger::new(market_ticker),
            fee_accumulators: FeeAccumulatorBook::default(),
            orders: BTreeMap::new(),
            order_id_by_client_id: BTreeMap::new(),
            pending_cancels: BTreeSet::new(),
            unknown_orders: BTreeSet::new(),
            reconciliation: None,
        }
    }

    pub fn register_order(&mut self, order: TrackedOrder) -> Result<(), PortfolioError> {
        if order.market_generation != self.market_generation {
            return Err(PortfolioError::GenerationMismatch);
        }
        if order.original_quantity <= Decimal::ZERO
            || order.filled_quantity < Decimal::ZERO
            || order.remaining_quantity < Decimal::ZERO
            || order.filled_quantity + order.remaining_quantity != order.original_quantity
        {
            return Err(PortfolioError::InvalidOrderQuantity);
        }
        if let Some(existing) = self.order_id_by_client_id.get(&order.client_order_id) {
            if existing == &order.order_id {
                return if self.orders.get(existing) == Some(&order) {
                    Ok(())
                } else {
                    Err(PortfolioError::ClientOrderIdentityConflict)
                };
            }
            return Err(PortfolioError::ClientOrderIdentityConflict);
        }
        if self.orders.contains_key(&order.order_id) {
            return Err(PortfolioError::DuplicateOrderIdentity);
        }
        self.fee_accumulators.register_order(order.order_id.clone());
        self.order_id_by_client_id
            .insert(order.client_order_id.clone(), order.order_id.clone());
        self.orders.insert(order.order_id.clone(), order);
        Ok(())
    }

    pub fn register_replacement(
        &mut self,
        old_order_id: &str,
        replacement: TrackedOrder,
        preserve_fee_group: bool,
    ) -> Result<(), PortfolioError> {
        let old = self
            .orders
            .get(old_order_id)
            .cloned()
            .ok_or(PortfolioError::UnknownOrder)?;
        if replacement.original_order_id != old.original_order_id
            || replacement.replaces_order_id.as_deref() != Some(old_order_id)
        {
            return Err(PortfolioError::ReplacementChainMismatch);
        }
        if replacement.market_generation != self.market_generation {
            return Err(PortfolioError::GenerationMismatch);
        }
        if replacement.original_quantity <= Decimal::ZERO
            || replacement.filled_quantity < Decimal::ZERO
            || replacement.remaining_quantity < Decimal::ZERO
            || replacement.filled_quantity + replacement.remaining_quantity
                != replacement.original_quantity
        {
            return Err(PortfolioError::InvalidOrderQuantity);
        }
        if self.orders.contains_key(&replacement.order_id)
            || self
                .order_id_by_client_id
                .contains_key(&replacement.client_order_id)
        {
            return Err(PortfolioError::DuplicateOrderIdentity);
        }
        let mut retired = old;
        if retired.lifecycle != OrderLifecycle::ReplaceRequested {
            retired.advance(OrderLifecycle::ReplaceRequested)?;
        }
        retired.advance(OrderLifecycle::Replaced)?;
        let mut fee_accumulators = self.fee_accumulators.clone();
        fee_accumulators.replace_order(
            old_order_id,
            replacement.order_id.clone(),
            preserve_fee_group,
        );
        self.orders.insert(old_order_id.to_owned(), retired);
        self.order_id_by_client_id.insert(
            replacement.client_order_id.clone(),
            replacement.order_id.clone(),
        );
        self.orders
            .insert(replacement.order_id.clone(), replacement);
        self.fee_accumulators = fee_accumulators;
        Ok(())
    }

    pub fn acknowledge_replacement(
        &mut self,
        original_order_id: &str,
        replacement_order_id: &str,
    ) -> Result<(), PortfolioError> {
        let replacement = self
            .orders
            .get(replacement_order_id)
            .ok_or(PortfolioError::UnknownOrder)?;
        if replacement.replaces_order_id.as_deref() != Some(original_order_id) {
            return Err(PortfolioError::ReplacementChainMismatch);
        }
        let original = self
            .orders
            .get_mut(original_order_id)
            .ok_or(PortfolioError::UnknownOrder)?;
        if original.lifecycle == OrderLifecycle::Replaced {
            return Ok(());
        }
        if original.lifecycle != OrderLifecycle::ReplaceRequested {
            original.advance(OrderLifecycle::ReplaceRequested)?;
        }
        original.advance(OrderLifecycle::Replaced)?;
        Ok(())
    }

    pub fn mark_cancel_requested(&mut self, order_id: &str) -> Result<(), PortfolioError> {
        self.orders
            .get_mut(order_id)
            .ok_or(PortfolioError::UnknownOrder)?
            .advance(OrderLifecycle::CancelRequested)?;
        self.pending_cancels.insert(order_id.to_owned());
        Ok(())
    }

    pub fn mark_unknown(&mut self, order_id: &str) -> Result<(), PortfolioError> {
        self.orders
            .get_mut(order_id)
            .ok_or(PortfolioError::UnknownOrder)?
            .advance(OrderLifecycle::UnknownDisposition)?;
        self.unknown_orders.insert(order_id.to_owned());
        Ok(())
    }

    pub fn advance_order(
        &mut self,
        order_id: &str,
        next: OrderLifecycle,
    ) -> Result<(), PortfolioError> {
        let order = self
            .orders
            .get_mut(order_id)
            .ok_or(PortfolioError::UnknownOrder)?;
        order.advance(next)?;
        if next == OrderLifecycle::CancelAcknowledged {
            self.pending_cancels.remove(order_id);
        }
        if next != OrderLifecycle::UnknownDisposition {
            self.unknown_orders.remove(order_id);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn apply_fill(
        &mut self,
        fill_id: impl Into<String>,
        order_id: &str,
        price: Decimal,
        quantity: Decimal,
        liquidity: LiquidityRole,
        fee_model: &QuadraticFeeModel,
    ) -> Result<bool, PortfolioError> {
        let fill_id = fill_id.into();
        let order = self
            .orders
            .get(order_id)
            .ok_or(PortfolioError::UnknownOrder)?;
        if let Some(existing) = self.ledger.fills_by_id.get(&fill_id) {
            if existing.order_id == order_id
                && existing.price == price
                && existing.quantity == quantity
                && existing.contract_side == order.contract_side
                && existing.action == order.action
                && existing.fees.liquidity == liquidity
            {
                return Ok(false);
            }
            return Err(PortfolioError::ConflictingDuplicateFill);
        }
        if quantity <= Decimal::ZERO || quantity > order.remaining_quantity {
            return Err(PortfolioError::InvalidFillQuantity);
        }
        let next = if quantity == order.remaining_quantity {
            OrderLifecycle::Filled
        } else {
            OrderLifecycle::PartiallyFilled
        };
        let mut staged_order = order.clone();
        staged_order.filled_quantity += quantity;
        staged_order.remaining_quantity -= quantity;
        staged_order.advance(next)?;
        let mut staged_fee_accumulators = self.fee_accumulators.clone();
        let fees = staged_fee_accumulators.apply_fill(
            fee_model,
            order_id,
            order.action,
            price,
            quantity,
            liquidity,
        )?;
        let fill = LedgerFill {
            fill_id,
            order_id: order_id.to_owned(),
            contract_side: order.contract_side,
            action: order.action,
            price,
            quantity,
            fees,
        };
        let mut staged_ledger = self.ledger.clone();
        staged_ledger.apply_fill(fill)?;
        self.fee_accumulators = staged_fee_accumulators;
        self.ledger = staged_ledger;
        self.orders.insert(order_id.to_owned(), staged_order);
        if next == OrderLifecycle::Filled {
            self.pending_cancels.remove(order_id);
            self.unknown_orders.remove(order_id);
        }
        Ok(true)
    }

    pub fn projected_exposure_interval(&self) -> ProjectedExposureInterval {
        let mut low = self.ledger.net_directional;
        let mut high = self.ledger.net_directional;
        for order in self.orders.values().filter(|order| {
            order.remaining_quantity > Decimal::ZERO
                && (order.lifecycle.has_unresolved_remainder() || order.possible_late_fill)
        }) {
            let delta = signed_delta(order.contract_side, order.action, order.remaining_quantity);
            low += delta.min(Decimal::ZERO);
            high += delta.max(Decimal::ZERO);
        }
        ProjectedExposureInterval { low, high }
    }

    pub fn apply_reconciliation(
        &mut self,
        snapshot: ReconciliationSnapshot,
    ) -> Result<(), PortfolioError> {
        if snapshot.market_generation != self.market_generation
            || snapshot.position.gross_yes < Decimal::ZERO
            || snapshot.position.gross_no < Decimal::ZERO
            || snapshot.position.yes_carrying_cost < Decimal::ZERO
            || snapshot.position.no_carrying_cost < Decimal::ZERO
            || snapshot.watermarks.order_watermark.trim().is_empty()
            || snapshot.watermarks.fill_watermark.trim().is_empty()
        {
            return Err(PortfolioError::InvalidReconciliation);
        }
        self.ledger.gross_yes = snapshot.position.gross_yes;
        self.ledger.gross_no = snapshot.position.gross_no;
        self.ledger.net_directional = snapshot.position.gross_yes - snapshot.position.gross_no;
        self.ledger.yes_carrying_cost = snapshot.position.yes_carrying_cost;
        self.ledger.no_carrying_cost = snapshot.position.no_carrying_cost;
        for (order_id, order) in &mut self.orders {
            if snapshot.open_order_ids.contains(order_id) {
                continue;
            }
            if order.lifecycle.has_unresolved_remainder() || order.possible_late_fill {
                order.lifecycle = OrderLifecycle::Reconciled;
                order.possible_late_fill = false;
                order.remaining_quantity = Decimal::ZERO;
            }
        }
        self.pending_cancels
            .retain(|order_id| snapshot.open_order_ids.contains(order_id));
        self.unknown_orders
            .retain(|order_id| snapshot.open_order_ids.contains(order_id));
        self.reconciliation = Some(snapshot.watermarks);
        Ok(())
    }

    pub fn fully_authoritative(&self) -> bool {
        self.reconciliation.is_some()
            && self.pending_cancels.is_empty()
            && self.unknown_orders.is_empty()
            && self.orders.values().all(|order| {
                !order.lifecycle.has_unresolved_remainder() && !order.possible_late_fill
            })
    }

    pub fn can_retire(&self) -> bool {
        self.fully_authoritative()
            && self.ledger.gross_yes.is_zero()
            && self.ledger.gross_no.is_zero()
    }
}

#[derive(Debug, Error)]
pub enum PortfolioError {
    #[error("market generation mismatch")]
    GenerationMismatch,
    #[error("invalid order quantity accounting")]
    InvalidOrderQuantity,
    #[error("invalid fill quantity")]
    InvalidFillQuantity,
    #[error("duplicate fill identity carries conflicting economics")]
    ConflictingDuplicateFill,
    #[error("unknown order identity")]
    UnknownOrder,
    #[error("duplicate order identity")]
    DuplicateOrderIdentity,
    #[error("client order identity conflicts with an existing order")]
    ClientOrderIdentityConflict,
    #[error("replacement identity chain mismatch")]
    ReplacementChainMismatch,
    #[error("invalid both-side reconciliation snapshot")]
    InvalidReconciliation,
    #[error(transparent)]
    Lifecycle(#[from] LifecycleError),
    #[error(transparent)]
    Fee(#[from] crate::account::FeeError),
    #[error(transparent)]
    Ledger(#[from] crate::account::LedgerError),
}
