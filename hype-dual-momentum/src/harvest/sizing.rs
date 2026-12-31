//! Size only the selected side. Allocation is calibration, not a cap.
//! Promote to one venue step when calibration cannot buy it and balance allows.
//! Cap-semantics that produce quantity 0 fail.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    account::{LiquidityRole, QuadraticFeeModel},
    domain::{ContractSide, OrderAction},
    order_book::{ExecutableMarketState, ExecutablePath, ExecutionTier},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SizeDecision {
    pub side: ContractSide,
    pub action: OrderAction,
    pub quantity: Decimal,
    pub limit_price: Decimal,
    pub gross_debit: Decimal,
    pub exact_fee: Decimal,
    pub fee_inclusive_debit: Decimal,
    pub promoted_to_venue_step: bool,
    pub reason: String,
}

#[derive(Debug, Error)]
pub enum SizeError {
    #[error("refusing complementary side {complement:?} while selected side is {selected:?}")]
    ComplementarySideFirst {
        selected: ContractSide,
        complement: ContractSide,
    },
    #[error("allocation-as-cap produced quantity 0")]
    CapSemanticsZero,
    #[error("insufficient balance {balance} for fee-inclusive debit {debit}")]
    InsufficientBalance { balance: Decimal, debit: Decimal },
    #[error("no executable depth on selected side")]
    NoDepth,
    #[error("book quote failed: {0}")]
    Book(String),
}

/// Size the selected side only. `allocation` is a calibration debit, not a cap.
pub fn size_selected_side(
    selected: ContractSide,
    action: OrderAction,
    allocation: Decimal,
    quantity_increment: Decimal,
    available_balance: Decimal,
    market: &ExecutableMarketState,
    fee_model: &QuadraticFeeModel,
    // If a caller tries to size the complementary expensive side first, fail.
    requested_side: ContractSide,
    // R3.4: when Some(q>0) on a Buy, size to that CONTRACT quantity (already
    // calibrated_quantity * size_scale) instead of the dollar-allocation walk.
    target_quantity: Option<Decimal>,
) -> Result<SizeDecision, SizeError> {
    if requested_side != selected {
        return Err(SizeError::ComplementarySideFirst {
            selected,
            complement: requested_side,
        });
    }
    // R4.3 (N5): the Buy complement-side check here was unreachable -- the guard
    // above already returned for requested_side != selected, so `... &&
    // requested_side != selected` was always false. Deleted.

    let path = match action {
        OrderAction::Buy => buy_path(selected),
        OrderAction::Sell => sell_path(selected),
    };
    let increment = if quantity_increment > Decimal::ZERO {
        quantity_increment
    } else {
        Decimal::ONE
    };

    // Calibration: convert allocation debit into a quantity by walking depth.
    // This is not a cap. If the walked quantity rounds to zero, promote.
    let mut promoted = false;
    let mut quantity = if action == OrderAction::Buy {
        match target_quantity {
            // R3.4: size to the owner-decided quantity (weak evidence -> smaller
            // size), walking the book for the limit price at that quantity below.
            Some(target) if target > Decimal::ZERO => floor_increment(target, increment),
            // Fallback: the allocation-debit walk (target_quantity == 0).
            _ if allocation > Decimal::ZERO => {
                match market.quote(path, ExecutionTier::Debit(allocation)) {
                    Ok(quote) if quote.filled_quantity > Decimal::ZERO => {
                        floor_increment(quote.filled_quantity, increment)
                    }
                    _ => Decimal::ZERO,
                }
            }
            _ => Decimal::ZERO,
        }
    } else if allocation > Decimal::ZERO {
        floor_increment(allocation, increment)
    } else {
        Decimal::ZERO
    };

    if quantity <= Decimal::ZERO {
        // Cap-semantics that leave qty 0 are a defect. Promote one venue step
        // when balance can pay the fee-inclusive debit.
        let trial = increment;
        let quote = market
            .quote(path, ExecutionTier::Quantity(trial))
            .map_err(|error| SizeError::Book(error.to_string()))?;
        if quote.filled_quantity < trial {
            // If we *treated allocation as a cap* we would return qty 0 here.
            // That path is the documented FAIL. Promotion is required instead
            // when any depth and balance exist.
            if allocation > Decimal::ZERO && quote.filled_quantity <= Decimal::ZERO {
                return Err(SizeError::CapSemanticsZero);
            }
            return Err(SizeError::NoDepth);
        }
        let fee = fee_model
            .raw_trade_fee(
                quote.worst_price.unwrap_or(Decimal::ZERO),
                trial,
                LiquidityRole::Taker,
            )
            .map_err(|error| SizeError::Book(error.to_string()))?;
        let debit = quote.gross_debit + fee;
        if available_balance < debit {
            // Same FAIL if a cap interpretation would have produced 0.
            return Err(SizeError::CapSemanticsZero);
        }
        quantity = trial;
        promoted = true;
    }

    let quote = market
        .quote(path, ExecutionTier::Quantity(quantity))
        .map_err(|error| SizeError::Book(error.to_string()))?;
    if quote.filled_quantity <= Decimal::ZERO {
        return Err(SizeError::NoDepth);
    }
    let fill_qty = floor_increment(quote.filled_quantity, increment);
    if fill_qty <= Decimal::ZERO {
        return Err(SizeError::CapSemanticsZero);
    }
    let worst = quote.worst_price.ok_or(SizeError::NoDepth)?;
    let fee = fee_model
        .raw_trade_fee(worst, fill_qty, LiquidityRole::Taker)
        .map_err(|error| SizeError::Book(error.to_string()))?;
    let gross = if action == OrderAction::Buy {
        quote.gross_debit
    } else {
        quote.gross_proceeds
    };
    let fee_inclusive = if action == OrderAction::Buy {
        gross + fee
    } else {
        Decimal::ZERO
    };
    if action == OrderAction::Buy && available_balance < fee_inclusive {
        return Err(SizeError::InsufficientBalance {
            balance: available_balance,
            debit: fee_inclusive,
        });
    }
    Ok(SizeDecision {
        side: selected,
        action,
        quantity: fill_qty,
        limit_price: worst,
        gross_debit: quote.gross_debit,
        exact_fee: fee,
        fee_inclusive_debit: fee_inclusive,
        promoted_to_venue_step: promoted,
        reason: if promoted {
            "calibration below one venue step; promoted".into()
        } else {
            "selected-side calibration walk".into()
        },
    })
}

/// Explicit FAIL path: treat allocation as a hard cap that floors to zero.
pub fn size_as_hard_cap(
    allocation: Decimal,
    price: Decimal,
    quantity_increment: Decimal,
) -> Result<Decimal, SizeError> {
    if price <= Decimal::ZERO {
        return Err(SizeError::NoDepth);
    }
    let raw = allocation / price;
    let qty = floor_increment(raw, quantity_increment);
    if qty <= Decimal::ZERO {
        Err(SizeError::CapSemanticsZero)
    } else {
        Ok(qty)
    }
}

fn floor_increment(quantity: Decimal, increment: Decimal) -> Decimal {
    if increment <= Decimal::ZERO {
        return quantity;
    }
    let steps = (quantity / increment).trunc();
    steps * increment
}

fn buy_path(side: ContractSide) -> ExecutablePath {
    match side {
        ContractSide::Yes => ExecutablePath::YesBuy,
        ContractSide::No => ExecutablePath::NoBuy,
    }
}

fn sell_path(side: ContractSide) -> ExecutablePath {
    match side {
        ContractSide::Yes => ExecutablePath::YesSell,
        ContractSide::No => ExecutablePath::NoSell,
    }
}
