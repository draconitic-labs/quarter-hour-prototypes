//! Cash/lot ledger. Official net maps to lots without inventing cash.
//! Cycle cash is sale proceeds minus purchase debits minus fees plus rebates.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    account::{
        ExactLedger, FeeAccumulatorBook, FeeBreakdown, LedgerError, LedgerFill, LiquidityRole,
        QuadraticFeeModel,
    },
    domain::{ContractSide, OrderAction},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarvestCycle {
    pub side: ContractSide,
    pub quantity: Decimal,
    pub purchase_debit: Decimal,
    pub sale_proceeds: Decimal,
    pub fees: Decimal,
    pub rebates: Decimal,
    pub cash: Decimal,
    pub generation: String,
    pub complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct OpenLot {
    side: ContractSide,
    remaining: Decimal,
    unit_debit: Decimal,
    unit_fee: Decimal,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HarvestLedger {
    pub exact: ExactLedger,
    pub fee_book: FeeAccumulatorBook,
    pub cycles: Vec<HarvestCycle>,
    pub incomplete: Vec<HarvestCycle>,
    lots: Vec<OpenLot>,
    generation: String,
}

impl HarvestLedger {
    pub fn new(ticker: impl Into<String>, generation: impl Into<String>) -> Self {
        let ticker = ticker.into();
        Self {
            exact: ExactLedger::new(ticker),
            fee_book: FeeAccumulatorBook::default(),
            cycles: Vec::new(),
            incomplete: Vec::new(),
            lots: Vec::new(),
            generation: generation.into(),
        }
    }

    pub fn reset_generation(&mut self, ticker: impl Into<String>, generation: impl Into<String>) {
        let residuals = self.residual_cycles();
        self.incomplete.extend(residuals);
        self.exact = ExactLedger::new(ticker);
        self.fee_book = FeeAccumulatorBook::default();
        self.lots.clear();
        self.generation = generation.into();
    }

    pub fn apply_fill(
        &mut self,
        fill_id: impl Into<String>,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
        price: Decimal,
        quantity: Decimal,
        liquidity: LiquidityRole,
        fee_model: &QuadraticFeeModel,
    ) -> Result<FeeBreakdown, LedgerError> {
        self.apply_fill_with_venue_fee(
            fill_id, order_id, side, action, price, quantity, liquidity, fee_model, None,
        )
    }

    /// `venue_average_fee` is Kalshi `average_fee_paid` (per contract). Absent → quadratic.
    pub fn apply_fill_with_venue_fee(
        &mut self,
        fill_id: impl Into<String>,
        order_id: &str,
        side: ContractSide,
        action: OrderAction,
        price: Decimal,
        quantity: Decimal,
        liquidity: LiquidityRole,
        fee_model: &QuadraticFeeModel,
        venue_average_fee: Option<Decimal>,
    ) -> Result<FeeBreakdown, LedgerError> {
        let fill_id = fill_id.into();
        if let Some(existing) = self.exact.fills_by_id.get(&fill_id) {
            // Deduplicate before fee accumulation or lot mutation. A retry can
            // carry the same venue fill_id through a different ingest path.
            return Ok(existing.fees.clone());
        }
        let fees = if let Some(average) = venue_average_fee.filter(|fee| *fee >= Decimal::ZERO) {
            let raw = average * quantity;
            self.fee_book.apply_fill_with_raw_trade_fee(
                fee_model, order_id, action, price, quantity, liquidity, raw,
            )?
        } else {
            self.fee_book
                .apply_fill(fee_model, order_id, action, price, quantity, liquidity)?
        };
        let fill = LedgerFill {
            fill_id,
            order_id: order_id.to_owned(),
            contract_side: side,
            action,
            price,
            quantity,
            fees: fees.clone(),
        };
        self.exact.apply_fill(fill)?;
        match action {
            OrderAction::Buy => self.lots.push(OpenLot {
                side,
                remaining: quantity,
                unit_debit: price,
                unit_fee: if quantity > Decimal::ZERO {
                    fees.net_fee / quantity
                } else {
                    Decimal::ZERO
                },
            }),
            OrderAction::Sell => self.close_lots(side, quantity, price, fees.net_fee, fees.rebate),
        }
        Ok(fees)
    }

    /// Official net maps to internal lots. Cash is not invented.
    pub fn map_official_net(&mut self, position_fp: Decimal) {
        let cash = self.exact.realized_cash;
        if position_fp >= Decimal::ZERO {
            self.exact.gross_yes = position_fp;
            self.exact.gross_no = Decimal::ZERO;
        } else {
            self.exact.gross_yes = Decimal::ZERO;
            self.exact.gross_no = -position_fp;
        }
        self.exact.net_directional = self.exact.gross_yes - self.exact.gross_no;
        self.exact.realized_cash = cash;
    }

    pub fn cash(&self) -> Decimal {
        self.exact.realized_cash
    }

    /// Settle every open lot exactly once at the binary venue outcome.
    pub fn settle(&mut self, outcome: ContractSide) -> Decimal {
        let payout = self.exact.apply_settlement(outcome);
        for lot in self.lots.drain(..) {
            if lot.remaining <= Decimal::ZERO {
                continue;
            }
            let sale_proceeds = if lot.side == outcome {
                lot.remaining
            } else {
                Decimal::ZERO
            };
            let purchase_debit = lot.unit_debit * lot.remaining;
            let fees = lot.unit_fee * lot.remaining;
            self.cycles.push(HarvestCycle {
                side: lot.side,
                quantity: lot.remaining,
                purchase_debit,
                sale_proceeds,
                fees,
                rebates: Decimal::ZERO,
                cash: sale_proceeds - purchase_debit - fees,
                generation: self.generation.clone(),
                complete: true,
            });
        }
        payout
    }

    pub fn residuals_display(&self) -> String {
        format!(
            "YES {} / NO {} open lots; {} incomplete cycles",
            self.exact.gross_yes,
            self.exact.gross_no,
            self.incomplete.len()
        )
    }

    fn close_lots(
        &mut self,
        side: ContractSide,
        mut quantity: Decimal,
        sale_price: Decimal,
        sale_fee: Decimal,
        rebate: Decimal,
    ) {
        // R1.3 (N5): apportion the sale fee and rebate across the closed lots by
        // a FIXED denominator captured once. The per-iteration denominators used
        // before shrank as `quantity` decreased, over-booking the sale fee when
        // one sell closed multiple lots and inventing the rebate's shape.
        let total = quantity;
        let mut i = 0;
        while quantity > Decimal::ZERO && i < self.lots.len() {
            if self.lots[i].side != side {
                i += 1;
                continue;
            }
            let take = self.lots[i].remaining.min(quantity);
            let purchase = self.lots[i].unit_debit * take;
            let entry_fee = self.lots[i].unit_fee * take;
            let proceeds = sale_price * take;
            let fee_share = if total > Decimal::ZERO {
                sale_fee * take / total
            } else {
                Decimal::ZERO
            };
            let rebate_share = if total > Decimal::ZERO {
                rebate * take / total
            } else {
                Decimal::ZERO
            };
            let cash = proceeds - purchase - entry_fee - fee_share + rebate_share;
            self.cycles.push(HarvestCycle {
                side,
                quantity: take,
                purchase_debit: purchase,
                sale_proceeds: proceeds,
                fees: entry_fee + fee_share,
                rebates: rebate_share,
                cash,
                generation: self.generation.clone(),
                complete: true,
            });
            self.lots[i].remaining -= take;
            quantity -= take;
            if self.lots[i].remaining <= Decimal::ZERO {
                self.lots.remove(i);
            } else {
                i += 1;
            }
        }
    }

    fn residual_cycles(&self) -> Vec<HarvestCycle> {
        self.lots
            .iter()
            .filter(|lot| lot.remaining > Decimal::ZERO)
            .map(|lot| HarvestCycle {
                side: lot.side,
                quantity: lot.remaining,
                purchase_debit: lot.unit_debit * lot.remaining,
                sale_proceeds: Decimal::ZERO,
                fees: lot.unit_fee * lot.remaining,
                rebates: Decimal::ZERO,
                cash: Decimal::ZERO,
                generation: self.generation.clone(),
                complete: false,
            })
            .collect()
    }
}
