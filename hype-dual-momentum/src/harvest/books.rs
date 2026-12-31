//! Causal books become quantity-specific YesBuy, YesSell, NoBuy, NoSell curves.
//! Price convention is bound to dollars. Size walks displayed depth.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    contract_registry::{PriceConvention, PriceGrid},
    domain::{KalshiBookState, PriceLevel},
    order_book::{ExecutableMarketState, ExecutablePath, ExecutionTier},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoundPriceConvention {
    pub convention: PriceConvention,
    pub increment: Decimal,
    pub quantity_increment: Decimal,
}

impl BoundPriceConvention {
    pub fn dollars(quantity_increment: Decimal) -> Self {
        Self {
            convention: PriceConvention::Dollars,
            increment: Decimal::new(1, 3),
            quantity_increment,
        }
    }
}

pub fn dollar_cent_grid() -> PriceGrid {
    PriceGrid {
        minimum: Decimal::new(1, 3),
        maximum: Decimal::new(999, 3),
        increment: Decimal::new(1, 3),
        levels: (1..1000)
            .map(|mills| Decimal::from(mills) / Decimal::from(1000u32))
            .collect(),
        convention: PriceConvention::Dollars,
    }
}

pub fn book_from_yes_no_bids(
    ticker: impl Into<String>,
    yes_bids: Vec<PriceLevel>,
    no_bids: Vec<PriceLevel>,
    quantity_increment: Decimal,
    source_event_id: impl Into<String>,
    observed_monotonic_ns: u64,
) -> Result<ExecutableMarketState, crate::order_book::ExecutableBookError> {
    let book = KalshiBookState {
        market_ticker: ticker.into(),
        yes_bids,
        yes_asks: Vec::new(),
        no_bids,
        no_asks: Vec::new(),
        synchronized: true,
        sequence: None,
    };
    ExecutableMarketState::from_binary_book(
        &book,
        &dollar_cent_grid(),
        quantity_increment,
        source_event_id,
        observed_monotonic_ns,
    )
}

/// Top-of-book only (Archivist b2). Complements bind NO from YES ask.
pub fn book_from_yes_top(
    ticker: impl Into<String>,
    yes_bid: Decimal,
    yes_bid_qty: Decimal,
    yes_ask: Decimal,
    yes_ask_qty: Decimal,
    quantity_increment: Decimal,
    source_event_id: impl Into<String>,
    observed_monotonic_ns: u64,
) -> Result<ExecutableMarketState, crate::order_book::ExecutableBookError> {
    let one = Decimal::ONE;
    let yes_bids = if yes_bid_qty > Decimal::ZERO {
        vec![PriceLevel {
            price: yes_bid,
            quantity: yes_bid_qty,
        }]
    } else {
        Vec::new()
    };
    let no_bids = if yes_ask_qty > Decimal::ZERO {
        vec![PriceLevel {
            price: one - yes_ask,
            quantity: yes_ask_qty,
        }]
    } else {
        Vec::new()
    };
    book_from_yes_no_bids(
        ticker,
        yes_bids,
        no_bids,
        quantity_increment,
        source_event_id,
        observed_monotonic_ns,
    )
}

pub fn four_paths_present(market: &ExecutableMarketState) -> bool {
    [
        ExecutablePath::YesBuy,
        ExecutablePath::YesSell,
        ExecutablePath::NoBuy,
        ExecutablePath::NoSell,
    ]
    .into_iter()
    .all(|path| market.curves.contains_key(&path))
}

pub fn yes_mid(market: &ExecutableMarketState) -> Option<Decimal> {
    let bid = market.curve(ExecutablePath::YesSell).levels.first()?.price;
    let ask = market.curve(ExecutablePath::YesBuy).levels.first()?.price;
    Some((bid + ask) / Decimal::from(2u32))
}

pub fn walk(
    market: &ExecutableMarketState,
    path: ExecutablePath,
    quantity: Decimal,
) -> Result<crate::order_book::ExecutableQuote, crate::order_book::ExecutableBookError> {
    market.quote(path, ExecutionTier::Quantity(quantity))
}
