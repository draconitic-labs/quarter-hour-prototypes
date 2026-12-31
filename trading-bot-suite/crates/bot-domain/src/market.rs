use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::fixed::{MoneyMicros, PriceMicros, QuantityCenticontracts};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Asset {
    Btc,
    Doge,
    Sol,
}

impl Asset {
    #[must_use]
    pub const fn series(self) -> &'static str {
        match self {
            Self::Btc => "KXBTC15M",
            Self::Doge => "KXDOGE15M",
            Self::Sol => "KXSOL15M",
        }
    }

    #[must_use]
    pub const fn display(self) -> &'static str {
        match self {
            Self::Btc => "BTC",
            Self::Doge => "DOGE",
            Self::Sol => "SOL",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub enum RuntimeState {
    Booting,
    Connecting,
    ReadyOff,
    TradingOn,
    Stopping,
    StoppedWithPosition,
    Faulted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Outcome {
    Yes,
    No,
}

impl Outcome {
    #[must_use]
    pub const fn opposite(self) -> Self {
        match self {
            Self::Yes => Self::No,
            Self::No => Self::Yes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceDirection {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceRange {
    pub start: PriceMicros,
    pub end_exclusive: PriceMicros,
    pub tick: PriceMicros,
}

impl PriceRange {
    pub fn new(
        start: PriceMicros,
        end_exclusive: PriceMicros,
        tick: PriceMicros,
    ) -> Result<Self, MarketError> {
        if start >= end_exclusive || tick.is_zero() {
            return Err(MarketError::InvalidPriceRange);
        }
        Ok(Self {
            start,
            end_exclusive,
            tick,
        })
    }

    #[must_use]
    pub fn contains(&self, price: PriceMicros) -> bool {
        price >= self.start && price < self.end_exclusive
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceRangeSet(pub Vec<PriceRange>);

impl PriceRangeSet {
    pub fn new(mut ranges: Vec<PriceRange>) -> Result<Self, MarketError> {
        ranges.sort_by_key(|range| range.start);
        if ranges.is_empty()
            || ranges
                .windows(2)
                .any(|pair| pair[0].end_exclusive > pair[1].start)
        {
            return Err(MarketError::InvalidPriceRange);
        }
        Ok(Self(ranges))
    }

    pub fn snap_price(
        &self,
        desired: PriceMicros,
        direction: PriceDirection,
    ) -> Option<PriceMicros> {
        let range = self
            .0
            .iter()
            .find(|range| range.contains(desired))
            .or_else(|| {
                self.0
                    .iter()
                    .rev()
                    .find(|range| desired >= range.end_exclusive)
            })?;
        let relative = desired.raw().saturating_sub(range.start.raw());
        let ticks = match direction {
            PriceDirection::Buy => relative.div_euclid(range.tick.raw()),
            PriceDirection::Sell => {
                let quotient = relative.div_euclid(range.tick.raw());
                if relative.rem_euclid(range.tick.raw()) == 0 {
                    quotient
                } else {
                    quotient + 1
                }
            }
        };
        let snapped = range
            .start
            .raw()
            .saturating_add(ticks.saturating_mul(range.tick.raw()));
        let candidate = PriceMicros::from_raw(snapped);
        if range.contains(candidate) {
            Some(candidate)
        } else {
            match direction {
                PriceDirection::Buy => Some(PriceMicros::from_raw(
                    range.end_exclusive.raw().saturating_sub(range.tick.raw()),
                )),
                PriceDirection::Sell => self
                    .0
                    .iter()
                    .find(|next| next.start >= desired)
                    .map(|next| next.start),
            }
        }
    }

    #[must_use]
    pub fn contains(&self, price: PriceMicros) -> bool {
        self.0.iter().any(|range| range.contains(price))
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MarketError {
    #[error("price range is empty, overlapping, or has a zero tick")]
    InvalidPriceRange,
    #[error("quantity or price is invalid for exact book math")]
    InvalidBookValue,
    #[error("insufficient executable quantity: requested {requested}, available {available}")]
    InsufficientQuantity {
        requested: QuantityCenticontracts,
        available: QuantityCenticontracts,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: PriceMicros,
    pub quantity: QuantityCenticontracts,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ExecutableBook {
    /// All keys are YES-coordinate prices. `yes_asks` can be built from NO bids
    /// by complementing the wire price exactly once.
    pub yes_bids: BTreeMap<PriceMicros, QuantityCenticontracts>,
    pub yes_asks: BTreeMap<PriceMicros, QuantityCenticontracts>,
    pub version: u64,
}

impl ExecutableBook {
    pub fn set_bid(
        &mut self,
        outcome: Outcome,
        wire_price: PriceMicros,
        quantity: QuantityCenticontracts,
    ) -> Result<(), MarketError> {
        if wire_price.complement().is_none() || quantity.raw() < 0 {
            return Err(MarketError::InvalidBookValue);
        }
        let (book, price) = match outcome {
            Outcome::Yes => (&mut self.yes_bids, wire_price),
            Outcome::No => (
                &mut self.yes_asks,
                wire_price
                    .complement()
                    .ok_or(MarketError::InvalidBookValue)?,
            ),
        };
        if quantity.is_zero() {
            book.remove(&price);
        } else {
            book.insert(price, quantity);
        }
        self.version = self.version.saturating_add(1);
        Ok(())
    }

    pub fn apply_bid_delta(
        &mut self,
        outcome: Outcome,
        wire_price: PriceMicros,
        delta: i64,
    ) -> Result<(), MarketError> {
        let current = match outcome {
            Outcome::Yes => self.yes_bids.get(&wire_price).copied(),
            Outcome::No => wire_price
                .complement()
                .and_then(|price| self.yes_asks.get(&price).copied()),
        }
        .unwrap_or_default();
        let next = current.raw().saturating_add(delta);
        if next < 0 {
            return Err(MarketError::InvalidBookValue);
        }
        self.set_bid(outcome, wire_price, QuantityCenticontracts::from_raw(next))
    }

    #[must_use]
    pub fn best_bid(&self) -> Option<BookLevel> {
        self.yes_bids
            .iter()
            .next_back()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
    }

    #[must_use]
    pub fn best_ask(&self) -> Option<BookLevel> {
        self.yes_asks
            .iter()
            .next()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
    }

    #[must_use]
    pub fn best_wire_bid(&self, outcome: Outcome) -> Option<BookLevel> {
        match outcome {
            Outcome::Yes => self.best_bid(),
            Outcome::No => self.yes_asks.iter().next().and_then(|(price, quantity)| {
                price.complement().map(|wire| BookLevel {
                    price: wire,
                    quantity: *quantity,
                })
            }),
        }
    }

    #[must_use]
    pub fn best_wire_ask(&self, outcome: Outcome) -> Option<BookLevel> {
        match outcome {
            Outcome::Yes => self.best_ask(),
            Outcome::No => self
                .yes_bids
                .iter()
                .next_back()
                .and_then(|(price, quantity)| {
                    price.complement().map(|wire| BookLevel {
                        price: wire,
                        quantity: *quantity,
                    })
                }),
        }
    }

    #[must_use]
    pub fn buy_levels(&self, outcome: Outcome) -> Vec<BookLevel> {
        match outcome {
            Outcome::Yes => self
                .yes_asks
                .iter()
                .map(|(price, quantity)| BookLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect(),
            Outcome::No => self
                .yes_bids
                .iter()
                .rev()
                .filter_map(|(price, quantity)| {
                    price.complement().map(|wire| BookLevel {
                        price: wire,
                        quantity: *quantity,
                    })
                })
                .collect(),
        }
    }

    #[must_use]
    pub fn sell_levels(&self, outcome: Outcome) -> Vec<BookLevel> {
        match outcome {
            Outcome::Yes => self
                .yes_bids
                .iter()
                .rev()
                .map(|(price, quantity)| BookLevel {
                    price: *price,
                    quantity: *quantity,
                })
                .collect(),
            Outcome::No => self
                .yes_asks
                .iter()
                .filter_map(|(price, quantity)| {
                    price.complement().map(|wire| BookLevel {
                        price: wire,
                        quantity: *quantity,
                    })
                })
                .collect(),
        }
    }

    pub fn walk_buy(
        &self,
        outcome: Outcome,
        requested: QuantityCenticontracts,
    ) -> Result<(QuantityCenticontracts, MoneyMicros), MarketError> {
        walk(self.buy_levels(outcome), requested)
    }

    pub fn walk_sell(
        &self,
        outcome: Outcome,
        requested: QuantityCenticontracts,
    ) -> Result<(QuantityCenticontracts, MoneyMicros), MarketError> {
        walk(self.sell_levels(outcome), requested)
    }
}

fn walk(
    levels: Vec<BookLevel>,
    requested: QuantityCenticontracts,
) -> Result<(QuantityCenticontracts, MoneyMicros), MarketError> {
    if requested.raw() < 0 {
        return Err(MarketError::InvalidBookValue);
    }
    let mut remaining = requested.raw();
    let mut filled = 0_i64;
    let mut notional = 0_i128;
    for level in levels {
        if remaining == 0 {
            break;
        }
        let take = remaining.min(level.quantity.raw());
        filled = filled.saturating_add(take);
        remaining = remaining.saturating_sub(take);
        notional = notional
            .saturating_add(i128::from(take).saturating_mul(i128::from(level.price.raw())) / 100);
    }
    if filled < requested.raw() {
        return Err(MarketError::InsufficientQuantity {
            requested,
            available: QuantityCenticontracts::from_raw(filled),
        });
    }
    Ok((
        QuantityCenticontracts::from_raw(filled),
        MoneyMicros::from_raw(i64::try_from(notional).map_err(|_| MarketError::InvalidBookValue)?),
    ))
}

#[cfg(test)]
mod tests {
    use super::{ExecutableBook, Outcome, PriceDirection, PriceRange, PriceRangeSet};
    use crate::{PriceMicros, QuantityCenticontracts};

    fn price(value: &str) -> PriceMicros {
        PriceMicros::from_decimal(value).unwrap()
    }

    #[test]
    fn no_bid_becomes_yes_ask_and_complements_back_on_wire() {
        let mut book = ExecutableBook::default();
        book.set_bid(
            Outcome::Yes,
            price("0.40"),
            QuantityCenticontracts::from_decimal("2.00").unwrap(),
        )
        .unwrap();
        book.set_bid(
            Outcome::No,
            price("0.35"),
            QuantityCenticontracts::from_decimal("1.50").unwrap(),
        )
        .unwrap();
        assert_eq!(book.best_bid().unwrap().price, price("0.40"));
        assert_eq!(book.best_ask().unwrap().price, price("0.65"));
        assert_eq!(
            book.best_wire_bid(Outcome::No).unwrap().price,
            price("0.35")
        );
    }

    #[test]
    fn walk_is_quantity_aware_and_returns_none_like_error_when_short() {
        let mut book = ExecutableBook::default();
        book.set_bid(
            Outcome::No,
            price("0.50"),
            QuantityCenticontracts::from_decimal("0.50").unwrap(),
        )
        .unwrap();
        assert!(
            book.walk_buy(
                Outcome::No,
                QuantityCenticontracts::from_decimal("0.60").unwrap()
            )
            .is_err()
        );
    }

    #[test]
    fn range_snapping_never_crosses_requested_side() {
        let ranges = PriceRangeSet::new(vec![
            PriceRange::new(price("0.00"), price("0.50"), price("0.01")).unwrap(),
            PriceRange::new(price("0.50"), price("1.00"), price("0.005")).unwrap(),
        ])
        .unwrap();
        assert_eq!(
            ranges
                .snap_price(price("0.497"), PriceDirection::Buy)
                .unwrap(),
            price("0.49")
        );
        assert_eq!(
            ranges
                .snap_price(price("0.497"), PriceDirection::Sell)
                .unwrap(),
            price("0.50")
        );
    }
}
