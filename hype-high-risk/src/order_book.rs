use std::collections::BTreeMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::domain::{BookDelta, BookSide, BookSnapshot, PriceLevel};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PriceBook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    pub sequence: Option<u64>,
    pub checksum: Option<String>,
}

impl PriceBook {
    pub fn apply_snapshot(&mut self, snapshot: &BookSnapshot, sequence: Option<u64>) {
        self.bids.clear();
        self.asks.clear();
        for level in &snapshot.bids {
            if level.quantity > Decimal::ZERO {
                self.bids.insert(level.price, level.quantity);
            }
        }
        for level in &snapshot.asks {
            if level.quantity > Decimal::ZERO {
                self.asks.insert(level.price, level.quantity);
            }
        }
        self.sequence = sequence;
        self.checksum = snapshot.checksum.clone();
    }

    pub fn apply_delta(&mut self, delta: &BookDelta, sequence: Option<u64>) {
        let levels = match delta.side {
            BookSide::Bid => &mut self.bids,
            BookSide::Ask => &mut self.asks,
        };
        if delta.new_quantity <= Decimal::ZERO {
            levels.remove(&delta.price);
        } else {
            levels.insert(delta.price, delta.new_quantity);
        }
        self.sequence = sequence.or(self.sequence);
        if delta.checksum.is_some() {
            self.checksum = delta.checksum.clone();
        }
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bids.iter().next_back().map(|(price, quantity)| PriceLevel {
            price: *price,
            quantity: *quantity,
        })
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks.iter().next().map(|(price, quantity)| PriceLevel {
            price: *price,
            quantity: *quantity,
        })
    }

    pub fn midpoint(&self) -> Option<Decimal> {
        Some((self.best_bid()?.price + self.best_ask()?.price) / Decimal::from(2u32))
    }

    pub fn spread(&self) -> Option<Decimal> {
        Some(self.best_ask()?.price - self.best_bid()?.price)
    }

    pub fn executable_average(&self, side: BookSide, quantity: Decimal) -> Option<Decimal> {
        if quantity <= Decimal::ZERO {
            return None;
        }
        let mut remaining = quantity;
        let mut notional = Decimal::ZERO;
        match side {
            BookSide::Ask => {
                for (price, available) in &self.asks {
                    let take = remaining.min(*available);
                    notional += take * *price;
                    remaining -= take;
                    if remaining <= Decimal::ZERO {
                        break;
                    }
                }
            }
            BookSide::Bid => {
                for (price, available) in self.bids.iter().rev() {
                    let take = remaining.min(*available);
                    notional += take * *price;
                    remaining -= take;
                    if remaining <= Decimal::ZERO {
                        break;
                    }
                }
            }
        }
        if remaining > Decimal::ZERO {
            None
        } else {
            Some(notional / quantity)
        }
    }

    pub fn visible_depth(&self, side: BookSide) -> Decimal {
        match side {
            BookSide::Bid => self.bids.values().copied().sum(),
            BookSide::Ask => self.asks.values().copied().sum(),
        }
    }
}
