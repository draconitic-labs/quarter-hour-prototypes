use observer_domain::{ExecutableQuote, ExecutableSurface, MonotonicNanos, OutcomeSide};
use rust_decimal::Decimal;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default)]
pub struct KalshiBinaryBook {
    pub yes_bids: BTreeMap<Decimal, Decimal>,
    pub no_bids: BTreeMap<Decimal, Decimal>,
}

impl KalshiBinaryBook {
    pub fn replace_snapshot(
        &mut self,
        yes: impl IntoIterator<Item = (Decimal, Decimal)>,
        no: impl IntoIterator<Item = (Decimal, Decimal)>,
    ) {
        self.yes_bids = yes
            .into_iter()
            .filter(|(_, q)| *q > Decimal::ZERO)
            .collect();
        self.no_bids = no.into_iter().filter(|(_, q)| *q > Decimal::ZERO).collect();
    }

    pub fn apply_delta(&mut self, side: OutcomeSide, price: Decimal, delta: Decimal) {
        let map = match side {
            OutcomeSide::Yes => &mut self.yes_bids,
            OutcomeSide::No => &mut self.no_bids,
        };
        let next = map.get(&price).copied().unwrap_or(Decimal::ZERO) + delta;
        if next <= Decimal::ZERO {
            map.remove(&price);
        } else {
            map.insert(price, next);
        }
    }

    pub fn executable_surface(&self, quantity: Decimal, now: MonotonicNanos) -> ExecutableSurface {
        let one = Decimal::ONE;
        let yes_best_bid = self.yes_bids.last_key_value().map(|(p, _)| *p);
        let no_best_bid = self.no_bids.last_key_value().map(|(p, _)| *p);
        let yes_best_ask = no_best_bid.map(|p| one - p);
        let no_best_ask = yes_best_bid.map(|p| one - p);
        ExecutableSurface {
            evaluation_quantity: quantity,
            yes_buy: walk_complement(&self.no_bids, quantity),
            yes_sell: walk_bids(&self.yes_bids, quantity),
            no_buy: walk_complement(&self.yes_bids, quantity),
            no_sell: walk_bids(&self.no_bids, quantity),
            yes_best_bid,
            yes_best_ask,
            no_best_bid,
            no_best_ask,
            updated_monotonic_ns: now,
        }
    }
}

fn walk_bids(levels: &BTreeMap<Decimal, Decimal>, requested: Decimal) -> ExecutableQuote {
    let mut remaining = requested;
    let mut filled = Decimal::ZERO;
    let mut notional = Decimal::ZERO;
    let mut worst = None;
    for (price, quantity) in levels.iter().rev() {
        if remaining <= Decimal::ZERO {
            break;
        }
        let take = (*quantity).min(remaining);
        filled += take;
        notional += take * *price;
        remaining -= take;
        worst = Some(*price);
    }
    ExecutableQuote {
        quantity: requested,
        average_price: if filled > Decimal::ZERO {
            Some(notional / filled)
        } else {
            None
        },
        worst_price: worst,
        available_quantity: filled,
    }
}

fn walk_complement(
    opposite_bids: &BTreeMap<Decimal, Decimal>,
    requested: Decimal,
) -> ExecutableQuote {
    let mut quote = walk_bids(opposite_bids, requested);
    quote.average_price = quote.average_price.map(|p| Decimal::ONE - p);
    quote.worst_price = quote.worst_price.map(|p| Decimal::ONE - p);
    quote
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn derives_yes_ask_from_no_bid_without_treating_no_as_decorative() {
        let mut book = KalshiBinaryBook::default();
        book.no_bids
            .insert(Decimal::new(41, 2), Decimal::new(10, 0));
        book.yes_bids
            .insert(Decimal::new(57, 2), Decimal::new(8, 0));
        let surface = book.executable_surface(Decimal::ONE, 0);
        assert_eq!(surface.yes_best_ask, Some(Decimal::new(59, 2)));
        assert_eq!(surface.no_best_ask, Some(Decimal::new(43, 2)));
    }

    #[test]
    fn walks_quantity_specific_yes_and_no_independently() {
        let mut book = KalshiBinaryBook::default();
        book.yes_bids
            .insert(Decimal::new(57, 2), Decimal::new(8, 0));
        book.yes_bids
            .insert(Decimal::new(56, 2), Decimal::new(5, 0));
        book.no_bids
            .insert(Decimal::new(41, 2), Decimal::new(10, 0));
        book.no_bids.insert(Decimal::new(40, 2), Decimal::new(4, 0));
        let ten = Decimal::new(10, 0);
        let surface = book.executable_surface(ten, 0);
        assert_eq!(surface.yes_buy.average_price, Some(Decimal::new(59, 2)));
        assert_eq!(surface.yes_buy.available_quantity, ten);
        assert_eq!(surface.yes_sell.average_price, Some(Decimal::new(568, 3)));
        assert_eq!(surface.no_buy.average_price, Some(Decimal::new(432, 3)));
        assert_eq!(surface.no_sell.average_price, Some(Decimal::new(41, 2)));
    }

    #[test]
    fn reports_partial_fill_when_depth_is_thin() {
        let mut book = KalshiBinaryBook::default();
        book.no_bids.insert(Decimal::new(40, 2), Decimal::new(3, 0));
        let surface = book.executable_surface(Decimal::new(10, 0), 0);
        assert_eq!(surface.yes_buy.available_quantity, Decimal::new(3, 0));
        assert_eq!(surface.yes_buy.average_price, Some(Decimal::new(60, 2)));
    }

    #[test]
    fn book_matrix_covers_empty_one_sided_thin_crossed_and_extremes() {
        let empty = KalshiBinaryBook::default().executable_surface(Decimal::TEN, 0);
        assert!(empty.yes_buy.average_price.is_none());
        assert!(empty.no_buy.average_price.is_none());

        let mut yes_only = KalshiBinaryBook::default();
        yes_only
            .yes_bids
            .insert(Decimal::new(57, 2), Decimal::new(8, 0));
        let surface = yes_only.executable_surface(Decimal::TEN, 0);
        assert!(surface.yes_buy.average_price.is_none());
        assert!(surface.no_buy.average_price.is_some());

        let mut no_only = KalshiBinaryBook::default();
        no_only
            .no_bids
            .insert(Decimal::new(41, 2), Decimal::new(8, 0));
        let surface = no_only.executable_surface(Decimal::TEN, 0);
        assert!(surface.yes_buy.average_price.is_some());
        assert!(surface.no_buy.average_price.is_none());

        let mut thin = KalshiBinaryBook::default();
        thin.yes_bids.insert(Decimal::new(1, 3), Decimal::new(1, 0));
        thin.no_bids
            .insert(Decimal::new(999, 3), Decimal::new(1, 0));
        let surface = thin.executable_surface(Decimal::TEN, 0);
        assert_eq!(surface.yes_buy.available_quantity, Decimal::ONE);
        assert_eq!(surface.no_buy.available_quantity, Decimal::ONE);

        let mut crossed = KalshiBinaryBook::default();
        crossed.yes_bids.insert(Decimal::new(60, 2), Decimal::TEN);
        crossed.no_bids.insert(Decimal::new(50, 2), Decimal::TEN);
        let surface = crossed.executable_surface(Decimal::ONE, 0);
        assert_eq!(surface.yes_best_ask, Some(Decimal::new(50, 2)));
        assert_eq!(surface.no_best_ask, Some(Decimal::new(40, 2)));
    }
}
