use rust_decimal::Decimal;
use std::collections::BTreeMap;

use crate::NativePriceKind;

/// Median proxy from the latest received public venue prices.
/// This is not an implementation of the official benchmark methodology and never
/// overwrites an official benchmark relay.
#[derive(Debug, Default, Clone)]
pub struct PublicReplica {
    latest: BTreeMap<String, Decimal>,
}

impl PublicReplica {
    pub fn observe(&mut self, venue: &str, kind: NativePriceKind, value: Decimal) {
        if matches!(
            kind,
            NativePriceKind::Spot | NativePriceKind::Mid | NativePriceKind::Replica
        ) {
            self.latest.insert(venue.to_string(), value);
        }
    }

    pub fn value(&self) -> Option<Decimal> {
        if self.latest.is_empty() {
            return None;
        }
        let mut values: Vec<Decimal> = self.latest.values().copied().collect();
        values.sort();
        let mid = values.len() / 2;
        if values.len() % 2 == 1 {
            Some(values[mid])
        } else {
            Some((values[mid - 1] + values[mid]) / Decimal::from(2))
        }
    }

    pub fn residual(&self, official: Option<Decimal>) -> Option<Decimal> {
        Some(self.value()? - official?)
    }

    pub fn next_official_prediction(&self, official: Option<Decimal>) -> Option<Decimal> {
        match (official, self.value()) {
            (Some(official), Some(replica)) => {
                Some((official * Decimal::new(7, 1)) + (replica * Decimal::new(3, 1)))
            }
            (None, replica) => replica,
            (official, None) => official,
        }
    }

    pub fn venues(&self) -> Vec<String> {
        self.latest.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_is_independent_median() {
        let mut replica = PublicReplica::default();
        replica.observe("bitstamp", NativePriceKind::Spot, Decimal::new(4000, 2));
        replica.observe("coinbase", NativePriceKind::Spot, Decimal::new(4010, 2));
        replica.observe("kraken", NativePriceKind::Spot, Decimal::new(3990, 2));
        assert_eq!(replica.value(), Some(Decimal::new(4000, 2)));
        assert_eq!(
            replica.residual(Some(Decimal::new(4002, 2))),
            Some(Decimal::new(-2, 2))
        );
    }
}
