use rust_decimal::Decimal;

use super::core::{ConfiguredSpecialist, MetricTerm, SpecialistMode};

/// Blueprint specialist: Track bridge inventory, staking flows, and circulating-liquidity changes that can alter native sellable supply.
pub fn build() -> ConfiguredSpecialist {
    ConfiguredSpecialist::new(
        "bridge_staking_inventory",
        "Track bridge inventory, staking flows, and circulating-liquidity changes that can alter native sellable supply.",
        SpecialistMode::Directional,
        vec![
        MetricTerm::new("hyperliquid_inventory", "bridge_net_flow", Decimal::new(45, 2), Decimal::ONE),
        MetricTerm::new("hyperliquid_inventory", "staking_net_flow", Decimal::new(-30, 2), Decimal::ONE),
        MetricTerm::new("hyperliquid_inventory", "circulating_liquidity_change", Decimal::new(25, 2), Decimal::ONE),
        ],
        vec![("hyperliquid_inventory", "bridge_state_freshness"), ("hyperliquid_inventory", "staking_state_freshness")],
        Decimal::new(20, 2),
    )
}
