use rust_decimal::Decimal;

use super::core::{ConfiguredSpecialist, MetricTerm, SpecialistMode};

/// Blueprint specialist: Represent liquidation bursts, open-interest change, funding pressure, and backstop-liquidity behavior.
pub fn build() -> ConfiguredSpecialist {
    ConfiguredSpecialist::new(
        "liquidation_backstop",
        "Represent liquidation bursts, open-interest change, funding pressure, and backstop-liquidity behavior.",
        SpecialistMode::Directional,
        vec![
        MetricTerm::new("hyperliquid", "liquidation_signed_notional", Decimal::new(55, 2), Decimal::ONE),
        MetricTerm::new("hyperliquid", "open_interest_change", Decimal::new(25, 2), Decimal::ONE),
        MetricTerm::new("hyperliquid", "funding_change", Decimal::new(20, 2), Decimal::ONE),
        ],
        vec![("hyperliquid", "liquidation_stream_coverage"), ("hyperliquid", "perpetual_context_freshness")],
        Decimal::new(55, 2),
    )
}
