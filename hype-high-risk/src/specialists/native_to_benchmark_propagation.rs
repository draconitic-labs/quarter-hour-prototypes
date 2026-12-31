use rust_decimal::Decimal;

use super::core::{ConfiguredSpecialist, MetricTerm, SpecialistMode};

/// Blueprint specialist: Estimate movement from native Hyperliquid spot and perpetual futures into the external settlement constituents.
pub fn build() -> ConfiguredSpecialist {
    ConfiguredSpecialist::new(
        "native_to_benchmark_propagation",
        "Estimate movement from native Hyperliquid spot and perpetual futures into the external settlement constituents.",
        SpecialistMode::Directional,
        vec![
        MetricTerm::new("hyperliquid", "native_spot_return", Decimal::new(45, 2), Decimal::ONE),
        MetricTerm::new("hyperliquid", "perpetual_return", Decimal::new(35, 2), Decimal::ONE),
        MetricTerm::new("hype_benchmark", "constituent_return", Decimal::new(-30, 2), Decimal::ONE),
        ],
        vec![("hyperliquid", "native_market_health"), ("hype_benchmark", "constituent_mesh_health")],
        Decimal::new(45, 2),
    )
}
