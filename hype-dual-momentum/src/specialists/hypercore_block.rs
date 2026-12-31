use rust_decimal::Decimal;

use super::core::{ConfiguredSpecialist, MetricTerm, SpecialistMode};

/// Blueprint specialist: Use HyperCore block order flow, order-book state, and block-time variation as an event-native motion witness.
pub fn build() -> ConfiguredSpecialist {
    ConfiguredSpecialist::new(
        "hypercore_block",
        "Use HyperCore block order flow, order-book state, and block-time variation as an event-native motion witness.",
        SpecialistMode::Directional,
        vec![
        MetricTerm::new("hypercore", "block_signed_flow", Decimal::new(50, 2), Decimal::ONE),
        MetricTerm::new("hypercore", "book_imbalance", Decimal::new(35, 2), Decimal::ONE),
        MetricTerm::new("hypercore", "block_interval_pressure", Decimal::new(15, 2), Decimal::ONE),
        ],
        vec![("hypercore", "block_stream_health"), ("hypercore", "book_sequence_health")],
        Decimal::new(40, 2),
    )
}
