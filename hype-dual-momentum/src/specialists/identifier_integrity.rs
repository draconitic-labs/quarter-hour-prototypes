use rust_decimal::Decimal;

use super::core::{ConfiguredSpecialist, SpecialistMode};

/// Blueprint specialist: Track the documented HYPEUSD_RTI versus observed UHYPEUSDRTI identifier conflict without normalizing either form by assumption.
pub fn build() -> ConfiguredSpecialist {
    ConfiguredSpecialist::new(
        "identifier_integrity",
        "Track the documented HYPEUSD_RTI versus observed UHYPEUSDRTI identifier conflict without normalizing either form by assumption.",
        SpecialistMode::QualityOnly,
        vec![

        ],
        vec![("hype_integrity", "benchmark_identifier_confirmed"), ("hype_integrity", "rule_text_hash_confirmed")],
        Decimal::ZERO,
    )
}
