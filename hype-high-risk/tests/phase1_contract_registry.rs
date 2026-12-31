mod common {
    pub mod phase1;
}

use kalshi_hype_dual_momentum_bot::contract_registry::{
    BenchmarkMethodology, ConstituentRecord, ContractIdentityGuard, ContractRuntimeObservations,
    DiscoverySnapshot, IdentityDecision, IdentityFreeze, VersionedBenchmarkReplica,
};
use rust_decimal::Decimal;

use common::phase1::{contract, event, market, series, time};

#[test]
fn discovery_joins_metadata_and_binds_distinct_current_and_next_generations() {
    let current = contract(0);
    let next = contract(1);
    let mut wrong_join = contract(2);
    wrong_join.event_ticker = "UNRELATED-EVENT".into();
    let snapshot = DiscoverySnapshot {
        observed_at: time("2026-08-12T18:07:30Z"),
        series: vec![series()],
        events: vec![event(&current), event(&next)],
        markets: vec![
            market(next.clone()),
            market(wrong_join),
            market(current.clone()),
        ],
    };

    let found = snapshot
        .bind_current_and_next("KXHYPE15M")
        .expect("metadata joins exactly");
    assert_eq!(found.current.generation_id, "generation-0");
    assert_eq!(found.next.generation_id, "generation-1");
    assert_ne!(found.current.market_ticker, found.next.market_ticker);
}

#[test]
fn contract_record_is_lossless_across_json_round_trip() {
    let original = contract(0);
    let encoded = serde_json::to_string_pretty(&original).expect("serialize contract");
    let decoded = serde_json::from_str(&encoded).expect("deserialize contract");
    assert_eq!(original, decoded);
}

#[test]
fn identity_guard_never_normalizes_aliases_or_conflicting_rules() {
    let canonical = contract(0);
    let guard =
        ContractIdentityGuard::new("KXHYPE15M", "HYPEUSD_RTI", canonical.rule.sha256.clone());
    assert_eq!(guard.evaluate(&canonical), IdentityDecision::Bound);

    for alias in ["UHYPEUSDRTI", "HYPEUSDRTI"] {
        let mut changed = canonical.clone();
        changed.settlement_source.identifier = alias.into();
        assert_eq!(
            guard.evaluate(&changed),
            IdentityDecision::Frozen(IdentityFreeze::BenchmarkIdentifierMismatch {
                expected: "HYPEUSD_RTI".into(),
                observed: alias.into(),
            })
        );
    }
    let mut conflicting_rule = canonical.clone();
    conflicting_rule.rule.sha256 = "different-rule".into();
    assert!(matches!(
        guard.evaluate(&conflicting_rule),
        IdentityDecision::Frozen(IdentityFreeze::RuleTextHashMismatch { .. })
    ));
    let mut different_valid_rule = canonical.clone();
    different_valid_rule.rule =
        kalshi_hype_dual_momentum_bot::contract_registry::RuleIdentity::from_exact_text(
            "different but internally valid rule",
            "2026-08-12",
        );
    assert!(matches!(
        guard.evaluate(&different_valid_rule),
        IdentityDecision::Frozen(IdentityFreeze::RuleHashMismatch { .. })
    ));
    let mut unknown = canonical;
    unknown.settlement_source.identifier.clear();
    assert_eq!(
        guard.evaluate(&unknown),
        IdentityDecision::Frozen(IdentityFreeze::UnknownIdentifier)
    );
}

#[test]
fn generic_trailing_average_cannot_populate_opening_reference() {
    let mut observations = ContractRuntimeObservations::default();
    observations.observe_generic_trailing_average(Decimal::new(421234, 4));
    assert_eq!(
        observations.generic_trailing_benchmark_average,
        Some(Decimal::new(421234, 4))
    );
    assert!(observations.verified_opening_reference.is_none());

    observations.bind_rule_opening(contract(0).opening_reference);
    assert_eq!(
        observations
            .verified_opening_reference
            .as_ref()
            .map(|binding| binding.value()),
        Some(Decimal::new(421250, 4))
    );
}

fn methodology(version: &str) -> BenchmarkMethodology {
    BenchmarkMethodology {
        identifier: "HYPEUSD_RTI".into(),
        version: version.into(),
        effective_date: "2026-07-27".into(),
        depth_utilization: Decimal::new(1, 2),
        error_threshold: Decimal::new(10, 2),
        observation_interval_ms: 1_000,
        lag_limit_ms: 30_000,
        dynamic_spacing: true,
        dynamic_cap: true,
    }
}

fn constituents() -> Vec<ConstituentRecord> {
    ["Bitstamp", "Coinbase", "Kraken"]
        .into_iter()
        .map(|venue| ConstituentRecord {
            venue: venue.into(),
            instrument: "HYPE-USD".into(),
            enabled: true,
        })
        .collect()
}

#[test]
fn methodology_and_constituent_changes_create_new_replica_state() {
    let baseline = VersionedBenchmarkReplica::new(methodology("15.5"), constituents()).unwrap();
    let changed_method =
        VersionedBenchmarkReplica::new(methodology("15.6"), constituents()).unwrap();
    let mut changed_constituents = constituents();
    changed_constituents.push(ConstituentRecord {
        venue: "FourthVenue".into(),
        instrument: "HYPE-USD".into(),
        enabled: true,
    });
    let changed_registry =
        VersionedBenchmarkReplica::new(methodology("15.5"), changed_constituents).unwrap();

    assert_ne!(baseline.state_id(), changed_method.state_id());
    assert_ne!(baseline.state_id(), changed_registry.state_id());
    assert_eq!(
        baseline.methodology_sha256,
        changed_registry.methodology_sha256
    );
    assert_eq!(
        baseline.constituent_registry_sha256,
        changed_method.constituent_registry_sha256
    );
}
