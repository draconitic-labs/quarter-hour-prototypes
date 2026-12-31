mod common {
    pub mod phase1;
}

use chrono::Duration;
use kalshi_hype_dual_momentum_bot::{
    contract_registry::{ComparisonSemantics, RoundingMode, RoundingSpecification, TieSemantics},
    domain::BenchmarkObservation,
    settlement::{
        exact_tie_boundary_set, required_remaining_mean, required_remaining_state,
        settlement_outcome, FinalMinuteAccumulator, SampleError, SettlementOutcome,
    },
};
use rust_decimal::Decimal;

use common::phase1::{decimal, time};

#[test]
fn final_minute_uses_exact_exclusive_start_and_inclusive_close() {
    let close = time("2026-08-12T18:15:00Z");
    let mut accumulator = FinalMinuteAccumulator::for_market(close);
    assert_eq!(
        accumulator.apply_timestamped_sample(close - Duration::seconds(60), decimal("40")),
        Err(SampleError::OutsideFinalMinute)
    );
    assert_eq!(
        accumulator
            .apply_timestamped_sample(close - Duration::seconds(59), decimal("41"))
            .unwrap(),
        1
    );
    assert_eq!(
        accumulator
            .apply_timestamped_sample(close - Duration::seconds(1), decimal("59"))
            .unwrap(),
        59
    );
    assert_eq!(
        accumulator
            .apply_timestamped_sample(close, decimal("60"))
            .unwrap(),
        60
    );
    assert_eq!(accumulator.observed_samples, 3);
    assert_eq!(accumulator.observed_sum, decimal("160"));
}

#[test]
fn exact_fixed_point_sum_counts_each_tick_once() {
    let close = time("2026-08-12T18:15:00Z");
    let mut accumulator = FinalMinuteAccumulator::for_market(close);
    for sample_number in 1..=60 {
        let timestamp = close - Duration::seconds(i64::from(60 - sample_number));
        accumulator
            .apply_timestamped_sample(timestamp, Decimal::from(sample_number))
            .unwrap();
    }
    assert_eq!(accumulator.observed_samples, 60);
    assert_eq!(accumulator.observed_sum, Decimal::from(1_830u32));
    assert_eq!(accumulator.remaining_samples(), 0);
    assert_eq!(accumulator.required_remaining_mean(decimal("30.5")), None);
}

#[test]
fn generic_or_out_of_window_running_average_cannot_contaminate_final_minute() {
    let close = time("2026-08-12T18:15:00Z");
    let mut accumulator = FinalMinuteAccumulator::for_market(close);
    let mut observation = BenchmarkObservation {
        product_id: "HYPEUSD_RTI".into(),
        value: decimal("42.10"),
        upstream_timestamp: None,
        sequence: Some(1),
        running_average: Some(decimal("99.99")),
        running_count: Some(60),
    };
    assert_eq!(
        accumulator.apply_official_observation(&observation),
        Err(SampleError::TimestampUnknown)
    );
    assert_eq!(accumulator.observed_samples, 0);
    assert_eq!(accumulator.observed_sum, Decimal::ZERO);

    observation.upstream_timestamp = Some(close - Duration::seconds(60));
    assert_eq!(
        accumulator.apply_official_observation(&observation),
        Err(SampleError::OutsideFinalMinute)
    );
    assert_eq!(accumulator.observed_samples, 0);

    observation.upstream_timestamp = Some(close - Duration::seconds(59));
    assert_eq!(accumulator.apply_official_observation(&observation), Ok(1));
    assert_eq!(accumulator.observed_samples, 1);
    assert_eq!(accumulator.observed_sum, decimal("42.10"));
}

#[test]
fn recursion_matches_direct_recomputation_for_every_nonterminal_k() {
    let total = 60;
    let target = decimal("42.1250");
    let mut sum = Decimal::ZERO;
    for k in 0..60 {
        let current = required_remaining_state(total, k, sum, target).unwrap();
        let next_sample = decimal("41.7500") + Decimal::from(k) / decimal("1000");
        sum += next_sample;
        let direct_after = required_remaining_state(total, k + 1, sum, target);
        let recursive_after = current.after_sample(next_sample);
        assert_eq!(recursive_after, direct_after, "mismatch at k={k}");
        if let (Some(recursive), Some(direct)) = (recursive_after, direct_after) {
            assert_eq!(recursive.mean(), direct.mean());
        }
    }
    assert_eq!(required_remaining_mean(total, 60, sum, target), None);
}

#[test]
fn rounding_and_tie_boundary_sets_are_exact() {
    let half_up = RoundingSpecification {
        precision_increment: decimal("0.01"),
        mode: RoundingMode::HalfUp,
        round_opening: true,
        round_closing: true,
    };
    let boundary =
        exact_tie_boundary_set(decimal("42.00"), &half_up, TieSemantics::NoWins).unwrap();
    assert_eq!(boundary.raw_tie_lower, decimal("41.995"));
    assert_eq!(boundary.raw_tie_upper, decimal("42.005"));
    assert!(boundary.lower_inclusive);
    assert!(!boundary.upper_inclusive);
    assert_eq!(boundary.tie_outcome, SettlementOutcome::No);
    assert!(!boundary.is_empty);
    assert_eq!(
        settlement_outcome(
            decimal("42.00"),
            decimal("42.0049"),
            ComparisonSemantics::GreaterThan,
            TieSemantics::NoWins,
            &half_up,
        )
        .unwrap(),
        SettlementOutcome::No
    );
    assert_eq!(
        settlement_outcome(
            decimal("42.00"),
            decimal("42.005"),
            ComparisonSemantics::GreaterThan,
            TieSemantics::NoWins,
            &half_up,
        )
        .unwrap(),
        SettlementOutcome::Yes
    );

    let half_even = RoundingSpecification {
        mode: RoundingMode::HalfEven,
        ..half_up
    };
    let even = exact_tie_boundary_set(decimal("42.00"), &half_even, TieSemantics::NoWins).unwrap();
    let odd = exact_tie_boundary_set(decimal("42.01"), &half_even, TieSemantics::NoWins).unwrap();
    assert!(even.lower_inclusive && even.upper_inclusive);
    assert!(!odd.lower_inclusive && !odd.upper_inclusive);

    let raw = RoundingSpecification {
        round_opening: false,
        round_closing: false,
        ..half_up
    };
    let point = exact_tie_boundary_set(decimal("42.003"), &raw, TieSemantics::NoWins).unwrap();
    assert_eq!(point.raw_tie_lower, decimal("42.003"));
    assert_eq!(point.raw_tie_upper, decimal("42.003"));
    assert!(point.lower_inclusive && point.upper_inclusive && !point.is_empty);

    let rounded_close_only = RoundingSpecification {
        round_opening: false,
        round_closing: true,
        ..half_up
    };
    let empty =
        exact_tie_boundary_set(decimal("42.003"), &rounded_close_only, TieSemantics::NoWins)
            .unwrap();
    assert!(empty.is_empty);
}
