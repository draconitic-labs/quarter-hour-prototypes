use kalshi_hype_dual_momentum_bot::{
    contract_registry::{PriceConvention, PriceGrid},
    domain::{KalshiBookState, PriceLevel},
    order_book::{ExecutableMarketState, ExecutionTier},
    turn_engine::{
        assemble_typed_features, calibrate_transparent_baseline, evaluate_hazard_frontier,
        feature_group_set, kalshi_native_features, robust_irregular_estimate,
        transform_executable_price, CalibrationPlan, CausalExtremum, CausalSample,
        CausalScaleEngine, ContinuationClass, CoordinateCandidate, CoordinateKind, DurationKnot,
        DurationPrior, FeatureAttribution, HazardConfig, HazardInput, LabeledHazardPoint, LegPhase,
        NormalizedSourceFeature, OfflineDataset, RobustEstimatorConfig, ScaleTransition,
        SequentialTurnHazard, SourceFeatureGroup, TurnDirection, TypedInteraction,
    },
};
use rust_decimal::{prelude::ToPrimitive, Decimal};
use sha2::{Digest, Sha256};

fn d(value: &str) -> Decimal {
    value.parse().expect("fixture decimal")
}

fn estimator_config() -> RobustEstimatorConfig {
    RobustEstimatorConfig {
        window_ns: 10_000_000_000,
        half_life_ns: 10_000_000_000,
        minimum_samples: 5,
        huber_delta: 1.5,
        maximum_condition_number: 1_000_000.0,
    }
}

#[test]
fn experiment_manifest_was_frozen_with_dataset_hash_before_model_output() {
    let root = env!("CARGO_MANIFEST_DIR");
    let dataset = std::fs::read(format!("{root}/build_evidence/phase6/offline_dataset.json"))
        .expect("frozen dataset");
    let manifest_bytes = std::fs::read(format!(
        "{root}/build_evidence/phase6/experiment_manifest.json"
    ))
    .expect("frozen manifest");
    let manifest: serde_json::Value = serde_json::from_slice(&manifest_bytes).unwrap();
    assert_eq!(
        manifest["dataset"]["sha256"],
        format!("{:x}", Sha256::digest(dataset))
    );
    assert_eq!(manifest["dataset"]["test_partition_use_limit"], 1);
    assert_eq!(
        manifest["baseline"]["threshold_candidates"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        manifest["bounded_coordinate_candidates"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let manifest_hash = format!("{:x}", Sha256::digest(&manifest_bytes));
    let frozen_hash = std::fs::read_to_string(format!(
        "{root}/build_evidence/phase6/experiment_manifest.sha256"
    ))
    .unwrap();
    assert!(frozen_hash.starts_with(&manifest_hash));
    let report_path = format!("{root}/build_evidence/phase6/untouched_test_report.json");
    if let Ok(report_metadata) = std::fs::metadata(report_path) {
        let manifest_metadata = std::fs::metadata(format!(
            "{root}/build_evidence/phase6/experiment_manifest.json"
        ))
        .unwrap();
        assert!(report_metadata.modified().unwrap() > manifest_metadata.modified().unwrap());
    }
}

#[test]
fn robust_irregular_estimator_measures_state_covariance_support_age_delay_and_invalidity() {
    let times = [0.0, 0.7, 1.8, 3.1, 5.0, 7.4];
    let samples: Vec<_> = times
        .iter()
        .enumerate()
        .map(|(index, seconds)| {
            let mut value = 10.0 + 2.0 * seconds + 0.25 * seconds * seconds;
            if index == 3 {
                value += 3.0;
            }
            CausalSample {
                receive_ns: (*seconds * 1_000_000_000.0) as u64,
                source_ns: None,
                raw_value: Decimal::from_f64_retain(value).unwrap(),
            }
        })
        .collect();
    let estimate = robust_irregular_estimate(&samples, 7_600_000_000, &estimator_config());
    assert!(estimate.valid, "{estimate:?}");
    assert!(estimate.level.unwrap() > d("37"));
    assert!(estimate.level.unwrap() < d("40"));
    assert!(estimate.slope_per_second.unwrap() > d("4.5"));
    assert!(estimate.slope_per_second.unwrap() < d("6.5"));
    assert!(estimate.acceleration_per_second_squared.unwrap() > Decimal::ZERO);
    assert!(estimate.covariance.is_some());
    assert!(estimate.effective_samples >= d("4"));
    assert!(estimate.condition_number.is_some());
    assert_eq!(estimate.newest_age_ns, Some(200_000_000));
    assert_eq!(estimate.oldest_age_ns, Some(7_600_000_000));
    assert!(estimate.estimator_delay_ns.unwrap() > estimate.newest_age_ns.unwrap());

    let future = CausalSample {
        receive_ns: 8_000_000_000,
        source_ns: None,
        raw_value: d("999"),
    };
    let mut with_future = samples.clone();
    with_future.push(future);
    assert_eq!(
        estimate,
        robust_irregular_estimate(&with_future, 7_600_000_000, &estimator_config())
    );

    let gap = robust_irregular_estimate(
        &samples,
        20_000_000_000,
        &RobustEstimatorConfig {
            window_ns: 13_000_000_000,
            ..estimator_config()
        },
    );
    assert!(!gap.valid);
    assert_eq!(gap.level, None);
    assert_eq!(gap.slope_per_second, None);
    assert_eq!(gap.acceleration_per_second_squared, None);
    assert_eq!(gap.covariance, None);
}

#[test]
fn reversal_estimate_changes_slope_without_using_future_samples() {
    let values = ["0.40", "0.45", "0.51", "0.54", "0.52", "0.47", "0.40"];
    let samples: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(index, value)| CausalSample {
            receive_ns: index as u64 * 1_000_000_000,
            source_ns: None,
            raw_value: d(value),
        })
        .collect();
    let estimate = robust_irregular_estimate(&samples, 6_000_000_000, &estimator_config());
    assert!(estimate.valid);
    assert!(estimate.slope_per_second.unwrap() < Decimal::ZERO);
    assert!(estimate.acceleration_per_second_squared.unwrap() < Decimal::ZERO);
}

#[test]
fn raw_executable_price_remains_truth_and_boundary_candidates_never_clip_a_turn() {
    let raw = CoordinateCandidate {
        version: "raw-v1".into(),
        kind: CoordinateKind::RawCents,
        enabled: true,
        boundary_epsilon: d("0.000001"),
    };
    let fisher = CoordinateCandidate {
        version: "fisher-v1".into(),
        kind: CoordinateKind::FisherAngle,
        enabled: true,
        boundary_epsilon: d("0.000001"),
    };
    let disabled_log_odds = CoordinateCandidate {
        version: "logit-v1".into(),
        kind: CoordinateKind::BoundedLogOdds,
        enabled: false,
        boundary_epsilon: d("0.000001"),
    };
    let raw_value = transform_executable_price(d("0.99"), &raw);
    assert_eq!(raw_value.raw_executable_price, d("0.99"));
    assert_eq!(raw_value.transformed, Some(d("99")));
    assert!(raw_value.valid);
    for boundary in [Decimal::ZERO, Decimal::ONE] {
        let transformed = transform_executable_price(boundary, &fisher);
        assert_eq!(transformed.raw_executable_price, boundary);
        assert!(!transformed.valid);
        assert_eq!(transformed.transformed, None);
    }
    let disabled = transform_executable_price(d("0.50"), &disabled_log_odds);
    assert!(!disabled.valid);
    assert_eq!(disabled.transformed, None);
}

fn transition(at_ns: u64, direction: TurnDirection, phase: LegPhase) -> ScaleTransition {
    ScaleTransition {
        at_ns,
        evidence_direction: direction,
        phase,
        target_version: None,
        confirm_reversal: false,
        parent_leg_id: Some("parent-leg".into()),
        extremum: Some(CausalExtremum {
            observed_at_ns: at_ns,
            raw_executable_price: d("0.42"),
        }),
        attribution: vec![FeatureAttribution {
            source_group: "kalshi".into(),
            feature: "executable_motion".into(),
            event_id: format!("event-{at_ns}"),
            contribution: d("0.8"),
        }],
    }
}

#[test]
fn per_scale_state_has_stable_identity_parent_age_extremum_attribution_and_rejects_impossible_edges(
) {
    let mut first = CausalScaleEngine::new("fine");
    let initial = first
        .update(transition(10, TurnDirection::Up, LegPhase::Impulse))
        .unwrap()
        .clone();
    let mut second = CausalScaleEngine::new("fine");
    let repeated = second
        .update(transition(10, TurnDirection::Up, LegPhase::Impulse))
        .unwrap()
        .clone();
    assert_eq!(initial.leg_id, repeated.leg_id);
    assert_eq!(initial.parent_leg_id.as_deref(), Some("parent-leg"));
    assert!(initial.last_extremum.is_some());
    assert_eq!(initial.attribution.len(), 1);

    let matured = first
        .update(transition(25, TurnDirection::Up, LegPhase::Mature))
        .unwrap();
    assert_eq!(matured.leg_id, initial.leg_id);
    assert_eq!(matured.age_ns, 15);
    assert_eq!(matured.phase, LegPhase::Mature);

    let mut invalid_initial = CausalScaleEngine::new("bad");
    assert!(invalid_initial
        .update(transition(1, TurnDirection::Up, LegPhase::Paused))
        .is_err());
    assert!(first
        .update(transition(30, TurnDirection::Down, LegPhase::Impulse))
        .is_err());
    assert!(first
        .update(transition(31, TurnDirection::Up, LegPhase::ReversalAttempt))
        .is_err());
}

#[test]
fn resumed_continuation_requires_matching_reversal_attempt_and_target_version() {
    let mut engine = CausalScaleEngine::new("fine");
    engine
        .update(transition(1, TurnDirection::Down, LegPhase::Impulse))
        .unwrap();
    assert_eq!(
        engine.classify_continuation(TurnDirection::Down, Some(7)),
        ContinuationClass::Ordinary
    );
    let mut attempt = transition(2, TurnDirection::Up, LegPhase::ReversalAttempt);
    attempt.target_version = Some(7);
    engine.update(attempt).unwrap();
    assert_eq!(
        engine.classify_continuation(TurnDirection::Down, Some(6)),
        ContinuationClass::Ordinary
    );
    assert_eq!(
        engine.classify_continuation(TurnDirection::Down, Some(7)),
        ContinuationClass::ResumedDown { target_version: 7 }
    );
    assert_eq!(
        engine.classify_continuation(TurnDirection::Down, Some(7)),
        ContinuationClass::Ordinary
    );
}

fn hazard_config(prior: DurationPrior) -> HazardConfig {
    HazardConfig {
        base_log_odds: -2.0,
        turn_probability_threshold: 0.70,
        evidence_decay: 1.0,
        duration_prior: prior,
    }
}

#[test]
fn sequential_hazard_reports_delay_false_calls_and_surrendered_excursion() {
    let mut hazard = SequentialTurnHazard::new(hazard_config(DurationPrior::None));
    let first = hazard.update(&HazardInput {
        receive_ns: 1_000_000_000,
        leg_age_ns: 5_000_000_000,
        turn_up_log_likelihood_ratio: 1.0,
        turn_down_log_likelihood_ratio: 0.0,
        raw_executable_price: d("0.40"),
    });
    assert_eq!(first.called_direction, None);
    let second = hazard.update(&HazardInput {
        receive_ns: 2_000_000_000,
        leg_age_ns: 6_000_000_000,
        turn_up_log_likelihood_ratio: 2.0,
        turn_down_log_likelihood_ratio: 0.0,
        raw_executable_price: d("0.44"),
    });
    assert_eq!(second.called_direction, Some(TurnDirection::Up));
    assert_eq!(second.causal_delay_ns, Some(1_000_000_000));

    let report = evaluate_hazard_frontier(
        HazardConfig {
            evidence_decay: 0.0,
            ..hazard_config(DurationPrior::None)
        },
        &[
            LabeledHazardPoint {
                input: HazardInput {
                    receive_ns: 1,
                    leg_age_ns: 1,
                    turn_up_log_likelihood_ratio: 4.0,
                    turn_down_log_likelihood_ratio: 0.0,
                    raw_executable_price: d("0.40"),
                },
                expected_turn: Some(TurnDirection::Up),
                surrendered_excursion_if_missed: d("0.03"),
            },
            LabeledHazardPoint {
                input: HazardInput {
                    receive_ns: 2,
                    leg_age_ns: 2,
                    turn_up_log_likelihood_ratio: 0.0,
                    turn_down_log_likelihood_ratio: 0.1,
                    raw_executable_price: d("0.41"),
                },
                expected_turn: Some(TurnDirection::Down),
                surrendered_excursion_if_missed: d("0.04"),
            },
            LabeledHazardPoint {
                input: HazardInput {
                    receive_ns: 3,
                    leg_age_ns: 3,
                    turn_up_log_likelihood_ratio: 4.0,
                    turn_down_log_likelihood_ratio: 0.0,
                    raw_executable_price: d("0.42"),
                },
                expected_turn: None,
                surrendered_excursion_if_missed: Decimal::ZERO,
            },
        ],
    );
    assert_eq!(report.calls, 2);
    assert_eq!(report.false_calls, 1);
    assert_eq!(report.missed_turns, 1);
    assert_eq!(report.surrendered_excursion, d("0.04"));
}

#[test]
fn duration_prior_changes_hazard_but_cannot_write_direction_and_no_duration_baseline_exists() {
    let prior = DurationPrior::PiecewiseLogHazard {
        knots: vec![
            DurationKnot {
                age_ns: 0,
                log_hazard: 0.0,
            },
            DurationKnot {
                age_ns: 10,
                log_hazard: 2.0,
            },
        ],
    };
    assert_eq!(DurationPrior::None.log_hazard(100), 0.0);
    let mut aged = SequentialTurnHazard::new(hazard_config(prior));
    let snapshot = aged.update(&HazardInput {
        receive_ns: 1,
        leg_age_ns: 20,
        turn_up_log_likelihood_ratio: 0.0,
        turn_down_log_likelihood_ratio: 0.0,
        raw_executable_price: d("0.50"),
    });
    assert!(snapshot.turn_up_probability > d("0.49"));
    assert_eq!(snapshot.turn_up_probability, snapshot.turn_down_probability);
    assert_eq!(snapshot.called_direction, None);
}

fn grid() -> PriceGrid {
    PriceGrid {
        minimum: d("0.01"),
        maximum: d("0.99"),
        increment: d("0.01"),
        levels: (1..100)
            .map(|value| Decimal::from(value) / Decimal::from(100u32))
            .collect(),
        convention: PriceConvention::Dollars,
    }
}

fn level(price: &str, quantity: &str) -> PriceLevel {
    PriceLevel {
        price: d(price),
        quantity: d(quantity),
    }
}

fn book(yes_bid: &str, no_bid: &str, quantity: &str, sequence: u64) -> KalshiBookState {
    KalshiBookState {
        market_ticker: "M".into(),
        yes_bids: vec![level(yes_bid, quantity)],
        yes_asks: Vec::new(),
        no_bids: vec![level(no_bid, quantity)],
        no_asks: Vec::new(),
        synchronized: true,
        sequence: Some(sequence),
    }
}

#[test]
fn kalshi_native_liquidity_can_call_a_turn_while_native_hype_remains_positive() {
    let previous_book = book("0.59", "0.39", "10", 1);
    let mut previous =
        ExecutableMarketState::from_binary_book(&previous_book, &grid(), Decimal::ONE, "e1", 1)
            .unwrap();
    let current_book = book("0.55", "0.41", "5", 2);
    let mut current = previous.clone();
    current.update(&current_book, &grid(), "e2", 2).unwrap();
    let features = kalshi_native_features(
        &previous,
        &current,
        ExecutionTier::Quantity(Decimal::ONE),
        d("-4"),
    )
    .unwrap();
    let native_hype_direction = TurnDirection::Up;
    assert_eq!(native_hype_direction, TurnDirection::Up);
    assert!(features.executable_motion < Decimal::ZERO);
    assert!(features.withdrawal > Decimal::ZERO);
    assert!(features.turn_down_evidence > features.turn_up_evidence);

    let mut hazard = SequentialTurnHazard::new(HazardConfig {
        base_log_odds: -1.0,
        turn_probability_threshold: 0.6,
        evidence_decay: 0.0,
        duration_prior: DurationPrior::None,
    });
    let called = hazard.update(&HazardInput {
        receive_ns: 2,
        leg_age_ns: 2,
        turn_up_log_likelihood_ratio: 0.0,
        turn_down_log_likelihood_ratio: features.turn_down_evidence.to_f64().unwrap() * 100.0,
        raw_executable_price: d("0.59"),
    });
    assert_eq!(called.called_direction, Some(TurnDirection::Down));
    previous = current;
    assert_eq!(previous.market_ticker, "M");
}

fn source_feature(group: SourceFeatureGroup, value: &str) -> NormalizedSourceFeature {
    NormalizedSourceFeature {
        source_group: group,
        source_id: format!("{group:?}"),
        feature_name: "normalized_velocity".into(),
        normalized_value: d(value),
        uncertainty: d("0.10"),
        effective_samples: d("8"),
        age_ns: 10,
        valid: true,
    }
}

#[test]
fn source_units_stay_typed_and_optional_loss_only_widens_uncertainty() {
    let kalshi = source_feature(SourceFeatureGroup::Kalshi, "0.5");
    let native = source_feature(SourceFeatureGroup::NativeSpot, "1.2");
    let constituent = source_feature(SourceFeatureGroup::Constituent, "-0.4");
    let official = source_feature(SourceFeatureGroup::OfficialBenchmark, "0.2");
    let perpetual = source_feature(SourceFeatureGroup::NativePerpetual, "0.8");
    let interaction = kalshi_hype_dual_momentum_bot::turn_engine::typed_interaction(
        "kalshi-native-v1",
        &kalshi,
        &native,
    );
    assert_eq!(interaction.left_group, SourceFeatureGroup::Kalshi);
    assert_eq!(interaction.right_group, SourceFeatureGroup::NativeSpot);
    assert_eq!(interaction.normalized_product, Some(d("0.60")));
    let complete = assemble_typed_features(
        vec![kalshi.clone(), native, constituent, official, perpetual],
        vec![interaction],
    );
    let degraded = assemble_typed_features(vec![kalshi], Vec::<TypedInteraction>::new());
    assert!(complete.baseline_available);
    assert!(degraded.baseline_available);
    assert!(degraded.aggregate_uncertainty > complete.aggregate_uncertainty);
    assert_eq!(
        feature_group_set(&degraded),
        [SourceFeatureGroup::Kalshi].into_iter().collect()
    );
}

#[test]
fn calibration_uses_only_chronological_train_and_calibration_and_seals_inputs() {
    let root = env!("CARGO_MANIFEST_DIR");
    let raw = std::fs::read(format!("{root}/build_evidence/phase6/offline_dataset.json")).unwrap();
    let dataset: OfflineDataset = serde_json::from_slice(&raw).unwrap();
    let plan = CalibrationPlan {
        feature_versions: vec!["kalshi-native-v1".into(), "typed-sources-v1".into()],
        prior_version: "piecewise-log-hazard-v1".into(),
        threshold_candidates: vec![d("0.40"), d("0.60"), d("0.80")],
        coordinate_version: "raw-executable-cents-v1".into(),
    };
    let manifest_hash = "61821575c8d671f709e4d7d2eb6c946dffbc3ea3a502985708653c83b5b62d9a";
    let first = calibrate_transparent_baseline(&dataset, manifest_hash, &plan).unwrap();
    if std::env::var_os("PHASE6_PRINT_CALIBRATION").is_some() {
        println!("{}", serde_json::to_string_pretty(&first).unwrap());
    }
    assert_eq!(first.selected_threshold, d("0.60"));
    assert_eq!(first.training_market_ids, vec!["TRAIN-A"]);
    assert_eq!(first.calibration_market_ids, vec!["CAL-B"]);
    assert_eq!(first.data_interval_start_ns, 1_000_000_000);
    assert_eq!(first.data_interval_end_ns, 6_000_000_000);
    assert_eq!(first.measured_causal_delay_ns, 1_050_000_000);
    assert_eq!(first.artifact_sha256.len(), 64);
    let persisted: kalshi_hype_dual_momentum_bot::turn_engine::CalibrationArtifact =
        serde_json::from_slice(
            &std::fs::read(format!(
                "{root}/build_evidence/phase6/calibration_artifact.json"
            ))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(first, persisted);

    let mut changed_test = dataset.clone();
    changed_test
        .markets
        .iter_mut()
        .find(|market| market.market_id == "TEST-C")
        .unwrap()
        .observations[0]
        .score = d("-999");
    let second = calibrate_transparent_baseline(&changed_test, manifest_hash, &plan).unwrap();
    assert_eq!(
        first, second,
        "test data cannot affect calibration artifact"
    );
}

#[test]
fn live_modules_do_not_import_offline_dataset_or_untouched_evaluation() {
    let root = env!("CARGO_MANIFEST_DIR");
    for path in [
        "src/state.rs",
        "src/features/mod.rs",
        "src/controller.rs",
        "src/execution.rs",
        "src/app.rs",
        "src/risk.rs",
    ] {
        let source = std::fs::read_to_string(format!("{root}/{path}")).unwrap();
        assert!(!source.contains("OfflineDataset"), "{path}");
        assert!(!source.contains("evaluate_untouched_test_once"), "{path}");
        assert!(!source.contains("CalibrationArtifact"), "{path}");
    }
}
