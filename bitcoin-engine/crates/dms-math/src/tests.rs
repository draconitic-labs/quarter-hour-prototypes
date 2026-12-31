//! Engine-level causal, reconciliation, suppression, symmetry, and
//! serialisation tests.
//!
//! Every value in this module is test-only data. None of it is a production
//! default and none of it describes a real feed, fill, or order.

#![allow(deprecated)]

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::*;
use crate::brti::BookLevel;
use crate::extremum::{ExplanationScore, HazardModel};
use dms_domain::{ActionProposal, HealthStatus};

const MS: i64 = 1_000_000;
const SECOND: i64 = 1_000_000_000;

fn ready_entry_calibration() -> EntryCalibrationEvidence {
    EntryCalibrationEvidence {
        capture_manifest_sha256: "b".repeat(64),
        training_data_sha256: "c".repeat(64),
        evaluation_data_sha256: "d".repeat(64),
        training_started_at_ns: 0,
        evaluation_started_at_ns: 2,
        evaluation_ended_at_ns: 3,
        training_event_count: 1,
        evaluation_event_count: 1,
        source_manifest_id: "sources-test".to_owned(),
        causal_source_topology_sha256: "1".repeat(64),
        calibrated_math_payload_sha256: "2".repeat(64),
        capture_market_ticker: "BTC-TEST".to_owned(),
        capture_series_ticker: "BTC".to_owned(),
        admitted_optional_lane_ids: Vec::new(),
        estimator_matched_null_trials: 128,
        maximum_known_world_capture_fraction_ppm: 1_000_000,
        no_information_maximum_edge_micros: 0,
        leakage_detected: false,
        no_information_gate_passed: true,
        dynamics_gate_passed: true,
        sequential_gate_passed: true,
        feature_v2_ablation_passed: true,
        admitted_lane_ablation_passed: true,
    }
}

fn hazard(intercept: f64, gap_coefficient: f64) -> HazardModel {
    let mut coefficients = vec![0.0; TurningFeatures::WIDTH];
    coefficients[0] = gap_coefficient;
    HazardModel {
        intercept,
        coefficients,
        maximum_intensity: 50.0,
    }
}

fn neutral_explanations() -> ExplanationModel {
    ExplanationModel {
        scores: (0..11)
            .map(|_| ExplanationScore {
                intercept: 0.0,
                coefficients: vec![0.0; ExplanationFeatures::WIDTH],
            })
            .collect(),
    }
}

fn jet() -> JetConfig {
    JetConfig {
        order: 1,
        span_ns: 60 * SECOND,
        half_life_ns: 2 * SECOND,
        ridge: 1e-9,
        minimum_samples: 3,
        huber_delta: None,
    }
}

#[allow(clippy::too_many_lines)]
fn config() -> MathConfig {
    let mut config = MathConfig {
        model_version: "dms-math-test-1".to_owned(),
        artifact: ModelArtifact {
            artifact_id: "test-artifact-1".to_owned(),
            feature_schema: "flagship-features-v3".to_owned(),
            calibration_method: "test-replay-fit-v1".to_owned(),
            trained_through_ns: 1,
            valid_until_ns: Some(i64::MAX),
            source_data_sha256: "a".repeat(64),
            entry_calibration: Some(ready_entry_calibration()),
        },
        methodology: MethodologyParameters::brti_v16_8(),
        spacing: SpacingStatus::CalibratedEnsemble {
            candidate_family: "depth-proportional".to_owned(),
            posterior_weights: vec![0.7, 0.3],
            fitted_through_sequence: 0,
            validation_window_ns: 60 * SECOND,
            uncertainty: 0.25,
        },
        spacing_hypotheses: vec![10.0, 20.0],
        ensemble_learning_rate: 0.2,
        ensemble_online_learning: false,
        constituent_manifest_id: "constituents-test".to_owned(),
        pair_manifest_id: "pairs-test".to_owned(),
        official_jet: jet(),
        fair_jet: jet(),
        market_jet: jet(),
        latent: LatentOddsConfig {
            reversion_per_second: 0.5,
            quote_gain: 0.4,
        },
        kernel: ResponseKernelConfig {
            lags: 4,
            step: 0.3,
            regularization: 1e-6,
        },
        kernel_step_ns: 100 * MS,
        bands: vec![BandConfig {
            angular_frequency: std::f64::consts::TAU / 16.0,
            decay: 0.9,
            smoothing: 0.05,
        }],
        minimum_coherence: 0.05,
        minimum_band_samples: 4,
        area_half_life_steps: 64.0,
        turning: TurningModel {
            profit: hazard(-1.0, 2.0),
            adverse: hazard(-1.0, -1.0),
            driver_break: hazard(-2.0, 0.0),
            quote_loss: hazard(-2.0, 0.0),
        },
        explanation: neutral_explanations(),
        explanation_floor: 0.2,
        explanation_cap: 3.0,
        book_hawkes: HawkesConfig {
            background: 0.5,
            excitation_gain: 0.2,
            decay: 1.0,
        },
        benchmark_hawkes: HawkesConfig {
            background: 0.2,
            excitation_gain: 0.1,
            decay: 1.0,
        },
        benchmark_innovation_threshold: 0.5,
        impulse_log_odds_threshold: 1e-6,
        envelope: ValidityEnvelope {
            model: "flagship-baseline".to_owned(),
            maximum_age_ns: 5 * SECOND,
            minimum_effective_sample_size: 1.0,
            maximum_condition_proxy: 1.0e9,
            bounds: Vec::new(),
            recovery_passes: 2,
            exclude_after_failures: 3,
            degraded_uncertainty_multiplier: 3.0,
        },
        lane_window: 16,
        horizons_ns: vec![SECOND, 3 * SECOND],
        quantities: vec![CountMicros::new(1_000_000).expect("quantity")],
        impulse_window_ns: SECOND,
        costs: CostModel {
            entry_fee_micros: 1_500,
            exit_fee_micros: 1_500,
            slippage_micros: 500,
            latency_reserve_micros: 500,
        },
        expected_shortfall_alpha_ppm: 50_000,
        signal_validity_ns: 3 * SECOND,
        volatility_per_root_second: 5.0,
        dynamics: DynamicsConfig::default(),
        sequential: SequentialConfig::default(),
        latency_reserve_seconds: 0.05,
        adverse_excursion_micros: 20_000,
        adverse_sigma_multiplier: 2.0,
        family_reliability: FamilyReliability {
            settlement_fair: 1.0,
            dual_momentum: 1.0,
            timing_transport: 1.0,
            extremum: 1.0,
            public_trade_flow: 1.0,
        },
        continuation_risk_lambda: 0.5,
        favorable_barrier_offset_micros: 30_000,
        thesis: ThesisConfig {
            confirmations_required: 2,
            decay_retracement_sigma: 1.0,
            break_retracement_sigma: 2.5,
            opposing_mass_threshold: 0.75,
            maximum_drift_projection_log_odds: 0.5,
        },
        uncertainty: UncertaintyInputs {
            feed: 0.01,
            retrieval: 0.01,
            pair: 0.005,
            active_set: 0.005,
            forecast: 0.02,
        },
        log_odds_variance_floor: 1e-4,
        alignment_initial_bias_levels: None,
        alignment_initial_residual_variance_levels: None,
        alignment_smoothing: 0.2,
        fidelity_minimum_observations: 8,
        fidelity_tolerance_levels: 50.0,
        microstructure_smoothing: 0.1,
        quote_maximum_age_ns: 5 * SECOND,
        benchmark_maximum_age_ns: 5 * SECOND,
        leader: None,
        predicted_official: None,
        prediction_market: None,
        public_trade: None,
        maker_fill_share: 0.3,
        touch_churn_share: 0.5,
        inventory_risk_aversion: Some(0.05),
        convergence_window_ns: 120 * SECOND,
        convergence_epsilon: 0.02,
    };
    config
        .seal_entry_calibration_payload()
        .expect("seal test calibration payload");
    config
}

fn book(venue: &str, level: f64) -> VenueBook {
    VenueBook {
        venue: venue.to_owned(),
        age_ns: 0,
        received_at_ns: None,
        source_time_ns: None,
        bids: (1..=3)
            .map(|i| BookLevel {
                price: level - f64::from(i),
                size: 10.0,
            })
            .collect(),
        asks: (1..=3)
            .map(|i| BookLevel {
                price: level + f64::from(i),
                size: 10.0,
            })
            .collect(),
    }
}

fn books(level: f64) -> Vec<VenueBook> {
    vec![
        book("coinbase", level),
        book("kraken", level + 0.02),
        book("gemini", level - 0.02),
    ]
}

fn market_window() -> Observation {
    Observation::MarketWindow {
        start_ns: Some(0),
        end_ns: 900 * SECOND,
        averaging_ns: 60 * SECOND,
        expected_determination_ns: Some(900 * SECOND),
        latest_determination_ns: None,
        formal_expiration_ns: None,
        settlement_timer_ns: None,
        target_micros: 100_000_000_000,
        final_observation_count: 60,
        comparison: SettlementComparison::GreaterOrEqual,
    }
}

fn ladder(prices: &[(i64, i64)]) -> Vec<BookLadderLevel> {
    prices
        .iter()
        .map(|&(price, quantity)| BookLadderLevel {
            price: PriceMicros::new(price).expect("price"),
            quantity: CountMicros::new(quantity).expect("quantity"),
        })
        .collect()
}

/// A symmetric executable book: YES bid 48, YES ask 52, one deep level behind.
fn kalshi_book() -> Observation {
    Observation::KalshiBook {
        yes_bids: ladder(&[(480_000, 5_000_000), (470_000, 20_000_000)]),
        no_bids: ladder(&[(480_000, 5_000_000), (470_000, 20_000_000)]),
        received_at_ns: None,
        source_time_ns: None,
    }
}

fn public_trade_config() -> PublicTradeEvidenceConfig {
    PublicTradeEvidenceConfig {
        sources: BTreeMap::from([
            (
                "venue-a-trades".to_owned(),
                PublicTradeSourceConfig {
                    correlation_tag: "venue-a".to_owned(),
                    directional: true,
                    reliability: 2.0,
                },
            ),
            (
                "venue-a-aggregated".to_owned(),
                PublicTradeSourceConfig {
                    correlation_tag: "venue-a".to_owned(),
                    directional: true,
                    reliability: 1.0,
                },
            ),
            (
                "unsigned-ticker".to_owned(),
                PublicTradeSourceConfig {
                    correlation_tag: "unsigned".to_owned(),
                    directional: false,
                    reliability: 1.0,
                },
            ),
        ]),
        feature_window_ns: 2 * SECOND,
        maximum_age_ns: SECOND,
        minimum_directional_sources: 1,
        minimum_correlation_groups: 1,
        imbalance_coefficient: 0.2,
        intensity_coefficient: 0.0,
        acceleration_coefficient: 0.0,
        sweep_coefficient: 0.1,
        arrival_order_coefficient: 0.05,
        forecast_variance_micros2: 25_000_000.0,
    }
}

#[test]
fn public_trade_quality_is_measured_without_becoming_a_permission_gate() {
    let mut math_config = config();
    let mut trade_config = public_trade_config();
    trade_config.imbalance_coefficient = 2.0;
    math_config.public_trade = Some(trade_config);
    math_config
        .seal_entry_calibration_payload()
        .expect("seal trade-aware test config");
    let mut engine = FlagshipMathEngine::new(math_config).expect("trade-aware engine");

    let unsigned_status = Observation::PublicTradeStatus {
        source: "unsigned-ticker".to_owned(),
        complete: true,
    };
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(unsigned_status))
        .expect("unsigned status");
    let unsigned = Observation::PublicTrade {
        source: "unsigned-ticker".to_owned(),
        trade_id: "u-1".to_owned(),
        received_at_ns: 100 * MS,
        price_micros: 100_000_000_000,
        quantity_micros: 1_000_000,
        direction: PublicTradeDirection::Unknown,
        source_time_ns: Some(1),
    };
    let unsigned_output = engine
        .evaluate(&MathInput::heartbeat(2, 100 * MS).with_observation(unsigned))
        .expect("unsigned ticker");
    assert!(
        unsigned_output
            .declines
            .iter()
            .all(|fact| { fact.code != "ENTRY_PUBLIC_TRADE_INCOMPLETE_OR_STALE" })
    );
    assert!(
        unsigned_output
            .public_trade_features
            .iter()
            .any(|feature| feature.source == "unsigned-ticker")
    );
    assert_eq!(engine.public_trade_support(100 * MS), (0, 0));

    engine
        .evaluate(&MathInput::heartbeat(3, 200 * MS).with_observation(
            Observation::PublicTradeStatus {
                source: "venue-a-trades".to_owned(),
                complete: true,
            },
        ))
        .expect("directional status");
    let primary_buy = Observation::PublicTrade {
        source: "venue-a-trades".to_owned(),
        trade_id: "a-1".to_owned(),
        received_at_ns: 300 * MS,
        price_micros: 100_000_000_000,
        quantity_micros: 2_000_000,
        direction: PublicTradeDirection::Buy,
        source_time_ns: Some(2),
    };
    let primary_output = engine
        .evaluate(&MathInput::heartbeat(4, 300 * MS).with_observation(primary_buy))
        .expect("primary directional trade");
    assert_eq!(engine.public_trade_support(300 * MS), (1, 1));
    assert!(primary_output.public_trade_features.iter().any(|feature| {
        feature.source == "venue-a-trades" && feature.signed_imbalance > 0.0 && feature.sweep > 0.0
    }));
    let primary_adjustment = engine
        .public_trade_adjustment(300 * MS)
        .expect("admitted trade adjustment");
    assert!(
        primary_adjustment > 1.0,
        "artifact-fitted influence is not truncated by a structural cap"
    );
    let primary_feature = primary_output
        .public_trade_features
        .iter()
        .find(|feature| feature.source == "venue-a-trades")
        .expect("primary feature");
    let primary_intensity = primary_feature.intensity_per_second;
    let primary_signed_imbalance = primary_feature.signed_imbalance;
    let primary_sweep = primary_feature.sweep;
    let unknown_print = Observation::PublicTrade {
        source: "venue-a-trades".to_owned(),
        trade_id: "a-unknown".to_owned(),
        received_at_ns: 400 * MS,
        price_micros: 100_000_000_000,
        quantity_micros: 99_000_000,
        direction: PublicTradeDirection::Unknown,
        source_time_ns: Some(3),
    };
    let unknown_output = engine
        .evaluate(&MathInput::heartbeat(5, 400 * MS).with_observation(unknown_print))
        .expect("unknown directional print");
    let post_unknown = unknown_output
        .public_trade_features
        .iter()
        .find(|feature| feature.source == "venue-a-trades")
        .expect("post-unknown feature");
    assert_eq!(post_unknown.age_ns, 100 * MS);
    assert!(post_unknown.intensity_per_second > primary_intensity);
    assert_eq!(post_unknown.signed_imbalance, primary_signed_imbalance);
    assert_eq!(post_unknown.sweep, primary_sweep);
    assert_eq!(
        engine
            .public_trade_adjustment(400 * MS)
            .expect("unchanged directional adjustment"),
        primary_adjustment
    );

    engine
        .evaluate(&MathInput::heartbeat(6, 500 * MS).with_observation(
            Observation::PublicTradeStatus {
                source: "venue-a-aggregated".to_owned(),
                complete: true,
            },
        ))
        .expect("correlated status");
    let duplicate_opposite = Observation::PublicTrade {
        source: "venue-a-aggregated".to_owned(),
        trade_id: "agg-1".to_owned(),
        received_at_ns: 600 * MS,
        price_micros: 100_000_000_000,
        quantity_micros: 9_000_000,
        direction: PublicTradeDirection::Sell,
        source_time_ns: Some(3),
    };
    engine
        .evaluate(&MathInput::heartbeat(7, 600 * MS).with_observation(duplicate_opposite))
        .expect("correlated duplicate");
    assert_eq!(engine.public_trade_support(600 * MS), (2, 1));
    assert_eq!(
        engine
            .public_trade_adjustment(600 * MS)
            .expect("collapsed adjustment"),
        primary_adjustment
    );

    let stale_output = engine
        .evaluate(&MathInput::heartbeat(8, 2 * SECOND))
        .expect("stale heartbeat");
    assert!(
        stale_output
            .declines
            .iter()
            .all(|fact| { fact.code != "ENTRY_PUBLIC_TRADE_INCOMPLETE_OR_STALE" })
    );
    assert!(
        stale_output
            .public_trade_features
            .iter()
            .any(|feature| feature.source == "venue-a-trades" && feature.age_ns > 0)
    );
}

/// A deterministic causal stream: one market definition, then paired mesh and
/// book events on a strictly advancing receive clock.
fn stream(steps: i64) -> Vec<MathInput> {
    let mut inputs = vec![MathInput::heartbeat(1, 0).with_observation(market_window())];
    for i in 0..steps {
        let at = (i + 1) * 100 * MS;
        let level = 100_000.0 + i as f64 * 0.01;
        inputs.push(MathInput::heartbeat(2 * i as u64 + 2, at).with_observation(
            Observation::ConstituentMesh {
                books: books(level),
            },
        ));
        inputs.push(
            MathInput::heartbeat(2 * i as u64 + 3, at + 10 * MS).with_observation(kalshi_book()),
        );
    }
    inputs
}

fn run(inputs: &[MathInput]) -> Vec<MathOutput> {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    inputs
        .iter()
        .map(|input| engine.evaluate(input).expect("evaluate"))
        .collect()
}

#[test]
fn the_engine_publishes_family_evidence_and_a_fair_state() {
    let outputs = run(&stream(12));
    let last = outputs.last().expect("outputs");
    assert!(!last.evidence.is_empty());
    assert_eq!(last.model_version, "dms-math-test-1");
    let state = last.fair_state.expect("fair state");
    assert_eq!(state.phase, SettlementPhase::BeforeWindow);
    assert!(state.gap > 0.0, "a rising benchmark opens a positive gap");
    assert!(!state.exact_functional_entitled);
    assert!(state.required_remaining_mean_micros.is_some());
    assert!(!state.final_observation_pending);
    assert!(state.fair_log_odds_variance > 0.0);
    last.validate_publishable().expect("publishable");

    // Distinct evidence families share one information impulse: independent
    // family gating is meaningful while impulse deduplication still holds.
    let families: std::collections::BTreeSet<&str> =
        last.evidence.iter().map(|s| s.family.as_str()).collect();
    assert!(families.contains("settlement-fair"));
    assert!(families.contains("dual-momentum"));
    assert!(families.contains("extremum-explanation"));
    let impulses: std::collections::BTreeSet<&str> = last
        .evidence
        .iter()
        .map(|s| s.information_impulse_id.as_str())
        .collect();
    assert_eq!(impulses.len(), 1);

    // Both sides are served by one engine.
    assert!(last.evidence.iter().any(|s| s.side == Side::Yes));
    assert!(last.evidence.iter().any(|s| s.side == Side::No));
    // The competing-explanation classifier ran for both sides.
    assert_eq!(last.assessments.len(), 2);
}

#[test]
fn receive_order_is_enforced_on_both_sequence_and_clock() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(5, 10 * SECOND))
        .expect("first");
    assert!(
        engine
            .evaluate(&MathInput::heartbeat(5, 11 * SECOND))
            .is_err(),
        "a repeated sequence must be rejected"
    );
    assert!(
        engine
            .evaluate(&MathInput::heartbeat(4, 11 * SECOND))
            .is_err(),
        "a regressing sequence must be rejected"
    );
    assert!(
        engine
            .evaluate(&MathInput::heartbeat(6, 9 * SECOND))
            .is_err(),
        "a regressing receive clock must be rejected"
    );
    engine
        .evaluate(&MathInput::heartbeat(6, 10 * SECOND))
        .expect("equal timestamps are legal");
}

#[test]
fn replay_of_the_same_receive_order_reproduces_the_same_decisions() {
    let inputs = stream(14);
    assert_eq!(run(&inputs), run(&inputs));
}

#[test]
fn later_events_cannot_change_an_earlier_published_output() {
    let long = stream(20);
    let short: Vec<MathInput> = long.iter().take(15).cloned().collect();
    let long_outputs = run(&long);
    let short_outputs = run(&short);
    assert_eq!(&long_outputs[..15], &short_outputs[..]);
}

#[test]
fn incomplete_geometry_remains_observable_without_permission_declines() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    // A book alone: quotes exist but no market window or benchmark truth.
    let output = engine
        .evaluate(&MathInput::heartbeat(1, 100 * MS).with_observation(kalshi_book()))
        .expect("evaluate");
    assert!(
        output.evidence.is_empty(),
        "no fair state means no entry evidence"
    );
    assert!(
        output
            .declines
            .iter()
            .all(|fact| !fact.code.starts_with("ENTRY_"))
    );
    for fact in &output.declines {
        assert!(!fact.recovery_condition.is_empty());
    }

    // Now the window and a benchmark arrive: evidence becomes available.
    engine
        .evaluate(&MathInput::heartbeat(2, 200 * MS).with_observation(market_window()))
        .expect("window");
    for (sequence, i) in (3u64..).zip(0..6i64) {
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, 300 * MS + i * 100 * MS).with_observation(
                    Observation::ConstituentMesh {
                        books: books(100_000.0 + i as f64 * 0.01),
                    },
                ),
            )
            .expect("mesh");
    }
    let output = engine
        .evaluate(&MathInput::heartbeat(20, 1_000 * MS).with_observation(kalshi_book()))
        .expect("evaluate");
    assert!(
        !output.evidence.is_empty(),
        "entry evidence flows once truth exists"
    );
}

#[test]
fn stale_books_remain_active_with_age_expressed_as_quality() {
    let mut inputs = stream(10);
    let last_at = inputs.last().expect("inputs").receive_time_ns;
    // A benchmark event far beyond the quote freshness limit.
    inputs.push(
        MathInput::heartbeat(10_000, last_at + 20 * SECOND).with_observation(
            Observation::ConstituentMesh {
                books: books(100_000.5),
            },
        ),
    );
    let outputs = run(&inputs);
    let last = outputs.last().expect("outputs");
    assert!(
        !last.evidence.is_empty(),
        "stale book does not erase evidence"
    );
    assert!(
        last.declines
            .iter()
            .all(|fact| fact.code != "ENTRY_BOOK_STALE")
    );
    assert!(last.valuation.is_some());
}

#[test]
fn an_expired_artifact_is_metadata_not_a_permission_gate() {
    let mut expired = config();
    expired.artifact.valid_until_ns = Some(4);
    let mut engine = FlagshipMathEngine::new(expired).expect("engine");
    let mut last = None;
    for input in stream(8) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let output = last.expect("outputs");
    assert!(!output.evidence.is_empty());
    assert!(
        output
            .declines
            .iter()
            .all(|fact| fact.code != "ENTRY_MODEL_ARTIFACT_EXPIRED")
    );
    assert!(output.valuation.is_some());
}

#[test]
fn a_structural_artifact_publishes_transparent_active_evidence() {
    let mut structural = config();
    structural.artifact.calibration_method = "structural-uncalibrated".to_owned();
    structural.artifact.trained_through_ns = 0;
    structural.artifact.valid_until_ns = None;
    structural.artifact.source_data_sha256.clear();
    let mut engine = FlagshipMathEngine::new(structural).expect("engine");
    let mut last = None;
    for input in stream(8) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let output = last.expect("output");
    assert!(!output.evidence.is_empty());
    assert!(
        output
            .declines
            .iter()
            .all(|fact| fact.code != "ENTRY_MODEL_ARTIFACT_STRUCTURAL_ONLY")
    );
    assert!(output.valuation.is_some());
}

#[test]
fn a_partial_fit_remains_active_without_a_calibration_permission_gate() {
    let mut partial = config();
    partial.artifact.calibration_method =
        "replay-fit-v1(partial: spacing, alignment, volatility, book)".to_owned();
    partial.artifact.entry_calibration = None;
    let mut engine = FlagshipMathEngine::new(partial).expect("engine");
    let mut last = None;
    for input in stream(8) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let output = last.expect("output");
    assert!(!output.evidence.is_empty());
    assert!(
        output
            .declines
            .iter()
            .all(|fact| { fact.code != "ENTRY_MODEL_ARTIFACT_CALIBRATION_EVIDENCE_MISSING" })
    );
    assert!(output.valuation.is_some());
}

#[test]
fn a_calibrated_payload_seal_survives_the_json_write_read_boundary() {
    let mut reloaded = config();
    for _ in 0..4 {
        let encoded = serde_json::to_vec_pretty(&reloaded).expect("serialize fitted artifact");
        reloaded = serde_json::from_slice(&encoded).expect("reload fitted artifact from JSON");
        let evidence = reloaded
            .artifact
            .entry_calibration
            .as_ref()
            .expect("entry calibration");
        assert_eq!(
            reloaded
                .calibrated_payload_sha256()
                .expect("reloaded payload identity"),
            evidence.calibrated_math_payload_sha256
        );
    }
    assert_eq!(
        reloaded.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::Ready
    );
}

#[test]
fn a_post_fit_coefficient_edit_invalidates_the_calibrated_payload_seal() {
    let mut edited = config();
    edited.turning.profit.coefficients[0] += 0.25;
    assert_eq!(
        edited.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::CalibratedPayloadMismatch
    );
}

#[test]
fn a_failed_gate_cannot_be_relabelled_as_passing_after_the_payload_is_sealed() {
    let mut failed = config();
    failed
        .artifact
        .entry_calibration
        .as_mut()
        .expect("evidence")
        .sequential_gate_passed = false;
    failed
        .seal_entry_calibration_payload()
        .expect("seal honestly failed calibration");
    assert_eq!(
        failed.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::CalibrationGateFailed
    );

    failed
        .artifact
        .entry_calibration
        .as_mut()
        .expect("evidence")
        .sequential_gate_passed = true;
    assert_eq!(
        failed.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::CalibratedPayloadMismatch
    );
}

#[test]
fn post_seal_calibration_provenance_edit_invalidates_entry_readiness() {
    let mut edited = config();
    edited
        .artifact
        .entry_calibration
        .as_mut()
        .expect("evidence")
        .source_manifest_id
        .push_str("-relabeled");
    assert_eq!(
        edited.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::CalibratedPayloadMismatch
    );
}

#[test]
fn a_failed_calibration_classification_does_not_erase_live_evidence() {
    let mut failed = config();
    failed
        .artifact
        .entry_calibration
        .as_mut()
        .expect("evidence")
        .sequential_gate_passed = false;
    let mut engine = FlagshipMathEngine::new(failed).expect("engine");
    let mut last = None;
    for input in stream(8) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let output = last.expect("output");
    assert!(!output.evidence.is_empty());
    assert!(
        output
            .declines
            .iter()
            .all(|fact| { fact.code != "ENTRY_MODEL_ARTIFACT_CALIBRATION_GATE_FAILED" })
    );
}

#[test]
fn a_training_window_overlap_does_not_zero_the_active_path() {
    let mut overlapping = config();
    overlapping.artifact.trained_through_ns = 2 * SECOND;
    let evidence = overlapping
        .artifact
        .entry_calibration
        .as_mut()
        .expect("evidence");
    evidence.evaluation_started_at_ns = 2 * SECOND + 1;
    evidence.evaluation_ended_at_ns = 2 * SECOND + 2;
    let mut engine = FlagshipMathEngine::new(overlapping).expect("engine");
    let mut last = None;
    for input in stream(8) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let output = last.expect("output");
    assert!(!output.evidence.is_empty());
    assert!(
        output
            .declines
            .iter()
            .all(|fact| { fact.code != "ENTRY_MODEL_ARTIFACT_TRAINING_WINDOW_OVERLAP" })
    );
    assert!(output.valuation.is_some());
}

#[test]
fn artifact_entry_readiness_names_each_incomplete_provenance_case() {
    let ready = config().artifact;
    assert_eq!(
        ready.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::Ready
    );
    assert_eq!(
        ready.entry_readiness_at(Some(1)),
        EntryArtifactReadiness::TrainingWindowOverlap
    );
    for now in [2, 3] {
        assert_eq!(
            ready.entry_readiness_at(Some(now)),
            EntryArtifactReadiness::EvaluationWindowOverlap
        );
    }

    let mut artifact = ready.clone();
    artifact.source_data_sha256.clear();
    assert_eq!(
        artifact.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::TrainingDataMissing
    );
    artifact.source_data_sha256 = "not-a-sha".to_owned();
    assert_eq!(
        artifact.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::TrainingDataSha256Invalid
    );
    artifact.source_data_sha256 = "a".repeat(64);
    artifact.trained_through_ns = 0;
    assert_eq!(
        artifact.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::TrainingBoundaryMissing
    );
    artifact.trained_through_ns = 1;
    artifact.valid_until_ns = None;
    assert_eq!(
        artifact.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::ValidityBoundMissing
    );
    artifact.valid_until_ns = Some(4);
    assert_eq!(
        artifact.entry_readiness_at(Some(5)),
        EntryArtifactReadiness::Expired
    );

    let mut artifact = ready.clone();
    artifact.entry_calibration = None;
    assert_eq!(
        artifact.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::CalibrationEvidenceMissing
    );
    let mut artifact = ready.clone();
    artifact
        .entry_calibration
        .as_mut()
        .expect("evidence")
        .leakage_detected = true;
    assert_eq!(
        artifact.entry_readiness_at(Some(4)),
        EntryArtifactReadiness::CalibrationGateFailed
    );
}

#[test]
fn authoritative_accumulator_frames_are_reconciled_not_recounted() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");

    let frame = |count: u32| Observation::OfficialRelay {
        value_micros: 100_000_000_000,
        effective_time_ns: Some(845 * SECOND),
        accumulator: Some(AuthoritativeAccumulator {
            average_micros: 100_000_000_000,
            count,
            window_start_ns: Some(840 * SECOND),
            window_end_ns: Some(900 * SECOND),
        }),
    };
    // The same authoritative frame delivered three times adds exactly once.
    for (sequence, at) in [
        (2u64, 845 * SECOND),
        (3, 845 * SECOND + MS),
        (4, 845 * SECOND + 2 * MS),
    ] {
        engine
            .evaluate(&MathInput::heartbeat(sequence, at).with_observation(frame(5)))
            .expect("official");
    }
    let state = engine.state.accumulator.as_ref().expect("accumulator");
    assert_eq!(state.observed_count(), 5);
    assert_eq!(state.sum_micros(), 500_000_000_000);

    // A skipped relay frame is repaired by the next authoritative count.
    engine
        .evaluate(&MathInput::heartbeat(5, 845 * SECOND + 3 * MS).with_observation(frame(9)))
        .expect("official");
    let state = engine.state.accumulator.as_ref().expect("accumulator");
    assert_eq!(state.observed_count(), 9);
}

#[test]
fn authoritative_window_boundaries_must_match_the_selected_market() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    let mismatched = Observation::OfficialRelay {
        value_micros: 100_000_000_000,
        effective_time_ns: Some(845 * SECOND),
        accumulator: Some(AuthoritativeAccumulator {
            average_micros: 100_000_000_000,
            count: 5,
            window_start_ns: Some(839 * SECOND),
            window_end_ns: Some(900 * SECOND),
        }),
    };
    let output = engine
        .evaluate(&MathInput::heartbeat(2, 845 * SECOND).with_observation(mismatched))
        .expect("mismatch is a lane failure");
    assert!(output.evidence.is_empty());
    assert!(output.fair_state.is_none());
    assert_eq!(
        engine
            .state
            .accumulator
            .as_ref()
            .expect("accumulator")
            .observed_count(),
        0,
        "mismatched authoritative truth must not mutate the accumulator"
    );
}

#[test]
fn losing_one_constituent_is_lane_local_and_recovers() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");

    let mut sequence = 2u64;
    let mut at = 100 * MS;
    let feed = |engine: &mut FlagshipMathEngine, stale: bool, sequence: &mut u64, at: &mut i64| {
        let mut set = books(100_000.0);
        if stale {
            set[1].age_ns = 60 * SECOND;
        }
        engine
            .evaluate(
                &MathInput::heartbeat(*sequence, *at)
                    .with_observation(Observation::ConstituentMesh { books: set }),
            )
            .expect("mesh still evaluates");
        *sequence += 1;
        *at += 100 * MS;
    };

    for _ in 0..4 {
        feed(&mut engine, false, &mut sequence, &mut at);
    }
    for _ in 0..3 {
        feed(&mut engine, true, &mut sequence, &mut at);
    }
    let degraded = engine
        .evaluate(&MathInput::heartbeat(sequence, at))
        .expect("still evaluates");
    sequence += 1;
    at += 100 * MS;

    let kraken = degraded
        .lane_health
        .iter()
        .find(|h| h.source_id.as_deref() == Some("kraken"))
        .expect("kraken lane");
    assert_eq!(kraken.status, HealthStatus::Excluded);
    let coinbase = degraded
        .lane_health
        .iter()
        .find(|h| h.source_id.as_deref() == Some("coinbase"))
        .expect("coinbase lane");
    assert_eq!(coinbase.status, HealthStatus::Healthy);
    assert!(
        degraded
            .declines
            .iter()
            .any(|fact| fact.code == "LANE_INPUT_UNUSABLE")
    );

    for _ in 0..3 {
        feed(&mut engine, false, &mut sequence, &mut at);
    }
    let recovered = engine
        .evaluate(&MathInput::heartbeat(sequence, at))
        .expect("still evaluates");
    let kraken = recovered
        .lane_health
        .iter()
        .find(|h| h.source_id.as_deref() == Some("kraken"))
        .expect("kraken lane");
    assert_eq!(kraken.status, HealthStatus::Healthy);
}

#[test]
fn a_degraded_lane_widens_the_published_uncertainty() {
    let healthy = run(&stream(12));
    let healthy_total = healthy
        .last()
        .expect("outputs")
        .uncertainty
        .total_variance();

    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    let mut last = None;
    for i in 0..12i64 {
        let at = (i + 1) * 100 * MS;
        engine
            .evaluate(
                &MathInput::heartbeat(2 * i as u64 + 2, at).with_observation(
                    Observation::ConstituentMesh {
                        books: books(100_000.0 + i as f64 * 0.01),
                    },
                ),
            )
            .expect("mesh");
        // A crossed pair of ladders is unusable, so the Kalshi book lane degrades.
        last = Some(
            engine
                .evaluate(
                    &MathInput::heartbeat(2 * i as u64 + 3, at + 10 * MS).with_observation(
                        Observation::KalshiBook {
                            yes_bids: ladder(&[(700_000, 1_000_000)]),
                            no_bids: ladder(&[(700_000, 1_000_000)]),
                            received_at_ns: None,
                            source_time_ns: None,
                        },
                    ),
                )
                .expect("degraded book still evaluates"),
        );
    }
    let degraded = last.expect("outputs");
    assert!(
        degraded.uncertainty.total_variance() > healthy_total,
        "{} must exceed {healthy_total}",
        degraded.uncertainty.total_variance()
    );
    assert!(
        degraded
            .lane_health
            .iter()
            .any(|h| h.lane == LaneKind::KalshiBook && h.status != HealthStatus::Healthy)
    );
}

#[test]
fn the_engine_degrades_instead_of_globally_refusing() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    let mut last = None;
    for i in 0..12i64 {
        let at = (i + 1) * 100 * MS;
        let i = i as u64;
        // Every constituent is stale and every ladder is crossed.
        let mut set = books(100_000.0);
        for venue in &mut set {
            venue.age_ns = 60 * SECOND;
        }
        engine
            .evaluate(
                &MathInput::heartbeat(2 * i + 2, at)
                    .with_observation(Observation::ConstituentMesh { books: set }),
            )
            .expect("mesh loss is lane-local");
        last = Some(
            engine
                .evaluate(
                    &MathInput::heartbeat(2 * i + 3, at + 10 * MS).with_observation(
                        Observation::KalshiBook {
                            yes_bids: ladder(&[(700_000, 1_000_000)]),
                            no_bids: ladder(&[(700_000, 1_000_000)]),
                            received_at_ns: None,
                            source_time_ns: None,
                        },
                    ),
                )
                .expect("book loss is lane-local"),
        );
    }
    let output = last.expect("outputs");
    assert!(!output.declines.is_empty(), "declines must be explicit");
    assert!(
        output
            .lane_health
            .iter()
            .all(|h| h.status != HealthStatus::HardFault),
        "the mathematical engine never raises a global hard fault"
    );
    for fact in &output.declines {
        assert!(!fact.code.is_empty());
        assert!(!fact.recovery_condition.is_empty());
    }
    output.validate_publishable().expect("publishable");
}

#[test]
fn the_final_window_publishes_the_required_mean_without_stepping_the_last_recursion() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");

    // Fifty-nine of the sixty accumulator samples arrive inside the final
    // window through the authoritative average/count.
    let mut output = None;
    for (sequence, i) in (2u64..).zip(0..59i64) {
        let at = 840 * SECOND + i * SECOND;
        output = Some(
            engine
                .evaluate(&MathInput::heartbeat(sequence, at).with_observation(
                    Observation::OfficialRelay {
                        value_micros: 100_000_000_000,
                        effective_time_ns: Some(at),
                        accumulator: Some(AuthoritativeAccumulator {
                            average_micros: 100_000_000_000,
                            count: (i + 1) as u32,
                            window_start_ns: Some(840 * SECOND),
                            window_end_ns: Some(900 * SECOND),
                        }),
                    },
                ))
                .expect("official"),
        );
    }
    let state = output.expect("outputs").fair_state.expect("fair state");
    assert_eq!(state.phase, SettlementPhase::InsideWindow);
    assert!(state.final_observation_pending);
    assert_eq!(state.accumulator_observed_count, Some(59));
    let required = state
        .required_remaining_mean_micros
        .expect("required remaining mean");
    assert!((required - 100_000_000_000.0).abs() < 1.0);
}

#[test]
fn evidence_is_side_symmetric_for_a_mirrored_book() {
    // With a symmetric book and neutral explanations, YES and NO evidence for
    // the same family and horizon must mirror in gap sign through the
    // attribution and produce complementary executable asks.
    let outputs = run(&stream(12));
    let last = outputs.last().expect("outputs");
    let yes = last
        .evidence
        .iter()
        .find(|s| s.side == Side::Yes && s.family == "settlement-fair")
        .expect("yes signal");
    let no = last
        .evidence
        .iter()
        .find(|s| s.side == Side::No && s.family == "settlement-fair")
        .expect("no signal");
    // The symmetric test book has both asks at 520_000.
    assert_eq!(yes.quantity, no.quantity);
    assert!((yes.predicted_future_bid.p05).is_finite());
    assert!(yes.predicted_future_bid.p05 >= 0.0);
    assert!(yes.predicted_future_bid.p95 <= f64::from(PPM_ONE));
    assert!(no.predicted_future_bid.p05 >= 0.0);
    assert!(no.predicted_future_bid.p95 <= f64::from(PPM_ONE));
}

#[test]
fn deep_quantity_requests_walk_the_ladder_not_the_touch() {
    let mut deep = config();
    deep.quantities = vec![
        CountMicros::new(1_000_000).expect("quantity"),
        CountMicros::new(8_000_000).expect("quantity"),
    ];
    deep.seal_entry_calibration_payload()
        .expect("seal deep-quantity scenario");
    let mut engine = FlagshipMathEngine::new(deep).expect("engine");
    let mut last = None;
    for input in stream(12) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let output = last.expect("outputs");
    let small = output
        .evidence
        .iter()
        .find(|s| {
            s.family == "settlement-fair" && s.side == Side::Yes && s.quantity.raw() == 1_000_000
        })
        .expect("small signal");
    let large = output
        .evidence
        .iter()
        .find(|s| {
            s.family == "settlement-fair" && s.side == Side::Yes && s.quantity.raw() == 8_000_000
        })
        .expect("large signal");
    // The eight-contract ask must walk into the 47/53 level: a strictly worse
    // volume-weighted price than the one-contract touch.
    assert!(
        large.expected_net_value_micros < small.expected_net_value_micros * 8,
        "large {} vs small {}",
        large.expected_net_value_micros,
        small.expected_net_value_micros
    );
}

#[test]
fn a_quantity_beyond_displayed_depth_is_declined_not_silently_priced() {
    let mut wide = config();
    wide.quantities = vec![CountMicros::new(50_000_000).expect("quantity")];
    wide.seal_entry_calibration_payload()
        .expect("seal wide-quantity scenario");
    let mut engine = FlagshipMathEngine::new(wide).expect("engine");
    let mut last = None;
    for input in stream(10) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let output = last.expect("outputs");
    assert!(output.evidence.is_empty());
    assert!(
        output
            .declines
            .iter()
            .any(|fact| fact.code == "ENTRY_DEPTH_INSUFFICIENT")
    );
}

#[test]
fn the_valuation_serves_the_selector_with_continuation_and_bounds() {
    let mut inputs = stream(12);
    let last_at = inputs.last().expect("inputs").receive_time_ns;
    inputs.push(MathInput::heartbeat(10_000, last_at + MS).with_observation(
        Observation::Inventory {
            inventory: InventoryState {
                yes: CountMicros::new(3_000_000).expect("inventory"),
                no: CountMicros::ZERO,
            },
        },
    ));
    inputs.push(MathInput::heartbeat(10_001, last_at + 2 * MS).with_observation(kalshi_book()));
    let outputs = run(&inputs);
    let last = outputs.last().expect("outputs");
    let valuation = last.valuation.expect("valuation");
    assert_eq!(valuation.yes.side, Side::Yes);
    // Immediate exit value is the executable bid VWAP, never a midpoint.
    assert!(valuation.yes.immediate_exit_value_micros > 0);
    assert!(valuation.yes.continuation_uncertainty_micros > 0.0);
    // The CARA maker bound exists because risk aversion is configured, and is a
    // valid contract price.
    let bound = valuation.yes.maker_price_bound.expect("bound");
    assert!(bound.raw() <= dms_domain::MICROS_PER_DOLLAR);
}

#[test]
fn published_output_carries_no_value_a_journal_cannot_encode() {
    for output in run(&stream(16)) {
        output.validate_publishable().expect("publishable");
        for signal in &output.evidence {
            assert!(signal.predicted_future_bid.variance >= 0.0);
            assert!(signal.model_uncertainty.is_finite());
            assert!(signal.fill_probability.raw() <= dms_domain::PPM_ONE);
            assert!(signal.expected_shortfall_micros >= 0);
            assert!(!signal.signal_id.is_empty());
            assert!(!signal.information_impulse_id.is_empty());
        }
    }

    let mut broken = MathOutput {
        evidence: Vec::new(),
        model_version: "x".to_owned(),
        lane_health: Vec::new(),
        declines: Vec::new(),
        uncertainty: UncertaintyBudget::default(),
        fair_state: None,
        valuation: None,
        assessments: Vec::new(),
        dynamics: None,
        model_features: Vec::new(),
        public_trade_features: Vec::new(),
    };
    broken.uncertainty.feed = f64::NAN;
    assert!(broken.validate_publishable().is_err());
}

/// The boundary types must stay serialisable in both directions so a decision
/// record can be journalled and replayed.
#[test]
fn boundary_types_round_trip_through_serde() {
    const fn assert_codec<T: Serialize + DeserializeOwned>() {}
    assert_codec::<MathInput>();
    assert_codec::<MathOutput>();
    assert_codec::<Observation>();
    assert_codec::<MathConfig>();
    assert_codec::<FairStateSummary>();
    assert_codec::<EvidenceSignal>();
    assert_codec::<ActionProposal>();
    assert_codec::<InventoryValuation>();
    assert_codec::<SideAssessment>();
}

#[test]
fn configuration_refuses_missing_or_impossible_operational_values() {
    let mut empty_version = config();
    empty_version.model_version = String::new();
    assert!(FlagshipMathEngine::new(empty_version).is_err());

    let mut no_horizons = config();
    no_horizons.horizons_ns.clear();
    assert!(FlagshipMathEngine::new(no_horizons).is_err());

    let mut negative_horizon = config();
    negative_horizon.horizons_ns = vec![-1];
    assert!(FlagshipMathEngine::new(negative_horizon).is_err());

    let mut no_spacing = config();
    no_spacing.spacing_hypotheses.clear();
    assert!(FlagshipMathEngine::new(no_spacing).is_err());

    let mut zero_volatility = config();
    zero_volatility.volatility_per_root_second = 0.0;
    assert!(FlagshipMathEngine::new(zero_volatility).is_err());

    let mut tightening = config();
    tightening.envelope.degraded_uncertainty_multiplier = 0.5;
    assert!(FlagshipMathEngine::new(tightening).is_err());

    let mut anonymous_artifact = config();
    anonymous_artifact.artifact.artifact_id = String::new();
    assert!(FlagshipMathEngine::new(anonymous_artifact).is_err());

    let mut mismatched_posterior = config();
    mismatched_posterior.spacing = SpacingStatus::CalibratedEnsemble {
        candidate_family: "depth-proportional".to_owned(),
        posterior_weights: vec![1.0],
        fitted_through_sequence: 0,
        validation_window_ns: 60 * SECOND,
        uncertainty: 0.25,
    };
    assert!(FlagshipMathEngine::new(mismatched_posterior).is_err());

    let mut broken_explanations = config();
    broken_explanations.explanation.scores.pop();
    assert!(FlagshipMathEngine::new(broken_explanations).is_err());

    let mut stale_turning_schema = config();
    stale_turning_schema.turning.profit.coefficients = vec![0.0; 9];
    assert!(stale_turning_schema.validate().is_err());

    let mut negative_cost = config();
    negative_cost.costs.slippage_micros = -1;
    assert!(negative_cost.validate().is_err());

    let mut zero_impulse_window = config();
    zero_impulse_window.impulse_window_ns = 0;
    assert!(zero_impulse_window.validate().is_err());

    let mut zero_signal_validity = config();
    zero_signal_validity.signal_validity_ns = 0;
    assert!(zero_signal_validity.validate().is_err());

    let mut zero_lane_window = config();
    zero_lane_window.lane_window = 0;
    assert!(zero_lane_window.validate().is_err());
}

#[test]
fn the_calibrated_spacing_posterior_is_the_ensemble_actually_used() {
    let engine = FlagshipMathEngine::new(config()).expect("engine");
    let weights = engine.ensemble_weights();
    assert!((weights[0] - 0.7).abs() < 1e-12);
    assert!((weights[1] - 0.3).abs() < 1e-12);
}

#[test]
fn online_ensemble_learning_moves_weight_toward_the_better_hypothesis() {
    let mut learning = config();
    learning.ensemble_online_learning = true;
    learning.ensemble_learning_rate = 0.5;
    learning.spacing = SpacingStatus::CalibratedEnsemble {
        candidate_family: "depth-proportional".to_owned(),
        posterior_weights: vec![0.5, 0.5],
        fitted_through_sequence: 0,
        validation_window_ns: 60 * SECOND,
        uncertainty: 0.25,
    };
    let mut engine = FlagshipMathEngine::new(learning).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    // Asymmetric depth so the two spacing hypotheses evaluate the functional to
    // genuinely different values; symmetric books would make their losses tie.
    let lopsided = || {
        vec![VenueBook {
            venue: "coinbase".to_owned(),
            age_ns: 0,
            received_at_ns: None,
            source_time_ns: None,
            bids: vec![
                BookLevel {
                    price: 99_999.0,
                    size: 30.0,
                },
                BookLevel {
                    price: 99_998.0,
                    size: 10.0,
                },
                BookLevel {
                    price: 99_997.0,
                    size: 10.0,
                },
            ],
            asks: vec![
                BookLevel {
                    price: 100_001.0,
                    size: 5.0,
                },
                BookLevel {
                    price: 100_002.0,
                    size: 5.0,
                },
                BookLevel {
                    price: 100_003.0,
                    size: 30.0,
                },
            ],
        }]
    };
    let mut sequence = 2u64;
    for i in 0..10i64 {
        let at = (i + 1) * 200 * MS;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at)
                    .with_observation(Observation::ConstituentMesh { books: lopsided() }),
            )
            .expect("mesh");
        sequence += 1;
        // The official value lands where the mesh evaluations sit; both
        // hypotheses are close, but their losses differ deterministically.
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at + 50 * MS).with_observation(
                    Observation::OfficialRelay {
                        value_micros: 100_000_000_000,
                        effective_time_ns: Some(at + 40 * MS),
                        accumulator: None,
                    },
                ),
            )
            .expect("official");
        sequence += 1;
    }
    let weights = engine.ensemble_weights();
    assert!((weights[0] + weights[1] - 1.0).abs() < 1e-12);
    assert!(
        (weights[0] - weights[1]).abs() > 1e-9,
        "aligned official losses must move the posterior: {weights:?}"
    );
    // The engine also recorded timestamp-aligned fidelity residuals.
    assert!(engine.residuals().alignment().count() > 0);
}

/// Swing-scenario configuration: a level-only official model (order-zero
/// official jet, so synthetic sparse streams cannot manufacture drift
/// saturation), realistic once-per-second relay cadence, wide volatility so
/// the fair probability stays off the boundary, and an impulse threshold
/// between the up-ramp and down-bleed innovation sizes.
fn swing_config(projection: f64) -> MathConfig {
    let mut swing = config();
    swing.official_jet = JetConfig {
        order: 0,
        span_ns: 60 * SECOND,
        half_life_ns: 2 * SECOND,
        ridge: 1e-9,
        minimum_samples: 1,
        huber_delta: None,
    };
    swing.volatility_per_root_second = 200.0;
    // These scenarios probe the retracement/projection semantics against the
    // declared prior volatility; pin the runtime tracker to the prior so the
    // synthetic dollar-scale prints do not re-scale the fair state mid-test.
    swing.dynamics.minimum_samples = u32::MAX;
    swing.impulse_log_odds_threshold = 5e-4;
    swing.thesis.maximum_drift_projection_log_odds = projection;
    swing.continuation_risk_lambda = 0.0;
    swing.horizons_ns = vec![SECOND, 30 * SECOND];
    swing
        .seal_entry_calibration_payload()
        .expect("seal swing scenario");
    swing
}

/// Feed a steadily rising official stream at relay cadence: every print is a
/// distinct same-direction impulse in its own one-second bucket, so the thesis
/// accumulates genuine confirmations without saturating the fair state.
fn engine_with_confirmed_thesis(projection: f64) -> FlagshipMathEngine {
    let mut engine = FlagshipMathEngine::new(swing_config(projection)).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    engine
        .evaluate(&MathInput::heartbeat(2, 100 * MS).with_observation(kalshi_book()))
        .expect("book");
    for (sequence, i) in (3u64..).zip(0..12i64) {
        let at = 500 * MS + i * SECOND;
        engine
            .evaluate(&MathInput::heartbeat(sequence, at).with_observation(
                Observation::OfficialRelay {
                    value_micros: 100_000_000_000 + i * 2_000_000,
                    effective_time_ns: Some(at - 10 * MS),
                    accumulator: None,
                },
            ))
            .expect("official");
    }
    engine
        .evaluate(&MathInput::heartbeat(100, 12 * SECOND).with_observation(kalshi_book()))
        .expect("book");
    engine
}

#[test]
fn independent_confirmations_mature_the_thesis_and_extend_continuation() {
    // With drift projection enabled, a confirmed persistent displacement is
    // allowed to forecast beyond static convergence; with it disabled, the
    // continuation surface is capped at convergence to the current fair state.
    let mut projected = engine_with_confirmed_thesis(0.5);
    let mut capped = engine_with_confirmed_thesis(0.0);
    let projected_valuation = projected
        .evaluate(&MathInput::heartbeat(101, 12 * SECOND + MS))
        .expect("evaluate")
        .valuation
        .expect("valuation");
    let capped_valuation = capped
        .evaluate(&MathInput::heartbeat(101, 12 * SECOND + MS))
        .expect("evaluate")
        .valuation
        .expect("valuation");
    assert_eq!(
        projected_valuation.yes.thesis,
        dms_domain::ThesisState::Confirmed
    );
    assert!(
        projected_valuation.yes.continuation_value_micros
            > capped_valuation.yes.continuation_value_micros,
        "confirmed drift projection must extend continuation: {} vs {}",
        projected_valuation.yes.continuation_value_micros,
        capped_valuation.yes.continuation_value_micros
    );
    // The opposite side sees no thesis at all.
    assert_eq!(
        projected_valuation.no.thesis,
        dms_domain::ThesisState::Absent
    );
    // Entry, best-continuation, and shortest horizons are distinct objects.
    assert!(projected_valuation.yes.horizon_ns >= SECOND);
    assert!(
        projected_valuation.yes.short_horizon_continuation_micros
            <= projected_valuation.yes.continuation_value_micros
            || projected_valuation.yes.horizon_ns == SECOND
    );
}

#[test]
fn creeping_fair_retracement_decays_then_breaks_the_thesis() {
    // Build a confirmed upward thesis, then bleed the benchmark back in
    // one-dollar prints: each innovation stays below the impulse threshold
    // (never re-keying the direction), while the cumulative side-signed fair
    // retracement crosses the decay and break thresholds.
    let mut engine = engine_with_confirmed_thesis(0.0);
    let confirmed = engine
        .evaluate(&MathInput::heartbeat(101, 12 * SECOND + MS))
        .expect("evaluate")
        .valuation
        .expect("valuation");
    assert_eq!(confirmed.yes.thesis, dms_domain::ThesisState::Confirmed);

    let mut last = None;
    for (sequence, i) in (102u64..).zip(0..100i64) {
        let at = 13 * SECOND + i * SECOND;
        last = Some(
            engine
                .evaluate(&MathInput::heartbeat(sequence, at).with_observation(
                    Observation::OfficialRelay {
                        value_micros: 100_022_000_000 - (i + 1) * 1_000_000,
                        effective_time_ns: Some(at - 10 * MS),
                        accumulator: None,
                    },
                ))
                .expect("official"),
        );
    }
    let thesis = last
        .expect("outputs")
        .valuation
        .expect("valuation")
        .yes
        .thesis;
    assert!(
        matches!(
            thesis,
            dms_domain::ThesisState::Decaying | dms_domain::ThesisState::Broken
        ),
        "creeping retracement must weaken the thesis, got {thesis:?}"
    );
}

#[test]
fn a_violent_direction_rekey_breaks_the_held_old_side_thesis() {
    let mut engine = engine_with_confirmed_thesis(0.0);
    engine
        .evaluate(
            &MathInput::heartbeat(101, 12 * SECOND + MS).with_observation(Observation::Inventory {
                inventory: InventoryState {
                    yes: CountMicros::new(1_000_000).expect("inventory"),
                    no: CountMicros::ZERO,
                },
            }),
        )
        .expect("inventory");

    let reversal = engine
        .evaluate(&MathInput::heartbeat(102, 13 * SECOND).with_observation(
            Observation::OfficialRelay {
                value_micros: 98_000_000_000,
                effective_time_ns: Some(13 * SECOND - 10 * MS),
                accumulator: None,
            },
        ))
        .expect("violent reversal")
        .valuation
        .expect("valuation");
    assert_eq!(reversal.yes.thesis, dms_domain::ThesisState::Broken);
    assert!(matches!(
        reversal.no.thesis,
        dms_domain::ThesisState::Forming | dms_domain::ThesisState::Confirmed
    ));
}

#[test]
fn holding_peaks_and_scale_in_gating_are_tracked_from_inventory_truth() {
    let mut inputs = stream(12);
    let last_at = inputs.last().expect("inputs").receive_time_ns;
    inputs.push(MathInput::heartbeat(10_000, last_at + MS).with_observation(
        Observation::Inventory {
            inventory: InventoryState {
                yes: CountMicros::new(2_000_000).expect("inventory"),
                no: CountMicros::ZERO,
            },
        },
    ));
    inputs.push(MathInput::heartbeat(10_001, last_at + 2 * MS).with_observation(kalshi_book()));
    let outputs = run(&inputs);
    let valuation = outputs
        .last()
        .expect("outputs")
        .valuation
        .expect("valuation");
    // Holding bookkeeping exists only for the held side.
    assert!(valuation.yes.hold_start_exit_value_micros.is_some());
    assert!(valuation.yes.peak_exit_value_micros.is_some());
    assert!(
        valuation.yes.peak_exit_value_micros >= valuation.yes.hold_start_exit_value_micros,
        "the peak ratchets from the hold start"
    );
    assert!(valuation.no.hold_start_exit_value_micros.is_none());
    // Adding on the same impulse that opened the position is not allowed; the
    // flat side is unconstrained.
    assert!(!valuation.yes.scale_in_allowed);
    assert!(valuation.no.scale_in_allowed);
}

/// A genuinely displaced benchmark: officials pin the fair state two thousand
/// dollars above the target while the book stays at 48/52.
fn displaced_engine(barrier_offset_micros: i64) -> Vec<MathOutput> {
    let mut swing = swing_config(0.0);
    swing.favorable_barrier_offset_micros = barrier_offset_micros;
    swing
        .seal_entry_calibration_payload()
        .expect("seal displaced scenario");
    let mut engine = FlagshipMathEngine::new(swing).expect("engine");
    let mut outputs = Vec::new();
    outputs.push(
        engine
            .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
            .expect("window"),
    );
    for (sequence, i) in (2u64..).zip(0..8i64) {
        let at = 500 * MS + i * SECOND;
        outputs.push(
            engine
                .evaluate(&MathInput::heartbeat(sequence, at).with_observation(
                    Observation::OfficialRelay {
                        value_micros: 102_000_000_000,
                        effective_time_ns: Some(at - 10 * MS),
                        accumulator: None,
                    },
                ))
                .expect("official"),
        );
    }
    outputs.push(
        engine
            .evaluate(&MathInput::heartbeat(100, 8 * SECOND).with_observation(kalshi_book()))
            .expect("book"),
    );
    outputs
}

#[test]
fn signals_publish_a_path_barrier_probability_that_respects_the_offset() {
    let near = displaced_engine(30_000);
    let near_last = near.last().expect("outputs");
    let probabilities: Vec<u32> = near_last
        .evidence
        .iter()
        .map(|signal| signal.favorable_barrier_probability.raw())
        .collect();
    assert!(!probabilities.is_empty());
    assert!(probabilities.iter().all(|p| *p <= dms_domain::PPM_ONE));
    let near_best = probabilities.iter().max().copied().unwrap_or(0);
    assert!(
        near_best > 0,
        "a displaced fair state must make a near barrier reachable"
    );

    // A much more distant barrier must be strictly harder to reach.
    let far = displaced_engine(400_000);
    let far_best = far
        .last()
        .expect("outputs")
        .evidence
        .iter()
        .map(|signal| signal.favorable_barrier_probability.raw())
        .max()
        .unwrap_or(0);
    assert!(
        far_best < near_best,
        "distant barrier {far_best} must be less reachable than near {near_best}"
    );
}

#[test]
fn the_adverse_branch_widens_with_the_horizon_sigma() {
    // With the sigma multiplier on, the long-horizon extremum family carries a
    // strictly larger conditional Expected Shortfall than the short horizon;
    // with the multiplier off, the fixed floor keeps the branches close.
    let mut scaled = config();
    scaled.horizons_ns = vec![SECOND, 60 * SECOND];
    scaled.adverse_sigma_multiplier = 5.0;
    scaled
        .seal_entry_calibration_payload()
        .expect("seal adverse-branch scenario");
    let mut engine = FlagshipMathEngine::new(scaled).expect("engine");
    let mut last = None;
    for input in stream(12) {
        last = Some(engine.evaluate(&input).expect("evaluate"));
    }
    let last = last.expect("outputs");
    let shortfall = |horizon: i64| -> i64 {
        last.evidence
            .iter()
            .filter(|signal| {
                signal.family == "extremum-explanation"
                    && signal.side == Side::Yes
                    && signal.horizon_ns == horizon
            })
            .map(|signal| signal.expected_shortfall_micros)
            .max()
            .unwrap_or(0)
    };
    assert!(
        shortfall(60 * SECOND) > shortfall(SECOND),
        "long-horizon adverse branch must dominate: {} vs {}",
        shortfall(60 * SECOND),
        shortfall(SECOND)
    );
}

#[test]
fn published_horizons_are_the_deduplicated_effective_time_to_settlement() {
    let mut near_close = config();
    near_close.horizons_ns = vec![SECOND, 3 * SECOND, 30 * SECOND];
    near_close
        .seal_entry_calibration_payload()
        .expect("seal near-close scenario");
    let mut engine = FlagshipMathEngine::new(near_close).expect("engine");
    engine
        .evaluate(
            &MathInput::heartbeat(1, 0).with_observation(Observation::MarketWindow {
                start_ns: Some(0),
                end_ns: 10 * SECOND,
                averaging_ns: SECOND,
                expected_determination_ns: Some(10 * SECOND),
                latest_determination_ns: None,
                formal_expiration_ns: None,
                settlement_timer_ns: None,
                target_micros: 100_000_000_000,
                final_observation_count: 10,
                comparison: SettlementComparison::GreaterOrEqual,
            }),
        )
        .expect("window");
    engine
        .evaluate(&MathInput::heartbeat(2, 100 * MS).with_observation(kalshi_book()))
        .expect("book");
    engine
        .evaluate(
            &MathInput::heartbeat(3, 9 * SECOND + 600 * MS).with_observation(
                Observation::OfficialRelay {
                    value_micros: 100_000_000_000,
                    effective_time_ns: Some(9 * SECOND + 590 * MS),
                    accumulator: Some(AuthoritativeAccumulator {
                        average_micros: 100_000_000_000,
                        count: 6,
                        window_start_ns: Some(9 * SECOND),
                        window_end_ns: Some(10 * SECOND),
                    }),
                },
            ),
        )
        .expect("official");
    let output = engine
        .evaluate(&MathInput::heartbeat(4, 9 * SECOND + 700 * MS).with_observation(kalshi_book()))
        .expect("near-close book");
    let effective = 300 * MS;
    assert!(!output.evidence.is_empty());
    assert!(
        output
            .evidence
            .iter()
            .all(|signal| signal.horizon_ns == effective)
    );
    let identities = output
        .evidence
        .iter()
        .map(|signal| {
            (
                signal.side == Side::Yes,
                signal.family.as_str(),
                signal.horizon_ns,
                signal.quantity.raw(),
            )
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(identities.len(), output.evidence.len());
    let valuation = output.valuation.expect("valuation");
    assert_eq!(valuation.yes.horizon_ns, effective);
    assert_eq!(valuation.no.horizon_ns, effective);
}

#[test]
fn the_response_kernel_and_phase_lanes_stay_causal_under_replay() {
    let inputs = stream(18);
    let mut first = FlagshipMathEngine::new(config()).expect("engine");
    for input in &inputs {
        first.evaluate(input).expect("evaluate");
    }
    let mut second = FlagshipMathEngine::new(config()).expect("engine");
    for input in &inputs {
        second.evaluate(input).expect("evaluate");
    }
    assert_eq!(first.kernel().taps(), second.kernel().taps());
    assert_eq!(
        first.phase_bands()[0].samples(),
        second.phase_bands()[0].samples()
    );
    assert!((first.signed_area().area() - second.signed_area().area()).abs() < f64::EPSILON);
    assert!(first.kernel().updates() > 0, "the transport grid ticked");
}

#[test]
fn transport_lags_advance_with_physical_time_not_event_count() {
    // Two engines see the same latent path sampled at different event rates;
    // the kernel update count depends only on elapsed grid time.
    let mut sparse = FlagshipMathEngine::new(config()).expect("engine");
    let mut dense = FlagshipMathEngine::new(config()).expect("engine");
    for engine in [&mut sparse, &mut dense] {
        engine
            .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
            .expect("window");
        // A shared time origin for the transport grid.
        engine
            .evaluate(&MathInput::heartbeat(2, 0))
            .expect("origin");
    }
    // Sparse: one book event per second. Dense: ten per second.
    for (sequence, i) in (3u64..).zip(0..5i64) {
        sparse
            .evaluate(
                &MathInput::heartbeat(sequence, (i + 1) * SECOND).with_observation(kalshi_book()),
            )
            .expect("sparse");
    }
    for (sequence, i) in (3u64..).zip(0..50i64) {
        dense
            .evaluate(
                &MathInput::heartbeat(sequence, (i + 1) * 100 * MS).with_observation(kalshi_book()),
            )
            .expect("dense");
    }
    // Same elapsed span (5 s), same grid step (100 ms): the kernel saw the same
    // number of grid ticks despite a tenfold difference in event counts.
    assert_eq!(sparse.kernel().updates(), dense.kernel().updates());
}

fn leader_config() -> LeaderConfig {
    LeaderConfig {
        drift_weight: 1.0,
        maximum_age_ns: 2 * SECOND,
        jet: jet(),
        sources: BTreeMap::new(),
        basis_smoothing: 0.1,
        basis_variance_floor_levels2: 1.0,
    }
}

fn leader_quote(source: &str, level: f64, received_at_ns: i64) -> Observation {
    Observation::LeaderQuote {
        source: source.to_owned(),
        received_at_ns,
        source_time_ns: None,
        bid_price_micros: None,
        ask_price_micros: None,
        bid_quantity_micros: None,
        ask_quantity_micros: None,
        mid_price_micros: (level * MICROS_PER_LEVEL) as i64,
    }
}

fn fitted_leader_source(correlation_tag: &str, reliability: f64) -> LeaderSourceConfig {
    LeaderSourceConfig {
        correlation_tag: correlation_tag.to_owned(),
        reliability,
    }
}

#[test]
fn correlated_leader_routes_are_one_group_and_fitted_reliability_can_dominate() {
    let mut math = config();
    let mut leader = leader_config();
    leader.sources = BTreeMap::from([
        ("pyth-direct".to_owned(), fitted_leader_source("pyth", 10.0)),
        ("pyth-kalshi".to_owned(), fitted_leader_source("pyth", 10.0)),
        (
            "flat-venue".to_owned(),
            fitted_leader_source("flat-venue", 1.0),
        ),
    ]);
    math.leader = Some(leader);
    let mut engine = FlagshipMathEngine::new(math).expect("engine");
    let mut sequence = 0;
    let mut at_ns = 0;
    for index in 0..30 {
        at_ns = index * 100 * MS;
        let moving = 100_000.0 + index as f64 * 0.2;
        for (source, value) in [
            ("pyth-direct", moving),
            ("pyth-kalshi", moving),
            ("flat-venue", 100_000.0),
        ] {
            sequence += 1;
            engine
                .evaluate(
                    &MathInput::heartbeat(sequence, at_ns)
                        .with_observation(leader_quote(source, value, at_ns)),
                )
                .expect("leader observation");
        }
    }
    let drift = engine.benchmark_drift(at_ns);
    assert!(
        (drift - 20.0 / 11.0).abs() < 0.05,
        "duplicate Pyth delivery must not double its group, while its fitted reliability dominates: {drift}"
    );
}

#[test]
fn leader_dominance_has_no_structural_unit_ceiling() {
    let mut math = config();
    let mut leader = leader_config();
    leader.drift_weight = 2.0;
    leader
        .sources
        .insert("leader".to_owned(), fitted_leader_source("leader", 1.0));
    math.leader = Some(leader);
    let mut engine = FlagshipMathEngine::new(math).expect("engine");
    for index in 0..30_u64 {
        let at_ns = index as i64 * 100 * MS;
        engine
            .evaluate(
                &MathInput::heartbeat(index + 1, at_ns).with_observation(leader_quote(
                    "leader",
                    100_000.0 + index as f64 * 0.2,
                    at_ns,
                )),
            )
            .expect("leader");
    }
    assert!((engine.benchmark_drift(29 * 100 * MS) - 4.0).abs() < 0.05);
}

#[test]
fn leader_basis_state_and_explicit_predictions_never_mutate_official_truth() {
    let mut math = config();
    let mut leader = leader_config();
    leader.sources.insert(
        "basis-leader".to_owned(),
        fitted_leader_source("basis-leader", 1.0),
    );
    math.leader = Some(leader);
    math.predicted_official = Some(PredictedOfficialConfig {
        maximum_age_ns: 5 * SECOND,
        sources: BTreeMap::from([(
            "model-a".to_owned(),
            PredictedOfficialSourceConfig {
                correlation_tag: "model-a".to_owned(),
                reliability: 1.0,
            },
        )]),
    });
    let mut engine = FlagshipMathEngine::new(math).expect("engine");
    engine
        .absorb_leader(
            100 * MS,
            100 * MS,
            "basis-leader",
            Some(100 * MS),
            None,
            None,
            None,
            None,
            (90_000.0 * MICROS_PER_LEVEL) as i64,
        )
        .expect("leader");
    engine
        .absorb_official(
            200 * MS,
            (100_000.0 * MICROS_PER_LEVEL) as i64,
            Some(200 * MS),
            None,
        )
        .expect("official");
    engine
        .absorb_leader(
            300 * MS,
            300 * MS,
            "basis-leader",
            Some(300 * MS),
            None,
            None,
            None,
            None,
            (91_000.0 * MICROS_PER_LEVEL) as i64,
        )
        .expect("leader");
    let basis_estimate = engine
        .predicted_official_estimate(300 * MS, 100_000.0)
        .expect("basis prediction")
        .0;
    assert!((basis_estimate - 101_000.0).abs() < 1.0e-9);
    engine
        .absorb_predicted_official(
            400 * MS,
            "model-a",
            (102_000.0 * MICROS_PER_LEVEL) as i64,
            SECOND,
            MICROS_PER_LEVEL.powi(2),
        )
        .expect("predicted state");
    assert_eq!(
        engine
            .state
            .official
            .expect("official remains")
            .value_levels,
        100_000.0
    );
    let predicted = engine
        .predicted_official_estimate(400 * MS, 100_000.0)
        .expect("combined prediction")
        .0;
    assert!(predicted > basis_estimate);
}

#[test]
fn agreeing_predicted_official_groups_do_not_amplify_the_same_level_move() {
    let mut math = config();
    math.predicted_official = Some(PredictedOfficialConfig {
        maximum_age_ns: 5 * SECOND,
        sources: BTreeMap::from([
            (
                "model-a".to_owned(),
                PredictedOfficialSourceConfig {
                    correlation_tag: "model-a".to_owned(),
                    reliability: 1.0,
                },
            ),
            (
                "model-b".to_owned(),
                PredictedOfficialSourceConfig {
                    correlation_tag: "model-b".to_owned(),
                    reliability: 10.0,
                },
            ),
        ]),
    });
    let mut engine = FlagshipMathEngine::new(math).expect("engine");
    for source in ["model-a", "model-b"] {
        engine
            .absorb_predicted_official(
                100 * MS,
                source,
                (102_000.0 * MICROS_PER_LEVEL) as i64,
                SECOND,
                MICROS_PER_LEVEL.powi(2),
            )
            .expect("prediction");
    }
    let estimate = engine
        .predicted_official_estimate(100 * MS, 100_000.0)
        .expect("combined prediction")
        .0;
    assert!((estimate - 102_000.0).abs() < 1.0e-9);
}

#[test]
fn prediction_books_and_rich_leader_quotes_enter_typed_turning_features() {
    let mut math = config();
    let mut leader = leader_config();
    leader.jet.order = 2;
    leader.sources.insert(
        "rich-leader".to_owned(),
        fitted_leader_source("rich-leader", 1.0),
    );
    math.leader = Some(leader);
    math.prediction_market = Some(PredictionMarketEvidenceConfig {
        maximum_age_ns: 5 * SECOND,
        sources: BTreeMap::from([(
            "prediction".to_owned(),
            PredictionMarketSourceConfig {
                correlation_tag: "gemini".to_owned(),
                reliability: 1.0,
            },
        )]),
    });
    let mut engine = FlagshipMathEngine::new(math).expect("engine");
    let mut sequence = 0;
    for (index, level) in [100_000.0, 100_001.0, 100_004.0, 100_009.0]
        .into_iter()
        .enumerate()
    {
        sequence += 1;
        let at_ns = (index as i64 + 1) * SECOND;
        engine
            .evaluate(&MathInput::heartbeat(sequence, at_ns).with_observation(
                Observation::LeaderQuote {
                    source: "rich-leader".to_owned(),
                    received_at_ns: at_ns,
                    source_time_ns: Some(at_ns),
                    bid_price_micros: Some(((level - 0.5) * MICROS_PER_LEVEL) as i64),
                    ask_price_micros: Some(((level + 0.5) * MICROS_PER_LEVEL) as i64),
                    bid_quantity_micros: Some((10 + index as i64) * 1_000_000),
                    ask_quantity_micros: Some((5 + index as i64) * 1_000_000),
                    mid_price_micros: (level * MICROS_PER_LEVEL) as i64,
                },
            ))
            .expect("rich leader");
    }
    sequence += 1;
    engine
        .evaluate(
            &MathInput::heartbeat(sequence, 5 * SECOND).with_observation(
                Observation::PredictionMarketBook {
                    source: "prediction".to_owned(),
                    correlation_tag: "gemini".to_owned(),
                    instrument: "GEMI-BTC05M2607301700-UP".to_owned(),
                    received_at_ns: 5 * SECOND,
                    direction: PredictionDirection::Up,
                    horizon_ns: 5 * 60 * SECOND,
                    expiry_ns: 10 * SECOND,
                    strike_micros: None,
                    bid_probability_micros: Some(700_000),
                    ask_probability_micros: Some(800_000),
                    bid_quantity_micros: Some(2_000_000),
                    ask_quantity_micros: Some(3_000_000),
                    source_time_ns: Some(5 * SECOND),
                },
            ),
        )
        .expect("prediction book");
    let features = engine.turning_features(Side::Yes, 5 * SECOND);
    assert!(features.prediction_market_turning > 0.4);
    assert!(features.leader_acceleration > 0.0);
    assert!(features.leader_spread_ppm > 0.0);
    assert!(features.leader_depth_imbalance > 0.0);
    assert_ne!(features.leader_depth_flow, 0.0);

    sequence += 1;
    engine
        .evaluate(
            &MathInput::heartbeat(sequence, 5 * SECOND).with_observation(
                Observation::MarketWindow {
                    start_ns: Some(0),
                    end_ns: 100 * SECOND,
                    averaging_ns: 60 * SECOND,
                    expected_determination_ns: None,
                    latest_determination_ns: None,
                    formal_expiration_ns: None,
                    settlement_timer_ns: None,
                    target_micros: 100_000 * MICROS_PER_LEVEL as i64,
                    final_observation_count: 60,
                    comparison: SettlementComparison::LessOrEqual,
                },
            ),
        )
        .expect("inverse contract");
    let inverse = engine.turning_features(Side::Yes, 5 * SECOND);
    assert!((inverse.prediction_market_turning + features.prediction_market_turning).abs() < 1e-12);
    assert!((inverse.leader_acceleration + features.leader_acceleration).abs() < 1e-12);
    assert!((inverse.leader_depth_imbalance + features.leader_depth_imbalance).abs() < 1e-12);
    assert!((inverse.leader_depth_flow + features.leader_depth_flow).abs() < 1e-12);
    assert!((inverse.leader_spread_ppm - features.leader_spread_ppm).abs() < 1e-12);
}

#[test]
fn heterogeneous_leader_bases_do_not_pollute_the_fused_drift() {
    // Two leader instruments carry the same true velocity (+0.5 level/s) but
    // sit 20 levels apart (a venue/quote-asset basis), and the offset source
    // only comes online halfway through. In one shared window that arrival
    // would differentiate the basis into a large spurious velocity; per-source
    // jets with velocity fusion must recover the shared truth instead.
    let mut with_leader = config();
    with_leader.leader = Some(leader_config());
    let mut engine = FlagshipMathEngine::new(with_leader).expect("engine");
    let mut sequence = 0u64;
    let mut at = 0i64;
    for i in 0..=30i64 {
        at = i * 100 * MS;
        let truth = 100_000.0 + i as f64 * 0.05;
        sequence += 1;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at)
                    .with_observation(leader_quote("pyth", truth, at)),
            )
            .expect("first leader");
        if i >= 15 {
            sequence += 1;
            engine
                .evaluate(
                    &MathInput::heartbeat(sequence, at).with_observation(leader_quote(
                        "binance-us",
                        truth + 20.0,
                        at,
                    )),
                )
                .expect("second leader");
        }
    }
    let drift = engine.benchmark_drift(at);
    assert!(
        (drift - 0.5).abs() < 0.05,
        "fused drift must recover the shared velocity, got {drift}"
    );
}

#[test]
fn a_stale_leader_source_is_excluded_per_source_not_globally() {
    // Source "flat" broadcasts a zero-velocity level until t = 1 s and then
    // dies; source "moving" keeps a +1 level/s stream. Long after the maximum
    // age, only "moving" is fresh: the dead flat source must not drag the
    // fused velocity toward zero, and the fresh one keeps fusion alive alone.
    let mut with_leader = config();
    with_leader.leader = Some(leader_config());
    let mut engine = FlagshipMathEngine::new(with_leader).expect("engine");
    let mut sequence = 0u64;
    let mut at = 0i64;
    for i in 0..=80i64 {
        at = i * 100 * MS;
        sequence += 1;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at).with_observation(leader_quote(
                    "moving",
                    100_000.0 + i as f64 * 0.1,
                    at,
                )),
            )
            .expect("moving leader");
        if i <= 10 {
            sequence += 1;
            engine
                .evaluate(
                    &MathInput::heartbeat(sequence, at)
                        .with_observation(leader_quote("flat", 100_000.0, at)),
                )
                .expect("flat leader");
        }
    }
    let drift = engine.benchmark_drift(at);
    assert!(
        (drift - 1.0).abs() < 0.05,
        "a stale source polluted the fused drift: {drift}"
    );
}

#[test]
fn a_single_leader_reproduces_the_weighted_blend_with_the_official_jet() {
    // One configured source, no official truth: the drift must be exactly the
    // configured weight times the source velocity, the same blend a single
    // shared-window leader produced before jets became per-source.
    let mut with_leader = config();
    with_leader.leader = Some(LeaderConfig {
        drift_weight: 0.25,
        maximum_age_ns: 2 * SECOND,
        jet: jet(),
        sources: BTreeMap::new(),
        basis_smoothing: 0.1,
        basis_variance_floor_levels2: 1.0,
    });
    let mut engine = FlagshipMathEngine::new(with_leader).expect("engine");
    let mut at = 0i64;
    for i in 0..=20i64 {
        at = i * 100 * MS;
        engine
            .evaluate(
                &MathInput::heartbeat(i as u64 + 1, at).with_observation(leader_quote(
                    "solo",
                    100_000.0 + i as f64 * 0.2,
                    at,
                )),
            )
            .expect("solo leader");
    }
    let drift = engine.benchmark_drift(at);
    assert!(
        (drift - 0.25 * 2.0).abs() < 0.02,
        "single-source blend must be weight times velocity, got {drift}"
    );
}

#[test]
fn leader_quotes_without_leader_configuration_stay_lane_traffic_only() {
    // Without a leader configuration the quotes are recorded and nothing else:
    // no jet forms and the drift stays the official-only value.
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    let mut at = 0i64;
    for i in 0..=10i64 {
        at = i * 100 * MS;
        engine
            .evaluate(
                &MathInput::heartbeat(i as u64 + 1, at).with_observation(leader_quote(
                    "ignored",
                    100_000.0 + i as f64 * 5.0,
                    at,
                )),
            )
            .expect("unconfigured leader");
    }
    assert!(
        engine.benchmark_drift(at).abs() < f64::EPSILON,
        "an unconfigured leader must contribute nothing"
    );
}

#[test]
fn leader_traffic_cannot_manufacture_benchmark_zero_returns() {
    let mut with_leader = config();
    with_leader.leader = Some(leader_config());
    with_leader.dynamics.minimum_samples = 1;
    let mut baseline = FlagshipMathEngine::new(with_leader.clone()).expect("baseline");
    let mut interleaved = FlagshipMathEngine::new(with_leader).expect("interleaved");

    for engine in [&mut baseline, &mut interleaved] {
        engine
            .evaluate(&MathInput::heartbeat(0, 0).with_observation(market_window()))
            .expect("window");
        engine
            .evaluate(&MathInput::heartbeat(1, 100 * MS).with_observation(
                Observation::ConstituentMesh {
                    books: books(100_000.0),
                },
            ))
            .expect("first mesh");
    }
    interleaved
        .evaluate(
            &MathInput::heartbeat(2, 200 * MS).with_observation(leader_quote(
                "fast",
                100_010.0,
                200 * MS,
            )),
        )
        .expect("leader one");
    interleaved
        .evaluate(
            &MathInput::heartbeat(3, 300 * MS).with_observation(leader_quote(
                "fast",
                100_020.0,
                300 * MS,
            )),
        )
        .expect("leader two");

    let baseline_output = baseline
        .evaluate(&MathInput::heartbeat(2, 350 * MS).with_observation(
            Observation::ConstituentMesh {
                books: books(100_001.0),
            },
        ))
        .expect("baseline second mesh");
    let interleaved_output = interleaved
        .evaluate(&MathInput::heartbeat(4, 350 * MS).with_observation(
            Observation::ConstituentMesh {
                books: books(100_001.0),
            },
        ))
        .expect("interleaved second mesh");
    let baseline_dynamics = baseline_output.dynamics.expect("baseline dynamics");
    let interleaved_dynamics = interleaved_output.dynamics.expect("interleaved dynamics");
    assert_eq!(baseline_dynamics.accepted_samples, 1);
    assert_eq!(
        interleaved_dynamics.accepted_samples,
        baseline_dynamics.accepted_samples
    );
    assert!(
        (interleaved_dynamics.raw_realized_volatility_per_root_second
            - baseline_dynamics.raw_realized_volatility_per_root_second)
            .abs()
            < 1e-12
    );
}

#[test]
fn model_uncertainty_is_the_transported_fair_uncertainty_alone() {
    // The level-space mesh budget reaches log-odds space through the transport
    // Jacobian inside `fair_log_odds_variance`. With healthy lanes the
    // published model uncertainty must equal its square root exactly — any
    // extra term would double-count the budget, and in incoherent units.
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    let mut last = None;
    for input in &stream(12) {
        last = Some(engine.evaluate(input).expect("evaluate"));
    }
    let last = last.expect("outputs");
    let state = last.fair_state.expect("fair state");
    assert!(
        (engine.lane_widening() - 1.0).abs() < f64::EPSILON,
        "this stream must keep every lane healthy"
    );
    assert!(!last.evidence.is_empty());
    let expected = state.fair_log_odds_variance.sqrt();
    for signal in &last.evidence {
        assert!(
            (signal.model_uncertainty - expected).abs() <= 1e-12 * expected.max(1.0),
            "model uncertainty {} must equal the transported fair sd {expected}",
            signal.model_uncertainty
        );
    }
}

/// Sequential-evidence scenario: an order-zero official jet (level-driven
/// fair, zero measured drift, so theta sits at the configured floor), the
/// volatility tracker pinned to the prior, a four-second reference horizon
/// (theta floor 0.5 per root second), and an impulse threshold that +4-level
/// rise prints (≈ 0.044 log-odds) exceed while −1.5-level creep prints
/// (≈ 0.016) stay silent.
fn sequential_config() -> MathConfig {
    let mut sequential = config();
    sequential.official_jet = JetConfig {
        order: 0,
        span_ns: 60 * SECOND,
        half_life_ns: 2 * SECOND,
        ridge: 1e-9,
        minimum_samples: 1,
        huber_delta: None,
    };
    sequential.dynamics.minimum_samples = u32::MAX;
    sequential.sequential.reference_horizon_ns = 4 * SECOND;
    sequential.impulse_log_odds_threshold = 0.02;
    sequential
        .seal_entry_calibration_payload()
        .expect("seal sequential scenario");
    sequential
}

fn official_print(value_micros: i64, at: i64) -> Observation {
    Observation::OfficialRelay {
        value_micros,
        effective_time_ns: Some(at - 10 * MS),
        accumulator: None,
    }
}

#[test]
fn a_thesis_never_credits_the_increment_that_formed_it() {
    let mut engine = FlagshipMathEngine::new(sequential_config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    engine
        .evaluate(&MathInput::heartbeat(2, 100 * MS).with_observation(kalshi_book()))
        .expect("book");
    engine
        .evaluate(
            &MathInput::heartbeat(3, SECOND)
                .with_observation(official_print(100_000_000_000, SECOND)),
        )
        .expect("anchor");
    let formed = engine
        .evaluate(
            &MathInput::heartbeat(4, 2 * SECOND)
                .with_observation(official_print(100_100_000_000, 2 * SECOND)),
        )
        .expect("forming impulse");
    let sequential = formed
        .dynamics
        .expect("dynamics")
        .sequential
        .expect("new thesis");
    assert!(sequential.direction_llr.abs() < f64::EPSILON);
    assert!(sequential.stall_cusum.abs() < f64::EPSILON);
    assert!(sequential.reversal_cusum.abs() < f64::EPSILON);
}

#[test]
fn a_clean_move_confirms_sequentially_before_the_impulse_count() {
    // With an unreachable confirmation count, only the direction SPRT can
    // confirm: a clean rising path accumulates log-likelihood support and
    // crosses the Wald boundary within a handful of prints.
    let mut config = sequential_config();
    config.thesis.confirmations_required = 99;
    let mut engine = FlagshipMathEngine::new(config).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    engine
        .evaluate(&MathInput::heartbeat(2, 100 * MS).with_observation(kalshi_book()))
        .expect("book");
    for (sequence, i) in (3u64..).zip(0..20i64) {
        let at = SECOND + i * SECOND;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at)
                    .with_observation(official_print(100_000_000_000 + (i + 1) * 4_000_000, at)),
            )
            .expect("official");
    }
    let output = engine
        .evaluate(&MathInput::heartbeat(100, 21 * SECOND).with_observation(kalshi_book()))
        .expect("book");
    let valuation = output.valuation.expect("valuation");
    assert_eq!(valuation.yes.thesis, dms_domain::ThesisState::Confirmed);
    let sequential = output
        .dynamics
        .expect("dynamics")
        .sequential
        .expect("sequential");
    assert!(
        sequential.direction_llr >= sequential.boundary,
        "confirmation must come from sequential support: {sequential:?}"
    );
}

#[test]
fn a_move_that_stalls_decays_by_accumulated_stall_evidence() {
    // The benchmark rises, confirms, then freezes. The fair state holds its
    // peak (order-zero jet: no drift projection to collapse), so the
    // retracement rules see nothing — only the stall CUSUM, charging its
    // theta-squared allowance against a path that stopped advancing, can
    // conclude the move is over.
    let mut engine = FlagshipMathEngine::new(sequential_config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    engine
        .evaluate(&MathInput::heartbeat(2, 100 * MS).with_observation(kalshi_book()))
        .expect("book");
    let mut sequence = 3u64;
    for i in 0..6i64 {
        let at = SECOND + i * SECOND;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at)
                    .with_observation(official_print(100_000_000_000 + (i + 1) * 4_000_000, at)),
            )
            .expect("rise");
        sequence += 1;
    }
    for i in 0..30i64 {
        let at = 7 * SECOND + i * SECOND;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at)
                    .with_observation(official_print(100_024_000_000, at)),
            )
            .expect("stall");
        sequence += 1;
    }
    let output = engine
        .evaluate(&MathInput::heartbeat(sequence, 37 * SECOND).with_observation(kalshi_book()))
        .expect("book");
    let valuation = output.valuation.expect("valuation");
    assert_eq!(valuation.yes.thesis, dms_domain::ThesisState::Decaying);
    let sequential = output
        .dynamics
        .expect("dynamics")
        .sequential
        .expect("sequential");
    assert!(
        sequential.stall_cusum >= sequential.boundary,
        "decay must come from stall evidence: {sequential:?}"
    );
    assert!(
        sequential.reversal_cusum < sequential.boundary,
        "a stall is not a reversal: {sequential:?}"
    );
}

#[test]
fn a_sub_impulse_creep_reversal_breaks_by_sequential_evidence_alone() {
    // Retracement thresholds are pushed out of reach: the old rules cannot
    // break this thesis. A creep of −1.5 levels per print stays below the
    // impulse threshold (no direction re-key) yet accumulates reversal
    // log-likelihood, and the CUSUM alone must conclude Broken.
    let mut config = sequential_config();
    config.thesis.decay_retracement_sigma = 1e6;
    config.thesis.break_retracement_sigma = 2e6;
    let mut engine = FlagshipMathEngine::new(config).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    engine
        .evaluate(&MathInput::heartbeat(2, 100 * MS).with_observation(kalshi_book()))
        .expect("book");
    let mut sequence = 3u64;
    for i in 0..6i64 {
        let at = SECOND + i * SECOND;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at)
                    .with_observation(official_print(100_000_000_000 + (i + 1) * 4_000_000, at)),
            )
            .expect("rise");
        sequence += 1;
    }
    for i in 0..14i64 {
        let at = 7 * SECOND + i * SECOND;
        engine
            .evaluate(
                &MathInput::heartbeat(sequence, at)
                    .with_observation(official_print(100_024_000_000 - (i + 1) * 1_500_000, at)),
            )
            .expect("creep");
        sequence += 1;
    }
    let output = engine
        .evaluate(&MathInput::heartbeat(sequence, 21 * SECOND).with_observation(kalshi_book()))
        .expect("book");
    let valuation = output.valuation.expect("valuation");
    assert_eq!(valuation.yes.thesis, dms_domain::ThesisState::Broken);
    let sequential = output
        .dynamics
        .expect("dynamics")
        .sequential
        .expect("sequential");
    assert!(
        sequential.reversal_cusum >= sequential.boundary,
        "the break must come from reversal evidence: {sequential:?}"
    );
}

#[test]
fn a_no_information_world_yields_no_positive_fee_net_entry_evidence() {
    // Leak check on the evidence path: a driftless benchmark pinned exactly at
    // the strike with a symmetric fee-bearing book carries zero predictive
    // information, so no published entry signal may claim positive net value.
    let mut inputs = vec![MathInput::heartbeat(1, 0).with_observation(market_window())];
    for i in 0..40i64 {
        let at = (i + 1) * 100 * MS;
        inputs.push(MathInput::heartbeat(2 * i as u64 + 2, at).with_observation(
            Observation::ConstituentMesh {
                books: books(100_000.0),
            },
        ));
        inputs.push(
            MathInput::heartbeat(2 * i as u64 + 3, at + 10 * MS).with_observation(kalshi_book()),
        );
    }
    let outputs = run(&inputs);
    let signals: Vec<&EvidenceSignal> = outputs
        .iter()
        .flat_map(|output| output.evidence.iter())
        .collect();
    assert!(
        !signals.is_empty(),
        "the pipeline must still publish (negative) evidence, not fall silent"
    );
    for signal in &signals {
        assert!(
            signal.expected_net_value_micros < 0,
            "manufactured edge in a no-information world: {} claims {}",
            signal.signal_id,
            signal.expected_net_value_micros
        );
    }
}

#[test]
fn a_sparse_current_event_is_not_backdated_into_earlier_transport_bins() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");

    // Nine empty 100 ms bins precede this observation. Its fair innovation
    // belongs to the exactly coincident 1 s boundary, not the 100 ms boundary.
    engine
        .evaluate(
            &MathInput::heartbeat(2, SECOND).with_observation(Observation::ConstituentMesh {
                books: books(100_500.0),
            }),
        )
        .expect("sparse mesh");

    let history = engine.kernel().innovation_history();
    assert!(
        history[0].abs() > 1e-9,
        "the current fair innovation must occupy the current grid bin"
    );
    assert!(
        history[1..].iter().all(|value| value.abs() < 1e-12),
        "earlier retained bins must remain empty"
    );
}

#[test]
fn quiet_time_decays_hawkes_fill_and_quote_loss_estimates_to_now() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine
        .evaluate(&MathInput::heartbeat(1, 0).with_observation(market_window()))
        .expect("window");
    engine
        .evaluate(&MathInput::heartbeat(2, 0).with_observation(kalshi_book()))
        .expect("book");

    let horizon = 1.0;
    let near_survival = engine.quote_survival_probability(0, horizon);
    let quiet_survival = engine.quote_survival_probability(10 * SECOND, horizon);
    assert!(
        quiet_survival > near_survival,
        "quote-loss intensity must decay during a quiet interval"
    );

    let hazards = engine
        .config
        .turning
        .hazards(&TurningFeatures::default())
        .expect("hazards");
    let near_fill = engine
        .maker_fill_probability(Side::Yes, hazards, 0, horizon)
        .expect("near fill");
    let quiet_fill = engine
        .maker_fill_probability(Side::Yes, hazards, 10 * SECOND, horizon)
        .expect("quiet fill");
    assert!(
        quiet_fill < near_fill,
        "resting fill intensity must also be evaluated at the decision time"
    );
}

#[test]
fn uncovered_exit_depth_is_valued_at_zero_instead_of_the_touch() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    engine.state.book_at_ns = Some(0);
    engine.state.yes_bids = ladder(&[(400_000, 1_000_000)]);
    engine.state.no_bids = ladder(&[(400_000, 5_000_000)]);
    let quantity = CountMicros::new(5_000_000).expect("quantity");

    let prices = engine
        .side_prices(Side::Yes, quantity)
        .expect("side prices");
    assert!(prices.ask_depth_sufficient);
    assert!(!prices.bid_depth_sufficient);
    assert!(
        (prices.bid_vwap - 80_000.0).abs() < 1e-9,
        "one contract at 40 cents plus four uncovered contracts at zero"
    );
}

#[test]
fn one_sided_book_preserves_held_side_valuation_without_creating_an_entry() {
    let mut engine = FlagshipMathEngine::new(config()).expect("engine");
    let inputs = stream(10);
    let at_ns = inputs.last().expect("inputs").receive_time_ns;
    for input in inputs {
        engine.evaluate(&input).expect("evaluate");
    }
    let output = engine
        .evaluate(
            &MathInput::heartbeat(10_000, at_ns + MS).with_observation(Observation::Batch {
                observations: vec![
                    Observation::Inventory {
                        inventory: InventoryState {
                            yes: CountMicros::new(1_000_000).expect("held yes"),
                            no: CountMicros::ZERO,
                        },
                    },
                    Observation::KalshiBook {
                        yes_bids: ladder(&[(480_000, 5_000_000)]),
                        no_bids: Vec::new(),
                        received_at_ns: None,
                        source_time_ns: None,
                    },
                ],
            }),
        )
        .expect("one-sided evaluation");

    let yes_prices = engine
        .side_prices(Side::Yes, CountMicros::new(1_000_000).expect("quantity"))
        .expect("conservative prices");
    assert_eq!(yes_prices.top_ask.raw(), dms_domain::MICROS_PER_DOLLAR);
    assert!(!yes_prices.ask_depth_sufficient);
    assert!(yes_prices.bid_depth_sufficient);

    let valuation = output.valuation.expect("one-sided valuation");
    assert!(
        valuation.yes.immediate_exit_value_micros > 0,
        "the displayed held-side bid remains executable"
    );
    assert_eq!(
        valuation.no.immediate_exit_value_micros, 0,
        "the missing exit ladder is zero recovery"
    );

    assert!(
        output.evidence.is_empty(),
        "worst-case placeholders never manufacture an entry"
    );
    assert!(output.valuation.is_some());
}

#[test]
fn latency_cost_converts_fisher_velocity_at_the_current_probability() {
    let at_even_odds = fisher_velocity_latency_cost_micros(1.0, 0.5, 1.0);
    assert!(
        (at_even_odds - 500_000.0).abs() < 1e-9,
        "the Fisher-to-price Jacobian is one half at even odds"
    );

    let low_probability = fisher_velocity_latency_cost_micros(1.0, 0.04, 1.0);
    let mirrored_probability = fisher_velocity_latency_cost_micros(1.0, 0.96, 1.0);
    assert!((low_probability - 195_959.179_422_654_24).abs() < 1e-9);
    assert!(
        (low_probability - mirrored_probability).abs() < 1e-9,
        "the Bernoulli Fisher Jacobian is symmetric around even odds"
    );
}
