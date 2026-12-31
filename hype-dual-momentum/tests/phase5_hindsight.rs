use std::collections::{BTreeMap, BTreeSet};

use kalshi_hype_dual_momentum_bot::{
    account::{FeeAccumulatorBook, LiquidityRole, QuadraticFeeModel},
    contract_registry::{PriceConvention, PriceGrid},
    domain::{ContractSide, KalshiBookState, PriceLevel},
    hindsight::{
        audit_grouped_split, build_extremum_tree, evaluate_strategy, executable_oracle,
        grouped_chronological_split, label_direct_states, label_economic_opportunities,
        replay_raw_fixture, DirectLabelKind, EconomicOpportunity, EvaluationReport, ExtremumTree,
        FirstPassageRule, FittedArtifactBinding, GeometricLeg, HindsightFrame, LegDirection,
        MarketPartitionInput, OracleResult, OracleState, Partition, Phase5Manifest,
        RawReplayFixture, ScaleRule, StrategyTrace,
    },
    intent_contract::{build_reference_cycle, ReferenceCycleStep},
    order_book::{ExecutableMarketState, ExecutablePath, ExecutionTier},
};
use rust_decimal::Decimal;

fn d(value: &str) -> Decimal {
    value.parse().expect("fixture decimal")
}

fn no_fee_model() -> QuadraticFeeModel {
    QuadraticFeeModel {
        fee_type: "quadratic_contract_fee".into(),
        maker_coefficient: Decimal::ZERO,
        taker_coefficient: Decimal::ZERO,
        multiplier: Decimal::ONE,
        centicent_increment: d("0.0001"),
        balance_increment: d("0.0001"),
        rebate_increment: d("0.01"),
        source_hash: "no-fee-test-fixture".into(),
    }
}

fn friction_fee_model() -> QuadraticFeeModel {
    QuadraticFeeModel {
        maker_coefficient: d("0.0175"),
        taker_coefficient: d("0.07"),
        balance_increment: d("0.01"),
        source_hash: "fee-test-fixture".into(),
        ..no_fee_model()
    }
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

fn level(price: Decimal, quantity: Decimal) -> PriceLevel {
    PriceLevel { price, quantity }
}

fn market_at(ticker: &str, yes_center: Decimal, event_id: &str, ns: u64) -> ExecutableMarketState {
    let yes_bid = yes_center - d("0.01");
    let yes_ask = yes_center + d("0.01");
    let no_bid = Decimal::ONE - yes_ask;
    let no_ask = Decimal::ONE - yes_bid;
    let book = KalshiBookState {
        market_ticker: ticker.into(),
        yes_bids: vec![level(yes_bid, d("10"))],
        yes_asks: vec![level(yes_ask, d("10"))],
        no_bids: vec![level(no_bid, d("10"))],
        no_asks: vec![level(no_ask, d("10"))],
        synchronized: true,
        sequence: Some(ns),
    };
    ExecutableMarketState::from_binary_book(&book, &grid(), Decimal::ONE, event_id, ns)
        .expect("valid executable hindsight fixture")
}

fn frames(prices: &[&str]) -> Vec<HindsightFrame> {
    prices
        .iter()
        .enumerate()
        .map(|(index, price)| {
            let ns = (index as u64 + 1) * 1_000_000_000;
            let event_id = format!("event-{index}");
            HindsightFrame {
                market_ticker: "M".into(),
                market_day: "2026-08-12".into(),
                settlement_observation_start_ns: 100,
                settlement_observation_end_ns: 200,
                monotonic_ns: ns,
                normalized_event_id: event_id.clone(),
                market: market_at("M", d(price), &event_id, ns),
            }
        })
        .collect()
}

fn manifest(fees: QuadraticFeeModel) -> Phase5Manifest {
    Phase5Manifest {
        label_version: "labels-v1".into(),
        scale_version: "scales-v1".into(),
        persistence_version: "persistence-v1".into(),
        execution_tier_version: "tier-v1".into(),
        fee_assumption_version: "fees-v1".into(),
        dataset_sha256: "dataset-a".into(),
        scales: vec![
            ScaleRule {
                scale_id: "fine".into(),
                radius_frames: 1,
                min_prominence: d("0.02"),
                min_dwell_ns: 2_000_000_000,
            },
            ScaleRule {
                scale_id: "coarse".into(),
                radius_frames: 3,
                min_prominence: d("0.05"),
                min_dwell_ns: 6_000_000_000,
            },
        ],
        min_persistence_scales: 1,
        execution_tier: ExecutionTier::Quantity(Decimal::ONE),
        first_passage: FirstPassageRule {
            horizon_frames: 3,
            excursion: d("0.05"),
            pause_band: d("0.005"),
        },
        fee_model: fees,
    }
}

#[test]
fn hindsight_dependency_is_one_way_and_live_modules_cannot_import_it() {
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
        assert!(
            !source.contains("crate::hindsight"),
            "{path} imports hindsight"
        );
        assert!(!source.contains("hindsight::"), "{path} imports hindsight");
    }
    let hindsight = std::fs::read_to_string(format!("{root}/src/hindsight/mod.rs")).unwrap();
    assert!(!hindsight.contains("BotState"));
    assert!(!hindsight.contains("FeatureFrame"));
    assert!(!hindsight.contains("TargetController"));
    assert!(!hindsight.contains("ExecutionOwner"));
    assert!(!hindsight.contains("NormalizedEventKind"));
}

#[test]
fn multiscale_tree_preserves_nested_legs_stable_ids_and_terminal_censoring() {
    let path = frames(&[
        "0.30", "0.34", "0.40", "0.36", "0.43", "0.51", "0.70", "0.55", "0.60", "0.48", "0.36",
        "0.27", "0.33", "0.41", "0.46",
    ]);
    let config = manifest(no_fee_model());
    let first = build_extremum_tree(&path, &config).unwrap();
    let second = build_extremum_tree(&path, &config).unwrap();
    assert_eq!(first, second, "stable IDs must be deterministic");
    assert!(first.nodes.iter().any(|node| node.scale_id == "fine"));
    assert!(first.nodes.iter().any(|node| node.scale_id == "coarse"));
    assert!(first
        .legs
        .iter()
        .any(|leg| leg.scale_id == "fine" && leg.parent_leg_id.is_some()));
    assert!(first.legs.iter().any(|leg| leg.terminal_censored));
    assert!(first
        .nodes
        .iter()
        .all(|node| node.raw_cent_prominence >= d("0.02")));

    let noisy = frames(&[
        "0.30", "0.34", "0.40", "0.36", "0.43", "0.44", "0.43", "0.51", "0.70", "0.55", "0.60",
        "0.48", "0.36", "0.27", "0.33", "0.41",
    ]);
    let noisy_tree = build_extremum_tree(&noisy, &config).unwrap();
    assert!(!noisy_tree.nodes.iter().any(|node| node.point_index == 5));
}

#[test]
fn geometric_microleg_remains_labeled_when_friction_makes_it_oracle_ineligible() {
    let path = frames(&["0.40", "0.45", "0.43", "0.46", "0.41"]);
    let mut config = manifest(friction_fee_model());
    config.scales = vec![ScaleRule {
        scale_id: "micro".into(),
        radius_frames: 1,
        min_prominence: d("0.01"),
        min_dwell_ns: 2_000_000_000,
    }];
    let tree = build_extremum_tree(&path, &config).unwrap();
    let opportunities = label_economic_opportunities(&path, &tree, &config).unwrap();
    assert!(!tree.legs.is_empty(), "geometric leg must survive");
    assert!(opportunities
        .iter()
        .any(|opportunity| opportunity.executable && opportunity.net_value <= Decimal::ZERO));
    assert!(opportunities
        .iter()
        .filter(|opportunity| opportunity.net_value <= Decimal::ZERO)
        .all(|opportunity| !opportunity.oracle_eligible));
}

#[test]
fn direct_first_passage_labels_cover_turns_continuation_exhaustion_pause_false_pause_and_resumed_symmetrically(
) {
    let rule = FirstPassageRule {
        horizon_frames: 3,
        excursion: d("0.05"),
        pause_band: d("0.005"),
    };
    let fixtures = [
        vec!["0.30", "0.40", "0.50", "0.44", "0.56", "0.62"],
        vec!["0.30", "0.40", "0.50", "0.44", "0.37", "0.30"],
        vec!["0.30", "0.40", "0.50", "0.50", "0.60", "0.66"],
        vec!["0.50", "0.50", "0.50", "0.50"],
    ];
    let mut kinds = BTreeSet::new();
    for fixture in fixtures {
        let upward = label_direct_states(
            &frames(&fixture),
            &ExecutionTier::Quantity(Decimal::ONE),
            &rule,
        )
        .unwrap();
        for label in &upward {
            assert!(label.horizon_end_index > label.onset_index);
            assert!(label.horizon_end_monotonic_ns > label.onset_monotonic_ns);
            kinds.insert(label.kind);
        }
        let mirrored: Vec<_> = fixture
            .iter()
            .map(|price| (Decimal::ONE - d(price)).normalize().to_string())
            .collect();
        let mirrored_refs: Vec<_> = mirrored.iter().map(String::as_str).collect();
        for label in label_direct_states(
            &frames(&mirrored_refs),
            &ExecutionTier::Quantity(Decimal::ONE),
            &rule,
        )
        .unwrap()
        {
            kinds.insert(label.kind);
        }
    }
    for required in [
        DirectLabelKind::TurnUpOnset,
        DirectLabelKind::TurnDownOnset,
        DirectLabelKind::ContinuationUp,
        DirectLabelKind::ContinuationDown,
        DirectLabelKind::ExhaustionUp,
        DirectLabelKind::ExhaustionDown,
        DirectLabelKind::Pause,
        DirectLabelKind::FalsePauseUp,
        DirectLabelKind::FalsePauseDown,
        DirectLabelKind::ResumedUp,
        DirectLabelKind::ResumedDown,
    ] {
        assert!(kinds.contains(&required), "missing label {required:?}");
    }
}

fn action_cash(
    frame: &HindsightFrame,
    from: OracleState,
    to: OracleState,
    index: usize,
) -> Option<Decimal> {
    if from == to {
        return Some(Decimal::ZERO);
    }
    let mut cash = Decimal::ZERO;
    let mut paths = Vec::new();
    if from == OracleState::Yes {
        paths.push(ExecutablePath::YesSell);
    } else if from == OracleState::No {
        paths.push(ExecutablePath::NoSell);
    }
    if to == OracleState::Yes {
        paths.push(ExecutablePath::YesBuy);
    } else if to == OracleState::No {
        paths.push(ExecutablePath::NoBuy);
    }
    for (part, path) in paths.into_iter().enumerate() {
        let quote = frame
            .market
            .quote(path, ExecutionTier::Quantity(Decimal::ONE))
            .ok()?;
        if !quote.sufficient {
            return None;
        }
        let mut fee_book = FeeAccumulatorBook::default();
        for fill in quote.fills {
            cash += fee_book
                .apply_fill(
                    &no_fee_model(),
                    &format!("brute-{index}-{part}"),
                    path.action(),
                    fill.price,
                    fill.quantity,
                    LiquidityRole::Taker,
                )
                .ok()?
                .net_cash_change;
        }
    }
    Some(cash)
}

fn brute_force_oracle(path: &[HindsightFrame]) -> Decimal {
    fn recurse(
        frames: &[HindsightFrame],
        index: usize,
        state: OracleState,
        cash: Decimal,
        best: &mut Option<Decimal>,
    ) {
        if index == frames.len() {
            if state == OracleState::Flat {
                *best = Some(best.map(|value| value.max(cash)).unwrap_or(cash));
            }
            return;
        }
        for to in [OracleState::Flat, OracleState::Yes, OracleState::No] {
            if let Some(change) = action_cash(&frames[index], state, to, index) {
                recurse(frames, index + 1, to, cash + change, best);
            }
        }
    }
    let mut best = None;
    recurse(path, 0, OracleState::Flat, Decimal::ZERO, &mut best);
    best.unwrap()
}

#[test]
fn chronological_quantity_specific_oracle_matches_brute_force_and_rejects_identity_or_depth_failures(
) {
    let path = frames(&["0.30", "0.60", "0.35", "0.65"]);
    let config = manifest(no_fee_model());
    let oracle = executable_oracle(&path, &config, None).unwrap();
    assert_eq!(oracle.pnl, brute_force_oracle(&path));
    assert_eq!(oracle.state_path.first(), Some(&OracleState::Flat));
    assert_eq!(oracle.state_path.last(), Some(&OracleState::Flat));
    assert!(oracle
        .actions
        .windows(2)
        .all(|pair| pair[0].frame_index <= pair[1].frame_index));

    let mut mixed = path.clone();
    mixed[2].market_ticker = "OTHER".into();
    assert!(executable_oracle(&mixed, &config, None).is_err());

    let mut shallow_config = config.clone();
    shallow_config.execution_tier = ExecutionTier::Quantity(d("20"));
    let shallow = executable_oracle(&path, &shallow_config, None).unwrap();
    assert_eq!(shallow.pnl, Decimal::ZERO);
    assert!(shallow.actions.is_empty());
}

#[test]
fn evaluation_report_charges_every_required_phase0_metric_for_both_sides() {
    for side in [ContractSide::Yes, ContractSide::No] {
        let cycle = build_reference_cycle(side);
        let ledger = cycle
            .steps
            .iter()
            .find_map(|step| match step {
                ReferenceCycleStep::Ledger(entry) => Some(entry),
                _ => None,
            })
            .unwrap();
        let leg_id = cycle.completed_leg_id.to_string();
        let tree = ExtremumTree {
            manifest_sha256: "fixture".into(),
            nodes: Vec::new(),
            legs: vec![GeometricLeg {
                stable_id: leg_id.clone(),
                market_ticker: cycle.market_generation.clone(),
                scale_id: "fixture".into(),
                parent_leg_id: None,
                start_extremum_id: "start".into(),
                end_extremum_id: Some("end".into()),
                start_index: 0,
                end_index: 1,
                direction: LegDirection::Up,
                raw_cent_variation: (ledger.exit_price_dollars - ledger.entry_price_dollars).abs(),
                terminal_censored: false,
            }],
        };
        let opportunities = vec![EconomicOpportunity {
            geometric_leg_id: leg_id.clone(),
            entry_index: 0,
            exit_index: 1,
            side,
            quantity: ledger.quantity,
            gross_value: ledger.gross_pnl_dollars,
            fee_cost: ledger.fee_cost_dollars,
            net_value: ledger.net_realized_pnl_dollars,
            executable: true,
            oracle_eligible: true,
            reason: "Phase 0 exact cycle".into(),
        }];
        let oracle = OracleResult {
            quantity: ledger.quantity,
            pnl: ledger.net_realized_pnl_dollars,
            actions: Vec::new(),
            state_path: vec![OracleState::Flat],
        };
        let trace = StrategyTrace {
            realized_pnl: ledger.net_realized_pnl_dollars,
            marked_pnl: d("0.01"),
            matched_leg_ids: BTreeSet::from([leg_id]),
            false_turn_losses: vec![d("0.02")],
            decision_delays_ns: vec![10, 20],
            nonfills: 1,
            partials: 2,
            incomplete_flips: 3,
            slippage: d("0.04"),
            fees: ledger.fee_cost_dollars,
            queue_loss: d("0.05"),
            adverse_selection: d("0.06"),
            flat_time_ns: 40,
            churn: 5,
            same_side_reentries: 6,
            recovery_capture: d("0.07"),
        };
        let report = evaluate_strategy(&tree, &opportunities, &oracle, &trace);
        assert_eq!(report.realized_pnl, ledger.net_realized_pnl_dollars);
        assert_eq!(report.marked_pnl, d("0.01"));
        assert_eq!(report.geometric_variation, d("0.28"));
        assert_eq!(report.oracle_pnl, ledger.net_realized_pnl_dollars);
        assert_eq!(report.matched_capture, ledger.net_realized_pnl_dollars);
        assert_eq!(report.false_turn_loss, d("0.02"));
        assert_eq!(report.missed_opportunity, Decimal::ZERO);
        assert_eq!(report.delay_ns, 30);
        assert_eq!(report.nonfills, 1);
        assert_eq!(report.partials, 2);
        assert_eq!(report.incomplete_flips, 3);
        assert_eq!(report.slippage, d("0.04"));
        assert_eq!(report.fees, ledger.fee_cost_dollars);
        assert_eq!(report.queue_loss, d("0.05"));
        assert_eq!(report.adverse_selection, d("0.06"));
        assert_eq!(report.flat_time_ns, 40);
        assert_eq!(report.churn, 5);
        assert_eq!(report.same_side_reentries, 6);
        assert_eq!(report.recovery_capture, d("0.07"));
    }
}

#[test]
fn chronological_split_keeps_complete_days_and_overlapping_settlement_windows_together() {
    let markets = vec![
        market_partition("A", "2026-08-10", 0, 10, 100, 120),
        market_partition("B", "2026-08-10", 11, 20, 130, 140),
        market_partition("C", "2026-08-11", 21, 30, 115, 135),
        market_partition("D", "2026-08-12", 31, 40, 200, 210),
        market_partition("E", "2026-08-13", 41, 50, 220, 230),
        market_partition("F", "2026-08-14", 51, 60, 240, 250),
    ];
    let assignments = grouped_chronological_split(&markets).unwrap();
    let partition_by_market: BTreeMap<_, _> = assignments
        .iter()
        .flat_map(|assignment| {
            assignment
                .market_tickers
                .iter()
                .map(move |ticker| (ticker.clone(), assignment.partition))
        })
        .collect();
    assert_eq!(partition_by_market["A"], partition_by_market["B"]);
    assert_eq!(partition_by_market["A"], partition_by_market["C"]);
    assert_eq!(partition_by_market.len(), markets.len());
    assert!(assignments
        .windows(2)
        .all(|pair| partition_rank(pair[0].partition) <= partition_rank(pair[1].partition)));
    assert!(assignments
        .iter()
        .any(|item| item.partition == Partition::Train));
    assert!(assignments
        .iter()
        .any(|item| item.partition == Partition::Test));

    let fitted = vec![
        FittedArtifactBinding {
            artifact_id: "normalizer-train".into(),
            artifact_kind: "normalizer".into(),
            fitted_market_tickers: vec!["A".into(), "B".into(), "C".into()],
        },
        FittedArtifactBinding {
            artifact_id: "threshold-test".into(),
            artifact_kind: "threshold".into(),
            fitted_market_tickers: vec!["F".into()],
        },
    ];
    let audit = audit_grouped_split(&markets, &assignments, &fitted);
    assert!(audit.valid);
    assert!(audit.event_crossings.is_empty());
    assert!(audit.fitted_artifact_crossings.is_empty());
    assert!(audit.settlement_overlap_crossings.is_empty());

    let crossing = audit_grouped_split(
        &markets,
        &assignments,
        &[FittedArtifactBinding {
            artifact_id: "leaking-normalizer".into(),
            artifact_kind: "normalizer".into(),
            fitted_market_tickers: vec!["A".into(), "F".into()],
        }],
    );
    assert!(!crossing.valid);
    assert_eq!(
        crossing.fitted_artifact_crossings,
        vec!["leaking-normalizer"]
    );
}

fn market_partition(
    ticker: &str,
    day: &str,
    first: u64,
    last: u64,
    observation_start: u64,
    observation_end: u64,
) -> MarketPartitionInput {
    MarketPartitionInput {
        market_ticker: ticker.into(),
        market_day: day.into(),
        first_event_ns: first,
        last_event_ns: last,
        settlement_observation_start_ns: observation_start,
        settlement_observation_end_ns: observation_end,
    }
}

fn partition_rank(partition: Partition) -> u8 {
    match partition {
        Partition::Train => 0,
        Partition::Calibration => 1,
        Partition::Test => 2,
    }
}

#[test]
fn every_phase5_input_changes_the_immutable_artifact_hash() {
    let base = manifest(no_fee_model());
    let hash = base.artifact_sha256();
    let variants = [
        {
            let mut value = base.clone();
            value.label_version.push('2');
            value
        },
        {
            let mut value = base.clone();
            value.scale_version.push('2');
            value
        },
        {
            let mut value = base.clone();
            value.persistence_version.push('2');
            value
        },
        {
            let mut value = base.clone();
            value.execution_tier_version.push('2');
            value
        },
        {
            let mut value = base.clone();
            value.fee_assumption_version.push('2');
            value
        },
        {
            let mut value = base.clone();
            value.dataset_sha256.push('2');
            value
        },
        {
            let mut value = base.clone();
            value.scales[0].min_prominence += d("0.01");
            value
        },
        {
            let mut value = base.clone();
            value.min_persistence_scales += 1;
            value
        },
        {
            let mut value = base.clone();
            value.execution_tier = ExecutionTier::Quantity(d("2"));
            value
        },
        {
            let mut value = base.clone();
            value.fee_model.multiplier = d("0.5");
            value
        },
    ];
    assert!(variants
        .iter()
        .all(|variant| variant.artifact_sha256() != hash));
}

#[test]
fn raw_fixture_replay_is_checksum_identical_and_charges_missed_and_false_turns() {
    let path = frames(&[
        "0.30", "0.40", "0.55", "0.42", "0.60", "0.35", "0.62", "0.40", "0.30",
    ]);
    let config = manifest(no_fee_model());
    let tree = build_extremum_tree(&path, &config).unwrap();
    let opportunities = label_economic_opportunities(&path, &tree, &config).unwrap();
    assert!(
        opportunities
            .iter()
            .filter(|item| item.oracle_eligible)
            .count()
            >= 2
    );
    let first_match = opportunities
        .iter()
        .find(|item| item.oracle_eligible)
        .unwrap()
        .geometric_leg_id
        .clone();
    let fixture = RawReplayFixture {
        normalized_event_ids: path
            .iter()
            .map(|frame| frame.normalized_event_id.clone())
            .collect(),
        frames: path,
        target_trace: StrategyTrace {
            realized_pnl: d("0.10"),
            marked_pnl: d("0.12"),
            matched_leg_ids: BTreeSet::from([first_match]),
            false_turn_losses: vec![d("0.03")],
            decision_delays_ns: vec![5],
            nonfills: 1,
            partials: 1,
            incomplete_flips: 1,
            slippage: d("0.01"),
            fees: Decimal::ZERO,
            queue_loss: d("0.01"),
            adverse_selection: d("0.01"),
            flat_time_ns: 5,
            churn: 1,
            same_side_reentries: 1,
            recovery_capture: d("0.02"),
        },
        target_versions: vec![1, 2, 3],
        simulated_order_ids: vec!["o1".into(), "o2".into()],
        fill_ids: vec!["f1".into()],
        ledger_rows: vec!["buy".into(), "sell".into()],
    };
    let raw = vec![serde_json::to_vec(&fixture).unwrap()];
    let first = replay_raw_fixture(&raw, &config).unwrap();
    let second = replay_raw_fixture(&raw, &config).unwrap();
    if std::env::var_os("PHASE5_PRINT_EVIDENCE").is_some() {
        println!(
            "{}",
            serde_json::to_string_pretty(&first.checksums).unwrap()
        );
    }
    assert_eq!(first, second);
    assert!(first.report.missed_opportunity > Decimal::ZERO);
    assert!(first.report.false_turn_loss > Decimal::ZERO);
    for checksum in [
        &first.checksums.normalized_events,
        &first.checksums.state,
        &first.checksums.labels,
        &first.checksums.targets,
        &first.checksums.simulated_orders,
        &first.checksums.fills,
        &first.checksums.ledger,
        &first.checksums.report,
    ] {
        assert_eq!(checksum.len(), 64);
    }
}

#[allow(dead_code)]
fn assert_report_is_complete(report: &EvaluationReport) {
    let _ = (
        report.realized_pnl,
        report.marked_pnl,
        report.geometric_variation,
        report.oracle_pnl,
        report.matched_capture,
        report.false_turn_loss,
        report.missed_opportunity,
        report.delay_ns,
        report.nonfills,
        report.partials,
        report.incomplete_flips,
        report.slippage,
        report.fees,
        report.queue_loss,
        report.adverse_selection,
        report.flat_time_ns,
        report.churn,
        report.same_side_reentries,
        report.recovery_capture,
    );
}
