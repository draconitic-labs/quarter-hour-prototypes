use std::collections::BTreeMap;

use kalshi_runtime::FeeSchedule;
use strategies::production::btc_execution::Side;
use strategies::shared_economics::{
    CENT_PICOS, CatchUpQuantityTerms, ContractEquality, ContractRoundRule, ECONOMIC_EPSILON_PICOS,
    EconomicBookBand, EconomicTimeInForce, ExactFeeFill, ExactFillDistribution,
    ExactSettlementGeometry, FEE_QUANTUM_PICOS, GammaPosterior, PICOS_PER_DOLLAR,
    PROBABILITY_SCALE, SettleTerms, SettlementOutcome, SettlementSampleSlot, TradeAction,
    evaluate_catchup_candidate, evaluate_settle_candidate, executable_average_price_micros,
    fill_distribution_for_action, floor_legal_quantity_centis, normalized_hold_value_picos,
    quantity_grid, resolve_fee_fills, resolve_settlement_posting, select_best_candidate,
};

const ZERO_FEES: FeeSchedule = FeeSchedule {
    taker_rate_bps: 0,
    multiplier_micros: 1_000_000,
};

fn picos(decimal_millionths: i64) -> i128 {
    i128::from(decimal_millionths) * 1_000_000
}

fn deterministic(
    quantity_centis: i64,
    ask_micros: i64,
    tif: EconomicTimeInForce,
    probability_ppb: u64,
    entry_fee_picos: i128,
) -> ExactFillDistribution {
    ExactFillDistribution::deterministic(
        quantity_centis,
        ask_micros,
        tif,
        probability_ppb,
        entry_fee_picos,
    )
    .expect("valid deterministic fill fixture")
}

fn catchup_terms(
    future_bid_micros: i64,
    uncertainty_per_contract_micros: i64,
) -> CatchUpQuantityTerms {
    CatchUpQuantityTerms {
        future_bid_micros,
        uncertainty_per_contract_micros,
        future_exit_fee_picos: 0,
        additional_entry_fee_picos: 0,
        unseen_slippage_picos: 0,
        arrival_cost_picos: 0,
        margin_picos: 0,
    }
}

fn evaluated_catchup(
    id: &str,
    side: Side,
    fills: &ExactFillDistribution,
    terms: CatchUpQuantityTerms,
) -> strategies::shared_economics::ExactEconomicCandidate {
    evaluate_catchup_candidate(
        id,
        side,
        200_000_000,
        fills,
        &BTreeMap::from([(fills.requested_centis, terms)]),
        0,
        0,
    )
    .expect("valid CatchUp fixture")
}

#[test]
fn row12_fee_resolver_preserves_official_rounding_accumulator_and_rebate() {
    let repeated = |price_micros, quantity_micros, raw_trade_fee_picos| ExactFeeFill {
        price_micros,
        quantity_micros,
        action: TradeAction::Acquire,
        raw_trade_fee_picos: Some(raw_trade_fee_picos),
    };
    let subpenny = resolve_fee_fills(
        &[repeated(55_000, 1_000_000, picos(8_500)); 3],
        ZERO_FEES,
        0,
    )
    .expect("official subpenny fixture");
    assert_eq!(
        subpenny
            .iter()
            .map(|row| (
                row.trade_fee_picos,
                row.rounding_fee_picos,
                row.rebate_picos,
                row.net_fee_picos,
            ))
            .collect::<Vec<_>>(),
        vec![
            (picos(8_500), picos(6_500), 0, picos(15_000)),
            (picos(8_500), picos(6_500), CENT_PICOS, picos(5_000),),
            (picos(8_500), picos(6_500), 0, picos(15_000)),
        ]
    );

    let fractional =
        resolve_fee_fills(&[repeated(500_000, 300_000, picos(4_100)); 3], ZERO_FEES, 0)
            .expect("official fractional fixture");
    assert_eq!(
        fractional
            .iter()
            .map(|row| row.net_fee_picos)
            .collect::<Vec<_>>(),
        vec![CENT_PICOS, 0, CENT_PICOS]
    );

    let carried = resolve_fee_fills(&[repeated(10_000, 10_000, 0)], ZERO_FEES, picos(9_900))
        .expect("carried accumulator fixture");
    assert_eq!(
        (carried[0].rebate_picos, carried[0].net_fee_picos),
        (CENT_PICOS, -picos(100))
    );

    let combined = resolve_fee_fills(&[repeated(330_100, 30_000, picos(500)); 3], ZERO_FEES, 0)
        .expect("combined subpenny/fractional fixture");
    assert_eq!(
        combined
            .iter()
            .map(|row| row.net_fee_picos)
            .collect::<Vec<_>>(),
        vec![picos(10_097), picos(97), picos(97)]
    );

    let official = resolve_fee_fills(
        &[ExactFeeFill {
            price_micros: 500_000,
            quantity_micros: 1_000_000,
            action: TradeAction::Acquire,
            raw_trade_fee_picos: None,
        }],
        FeeSchedule::default(),
        0,
    )
    .expect("current official fee formula");
    assert_eq!(official[0].trade_fee_picos, picos(17_500));
    assert_eq!(official[0].trade_fee_picos % FEE_QUANTUM_PICOS, 0);
}

#[test]
fn row12_catchup_dollar_boundaries_and_uncertainty_scale_with_quantity() {
    let fill_q10 = deterministic(
        1_000,
        400_000,
        EconomicTimeInForce::Fok,
        PROBABILITY_SCALE,
        picos(40_000),
    );
    let with_costs = |future_bid_micros| CatchUpQuantityTerms {
        future_bid_micros,
        uncertainty_per_contract_micros: 5_000,
        future_exit_fee_picos: picos(40_000),
        additional_entry_fee_picos: 0,
        unseen_slippage_picos: picos(10_000),
        arrival_cost_picos: picos(10_000),
        margin_picos: 0,
    };
    let positive = evaluated_catchup("E1:.460", Side::Yes, &fill_q10, with_costs(460_000));
    let boundary_405 = evaluated_catchup("E1:.405", Side::Yes, &fill_q10, with_costs(405_000));
    let boundary_410 = evaluated_catchup("E1:.410", Side::Yes, &fill_q10, with_costs(410_000));
    assert_eq!(positive.expected.rounded_picos().unwrap(), picos(450_000));
    assert_eq!(
        boundary_405.expected.rounded_picos().unwrap(),
        -picos(100_000)
    );
    assert_eq!(
        boundary_410.expected.rounded_picos().unwrap(),
        -picos(50_000)
    );

    let no_uncertainty_q10 = evaluated_catchup(
        "E2:q10:base",
        Side::Yes,
        &deterministic(
            1_000,
            400_000,
            EconomicTimeInForce::Fok,
            PROBABILITY_SCALE,
            0,
        ),
        catchup_terms(460_000, 0),
    );
    let uncertainty_q10 = evaluated_catchup(
        "E2:q10:u",
        Side::Yes,
        &deterministic(
            1_000,
            400_000,
            EconomicTimeInForce::Fok,
            PROBABILITY_SCALE,
            0,
        ),
        catchup_terms(460_000, 5_000),
    );
    let no_uncertainty_q20 = evaluated_catchup(
        "E2:q20:base",
        Side::Yes,
        &deterministic(
            2_000,
            400_000,
            EconomicTimeInForce::Fok,
            PROBABILITY_SCALE,
            0,
        ),
        catchup_terms(460_000, 0),
    );
    let uncertainty_q20 = evaluated_catchup(
        "E2:q20:u",
        Side::Yes,
        &deterministic(
            2_000,
            400_000,
            EconomicTimeInForce::Fok,
            PROBABILITY_SCALE,
            0,
        ),
        catchup_terms(460_000, 5_000),
    );
    assert_eq!(
        no_uncertainty_q10.expected.rounded_picos().unwrap()
            - uncertainty_q10.expected.rounded_picos().unwrap(),
        picos(50_000)
    );
    assert_eq!(
        no_uncertainty_q20.expected.rounded_picos().unwrap()
            - uncertainty_q20.expected.rounded_picos().unwrap(),
        picos(100_000)
    );

    assert_eq!(select_best_candidate(&[boundary_405, boundary_410]), None);
    assert!(positive.expected.raw() > ECONOMIC_EPSILON_PICOS);
}

#[test]
fn row12_fill_aware_selector_chooses_tif_before_owning_quantity() {
    let fok = evaluated_catchup(
        "E10:FOK:q2",
        Side::Yes,
        &deterministic(
            200,
            400_000,
            EconomicTimeInForce::Fok,
            400_000_000,
            picos(50_000),
        ),
        catchup_terms(600_000, 0),
    );
    let ioc = evaluated_catchup(
        "E10:IOC:q1",
        Side::Yes,
        &deterministic(
            100,
            400_000,
            EconomicTimeInForce::Ioc,
            900_000_000,
            picos(50_000),
        ),
        catchup_terms(600_000, 0),
    );
    assert_eq!(fok.expected.rounded_picos().unwrap(), picos(140_000));
    assert_eq!(ioc.expected.rounded_picos().unwrap(), picos(135_000));
    assert_eq!(
        select_best_candidate(&[ioc.clone(), fok.clone()])
            .unwrap()
            .candidate_id,
        "E10:FOK:q2"
    );

    let weakened_fok = evaluated_catchup(
        "E10:FOK:q2:weakened",
        Side::Yes,
        &deterministic(
            200,
            400_000,
            EconomicTimeInForce::Fok,
            300_000_000,
            picos(50_000),
        ),
        catchup_terms(600_000, 0),
    );
    assert_eq!(
        weakened_fok.expected.rounded_picos().unwrap(),
        picos(105_000)
    );
    assert_eq!(
        select_best_candidate(&[weakened_fok, ioc])
            .unwrap()
            .candidate_id,
        "E10:IOC:q1"
    );
}

#[test]
fn row12_gamma_ioc_depth_convolution_preserves_zero_fractional_and_path_costs() {
    let half = GammaPosterior {
        alpha: 1,
        beta_ns: 1,
    };
    let two_bands = vec![
        EconomicBookBand::from_centis("a", 400_000, 100, half).unwrap(),
        EconomicBookBand::from_centis("b", 400_000, 100, half).unwrap(),
    ];
    let distribution = fill_distribution_for_action(
        &two_bands,
        200,
        1,
        EconomicTimeInForce::Ioc,
        TradeAction::Acquire,
        400_000,
        ZERO_FEES,
        0,
    )
    .expect("two-band exact convolution");
    assert_eq!(
        distribution
            .moments
            .iter()
            .map(|row| (row.filled_centis, row.probability_ppb))
            .collect::<Vec<_>>(),
        vec![(0, 250_000_000), (100, 500_000_000), (200, 250_000_000)]
    );

    let certain = GammaPosterior {
        alpha: 1,
        beta_ns: 1,
    };
    let fractional = vec![
        EconomicBookBand {
            band_id: "f1".to_owned(),
            price_micros: 400_000,
            quantity_micros: 6_000,
            depletion: certain,
        },
        EconomicBookBand {
            band_id: "f2".to_owned(),
            price_micros: 400_000,
            quantity_micros: 6_000,
            depletion: certain,
        },
        EconomicBookBand {
            band_id: "f3".to_owned(),
            price_micros: 400_000,
            quantity_micros: 8_000,
            depletion: certain,
        },
    ];
    let exact_fractional = fill_distribution_for_action(
        &fractional,
        2,
        0,
        EconomicTimeInForce::Ioc,
        TradeAction::Acquire,
        400_000,
        ZERO_FEES,
        0,
    )
    .expect("final-only quantity rounding");
    assert_eq!(
        exact_fractional
            .moments
            .iter()
            .map(|row| (row.filled_centis, row.probability_ppb))
            .collect::<Vec<_>>(),
        vec![(0, 0), (2, PROBABILITY_SCALE)]
    );
}

#[test]
fn row12_quantity_grid_depth_walk_and_caps_are_exact() {
    assert_eq!(quantity_grid(3_149_999).unwrap().len(), 314);
    assert_eq!(*quantity_grid(200_000_000).unwrap().last().unwrap(), 10_000);
    assert_eq!(floor_legal_quantity_centis(15_000).unwrap(), 1);

    let posterior = GammaPosterior {
        alpha: 1,
        beta_ns: 1,
    };
    let depth = vec![
        EconomicBookBand::from_centis("best", 500_000, 100, posterior).unwrap(),
        EconomicBookBand::from_centis("worse", 600_000, 200, posterior).unwrap(),
    ];
    assert_eq!(
        executable_average_price_micros(&depth, 200, TradeAction::Acquire).unwrap(),
        (550_000, 600_000)
    );
    assert!(executable_average_price_micros(&depth, 301, TradeAction::Acquire).is_err());

    let seventeen = (0..17)
        .map(|index| {
            EconomicBookBand::from_centis(format!("band-{index:02}"), 400_000 + index, 1, posterior)
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert!(
        fill_distribution_for_action(
            &seventeen,
            1,
            0,
            EconomicTimeInForce::Fok,
            TradeAction::Acquire,
            500_000,
            ZERO_FEES,
            0,
        )
        .is_err()
    );
}

#[test]
fn row12_settlement_payout_uncertainty_and_posting_are_independent() {
    let fill = deterministic(
        1_000,
        400_000,
        EconomicTimeInForce::Fok,
        PROBABILITY_SCALE,
        0,
    );
    let settle = |id: &str, payout_micros, probability_ppb, uncertainty_probability_ppb| {
        evaluate_settle_candidate(
            id,
            Side::Yes,
            60_000_000_000,
            &fill,
            &SettleTerms {
                payout_micros,
                uncertainty_probability_ppb,
                outcomes: vec![
                    SettlementOutcome {
                        value_micros: 0,
                        probability_ppb: PROBABILITY_SCALE - probability_ppb,
                    },
                    SettlementOutcome {
                        value_micros: payout_micros,
                        probability_ppb,
                    },
                ],
                additional_entry_fee_picos: 0,
                margin_picos_by_filled_centis: BTreeMap::new(),
            },
            0,
            0,
        )
        .expect("valid binary settlement fixture")
    };
    let catchup_positive =
        evaluated_catchup("E3:CATCHUP", Side::Yes, &fill, catchup_terms(460_000, 0));
    let settle_negative = settle("E3:SETTLE:negative", 1_000_000, 350_000_000, 0);
    assert!(catchup_positive.expected.is_strictly_positive());
    assert!(!settle_negative.expected.is_strictly_positive());
    assert_ne!(catchup_positive.candidate_id, settle_negative.candidate_id);

    let catchup_negative = evaluated_catchup(
        "E3:CATCHUP:negative",
        Side::Yes,
        &fill,
        catchup_terms(390_000, 0),
    );
    let settle_positive = settle("E3:SETTLE:positive", 1_000_000, 550_000_000, 0);
    assert!(!catchup_negative.expected.is_strictly_positive());
    assert!(settle_positive.expected.is_strictly_positive());

    let payout_two = settle("E3:SETTLE:R2", 2_000_000, 350_000_000, 0);
    assert_eq!(
        payout_two.expected.rounded_picos().unwrap(),
        picos(3_000_000)
    );
    let payout_two_uncertain = settle("E3:SETTLE:R2:u", 2_000_000, 350_000_000, 50_000_000);
    assert_eq!(
        payout_two.expected.rounded_picos().unwrap()
            - payout_two_uncertain.expected.rounded_picos().unwrap(),
        PICOS_PER_DOLLAR
    );

    let posting = resolve_settlement_posting(1_060, 597_000).unwrap();
    assert_eq!(posting.raw_payout_picos, picos(6_328_200));
    assert_eq!(posting.posted_payout_picos, picos(6_320_000));
    assert_eq!(posting.settlement_cost_picos, picos(8_200));
}

#[test]
fn row12_settlement_geometry_uses_only_official_slots_and_exact_rounding() {
    let opening = vec![100_000_000; 60];
    let mut closing = vec![
        SettlementSampleSlot {
            provisional_micros: None,
            official_micros: Some(100_000_000),
        };
        59
    ];
    closing.push(SettlementSampleSlot {
        provisional_micros: Some(500_000_000),
        official_micros: None,
    });
    let equal = ExactSettlementGeometry::new(
        &opening,
        closing.clone(),
        2,
        ContractEquality::YesOnEqual,
        ContractRoundRule::HalfEven,
    )
    .expect("YES-on-equal geometry");
    assert_eq!(equal.strike_micros(), 100_000_000);
    assert_eq!(equal.official_count(), 59);
    let lower = equal.remaining_boundary().unwrap();
    assert_eq!(lower.numerator_half_micros, 199_400_000);
    assert_eq!(lower.remaining_samples, 1);
    assert!(lower.inclusive);
    assert_eq!(
        lower.compare_sample_micros(99_700_000),
        std::cmp::Ordering::Equal
    );

    let strict = ExactSettlementGeometry::new(
        &opening,
        closing,
        2,
        ContractEquality::YesStrictlyAbove,
        ContractRoundRule::HalfEven,
    )
    .expect("strict geometry");
    let upper = strict.remaining_boundary().unwrap();
    assert_eq!(upper.numerator_half_micros, 200_600_000);
    assert!(!upper.inclusive);

    let complete_equal = ExactSettlementGeometry::new(
        &opening,
        [
            vec![
                SettlementSampleSlot {
                    provisional_micros: None,
                    official_micros: Some(100_000_000),
                };
                59
            ],
            vec![SettlementSampleSlot {
                provisional_micros: None,
                official_micros: Some(99_700_000),
            }],
        ]
        .concat(),
        2,
        ContractEquality::YesOnEqual,
        ContractRoundRule::HalfEven,
    )
    .unwrap();
    assert!(complete_equal.resolves_yes().unwrap());

    let complete_strict = ExactSettlementGeometry::new(
        &opening,
        [
            vec![
                SettlementSampleSlot {
                    provisional_micros: None,
                    official_micros: Some(100_000_000),
                };
                59
            ],
            vec![SettlementSampleSlot {
                provisional_micros: None,
                official_micros: Some(100_300_000),
            }],
        ]
        .concat(),
        2,
        ContractEquality::YesStrictlyAbove,
        ContractRoundRule::HalfEven,
    )
    .unwrap();
    assert!(!complete_strict.resolves_yes().unwrap());
}

#[test]
fn row12_hold_normalization_side_complement_and_cost_monotonicity_are_exact() {
    assert_eq!(
        normalized_hold_value_picos(500, 500_000, 540_000, 10_000, picos(30_000), picos(30_000),)
            .unwrap(),
        picos(150_000)
    );

    let yes_fill = deterministic(
        1_000,
        400_000,
        EconomicTimeInForce::Fok,
        PROBABILITY_SCALE,
        0,
    );
    let no_fill = deterministic(
        1_000,
        400_000,
        EconomicTimeInForce::Fok,
        PROBABILITY_SCALE,
        0,
    );
    let yes = evaluated_catchup(
        "E5:YES",
        Side::Yes,
        &yes_fill,
        catchup_terms(460_000, 5_000),
    );
    let no = evaluated_catchup("E5:NO", Side::No, &no_fill, catchup_terms(460_000, 5_000));
    assert_eq!(yes.expected, no.expected);
    assert_ne!(yes.side, no.side);

    let base = evaluated_catchup(
        "E6:base",
        Side::Yes,
        &yes_fill,
        catchup_terms(460_000, 5_000),
    );
    let costly = evaluated_catchup(
        "E6:costly",
        Side::Yes,
        &yes_fill,
        CatchUpQuantityTerms {
            unseen_slippage_picos: PICOS_PER_DOLLAR,
            ..catchup_terms(460_000, 5_000)
        },
    );
    assert!(base.expected.raw() > costly.expected.raw());
    assert_eq!(select_best_candidate(&[costly]), None);
}
