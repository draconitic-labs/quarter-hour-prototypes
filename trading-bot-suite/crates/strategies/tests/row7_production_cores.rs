#[cfg(any())]
use std::io::{BufRead, BufReader, BufWriter, Write};
#[cfg(any())]
use std::process::{Command, Stdio};

use strategies::production::{CausalCut, ComplexState, LATENCY_SCALES_SECONDS, binding};

fn cut(cut_ns: u64) -> CausalCut {
    CausalCut {
        generation: 1,
        cut_ns,
        mandatory_truth_valid: true,
        implementation_active: true,
    }
}

fn assert_close(actual: f64, expected: f64, tolerance: f64) {
    assert!(
        (actual - expected).abs() <= tolerance,
        "actual={actual:.17e} expected={expected:.17e} tolerance={tolerance:.3e}"
    );
}

fn assert_rust_binding(engine_id: &str) {
    let row = binding(engine_id).expect("frozen production binding");
    assert_eq!(row.engine_id, engine_id);
    assert_eq!(row.constitution_sha256.len(), 64);
    assert_eq!(row.qualification_sha256.len(), 64);
    assert_eq!(row.fixture_sha256.len(), 64);
    assert!(row.production_language.starts_with("Rust"));
}

#[cfg(any())]
fn latency_endpoints(
    scale_seconds: f64,
    cut_ns: u64,
) -> Vec<strategies::production::btc_latency::EndpointObservation> {
    [0.0_f64, 0.15, 0.35, 0.60, 0.85]
        .into_iter()
        .enumerate()
        .map(|(index, fraction)| {
            let offset_ns = (scale_seconds * fraction * 1e9).round() as u64;
            let event_ns = cut_ns - offset_ns;
            let time = -(offset_ns as f64) / 1e9;
            let value = 100.0 + 2.0 * time + 3.0 * time.powi(2) + 4.0 * time.powi(3);
            strategies::production::btc_latency::EndpointObservation {
                generation: 1,
                event_id: format!("latency-{scale_seconds:.3}-{index}"),
                sequence: index as u64 + 1,
                event_ns,
                admission_ns: event_ns,
                value,
            }
        })
        .collect()
}

#[test]
#[cfg(any())]
fn row7_btc_latency_rescue_core() {
    use strategies::production::btc_latency::{
        LatencyBankCore, LatencyBankPrimitives, LatencyScalePrimitives,
    };

    assert_rust_binding("btc-latency-rescue");
    let cut_ns = 2_000_000_000;
    let scales = std::array::from_fn(|index| LatencyScalePrimitives {
        scale_seconds: LATENCY_SCALES_SECONDS[index],
        endpoints: latency_endpoints(LATENCY_SCALES_SECONDS[index], cut_ns),
        source_innovations: Vec::new(),
        reference_innovations: Vec::new(),
        endpoint_age_seconds: 0.0,
        flow_mark: 0.0,
        flow_age_seconds: 0.0,
        flow_half_life_seconds: None,
        opposite_touch_replenishment: 1.0,
        signed_executed_flow: 0.0,
        response_completion: 0.5,
        sigma_clock: 0.0,
    });
    let input = LatencyBankPrimitives {
        cut: cut(cut_ns),
        scales,
        efficient_yes_log_odds: 0.0,
        yes_spread: 0.02,
        no_spread: 0.02,
        quantity: 1.0,
        book_version: 1,
        probability_version: 1,
        source_version: 1,
        reference_version: 1,
        book_admission_ns: cut_ns - 10,
        probability_admission_ns: cut_ns - 10,
    };
    let output = LatencyBankCore::default()
        .advance(&input)
        .expect("causal cubic bank");
    assert!(output.header.valid);
    assert_eq!(output.forecasts.len(), 24);
    assert_eq!(output.pending_count, 4);
    for diagnostic in output.scales {
        assert_close(diagnostic.jet.level, 100.0, 1e-8);
        assert_close(diagnostic.jet.velocity, 2.0, 1e-6);
        assert_close(diagnostic.jet.acceleration, 6.0, 1e-4);
        assert_close(diagnostic.jet.jerk, 24.0, 2e-2);
    }
}

#[test]
#[cfg(any())]
fn row7_btc_latency_retained_history_owner() {
    use strategies::production::CoreError;
    use strategies::production::btc_latency::{
        EndpointObservation, LatencyBankCore, LatencyBankPrimitives, LatencyScalePrimitives,
    };

    let make_bank = |cut_ns: u64, initial: bool| {
        let scales = std::array::from_fn(|index| LatencyScalePrimitives {
            scale_seconds: LATENCY_SCALES_SECONDS[index],
            endpoints: if initial {
                latency_endpoints(LATENCY_SCALES_SECONDS[index], cut_ns)
            } else {
                vec![EndpointObservation {
                    generation: 1,
                    event_id: format!("latency-next-{index}"),
                    sequence: 6,
                    event_ns: cut_ns,
                    admission_ns: cut_ns,
                    value: 100.002_003_004,
                }]
            },
            source_innovations: Vec::new(),
            reference_innovations: Vec::new(),
            endpoint_age_seconds: 0.0,
            flow_mark: 0.0,
            flow_age_seconds: 0.0,
            flow_half_life_seconds: None,
            opposite_touch_replenishment: 1.0,
            signed_executed_flow: 0.0,
            response_completion: 0.5,
            sigma_clock: 0.0,
        });
        LatencyBankPrimitives {
            cut: cut(cut_ns),
            scales,
            efficient_yes_log_odds: 0.0,
            yes_spread: 0.02,
            no_spread: 0.02,
            quantity: 1.0,
            book_version: if initial { 1 } else { 2 },
            probability_version: if initial { 1 } else { 2 },
            source_version: if initial { 1 } else { 2 },
            reference_version: if initial { 1 } else { 2 },
            book_admission_ns: cut_ns,
            probability_admission_ns: cut_ns,
        }
    };
    let mut core = LatencyBankCore::default();
    core.advance(&make_bank(2_000_000_000, true))
        .expect("initial retained endpoint bank");
    let next = core
        .advance(&make_bank(2_001_000_000, false))
        .expect("one new endpoint advances retained cubic bank");
    assert!(next.header.valid);
    assert_eq!(next.header.version, 2);

    let mut late = make_bank(2_002_000_000, false);
    late.scales[0].endpoints[0].event_id = "late-unseen-endpoint".into();
    late.scales[0].endpoints[0].admission_ns = 2_000_000_000;
    assert_eq!(core.advance(&late), Err(CoreError::InvalidCut));
}

#[test]
#[cfg(any())]
fn row7_btc_latency_parent_advancement_owner() {
    use strategies::production::CoreError;
    use strategies::production::btc_latency::{
        EndpointObservation, LatencyBankCore, LatencyBankPrimitives, LatencyScalePrimitives,
    };

    let bank = |cut_ns: u64, version: u64| {
        let scales = std::array::from_fn(|index| LatencyScalePrimitives {
            scale_seconds: LATENCY_SCALES_SECONDS[index],
            endpoints: if version == 1 {
                latency_endpoints(LATENCY_SCALES_SECONDS[index], cut_ns)
            } else {
                vec![EndpointObservation {
                    generation: 1,
                    event_id: format!("latency-parent-next-{index}"),
                    sequence: 6,
                    event_ns: cut_ns,
                    admission_ns: cut_ns,
                    value: 100.01,
                }]
            },
            source_innovations: Vec::new(),
            reference_innovations: Vec::new(),
            endpoint_age_seconds: 0.0,
            flow_mark: 0.0,
            flow_age_seconds: 0.0,
            flow_half_life_seconds: None,
            opposite_touch_replenishment: 1.0,
            signed_executed_flow: 0.0,
            response_completion: 0.5,
            sigma_clock: 0.0,
        });
        LatencyBankPrimitives {
            cut: cut(cut_ns),
            scales,
            efficient_yes_log_odds: 0.0,
            yes_spread: 0.02,
            no_spread: 0.02,
            quantity: 1.0,
            book_version: version,
            probability_version: version,
            source_version: version,
            reference_version: version,
            book_admission_ns: cut_ns,
            probability_admission_ns: cut_ns,
        }
    };

    let mut core = LatencyBankCore::default();
    core.advance(&bank(2_000_000_000, 1))
        .expect("initial four-parent latency cut");
    let mut stale = bank(2_001_000_000, 2);
    stale.book_version = 1;
    stale.probability_version = 1;
    stale.source_version = 1;
    stale.reference_version = 1;
    assert_eq!(core.advance(&stale), Err(CoreError::InvalidGeneration));

    let advanced = core
        .advance(&bank(2_001_000_000, 2))
        .expect("all latency parents advance strictly");
    assert_eq!(advanced.header.version, 2);
}

#[test]
fn row7_btc_incremental_state_core() {
    use strategies::production::btc_incremental::{
        BookPrimitive, Family, IncrementalCore, IncrementalPrimitives, ModuleId, SourcePrimitive,
        update_flow,
    };

    assert_rust_binding("btc-incremental-state");
    assert_close(
        update_flow(10.0, std::f64::consts::LN_2, 4.0, 1.0),
        9.0,
        1e-15,
    );
    let output = IncrementalCore::default()
        .advance(IncrementalPrimitives {
            cut: cut(1_000_000_000),
            sources: vec![SourcePrimitive {
                source_id: "constituent-a".into(),
                family: Family::Constituent,
                generation: 1,
                version: 1,
                admission_ns: 900_000_000,
                value: 10.0,
                reliability: 1.0,
                flow_marks: [0.0; 4],
                payload_digest: [1; 32],
            }],
            book: BookPrimitive {
                generation: 1,
                version: 1,
                admission_ns: 950_000_000,
                yes_mid: 0.5,
                executable_digest: [2; 32],
            },
            official_replacements: Vec::new(),
        })
        .expect("incremental owner transition");
    assert_close(output.benchmark, 10.0, 1e-15);
    assert_close(output.probability_yes, 0.5, 1e-15);
    assert!(output.dirty_modules.contains(&ModuleId::Execution));
    assert!(output.header.valid);
}

#[test]
fn row7_btc_incremental_book_binding_owner() {
    use strategies::production::CoreError;
    use strategies::production::btc_incremental::{
        BookPrimitive, Family, IncrementalCore, IncrementalPrimitives, SourcePrimitive,
    };

    let original_book = BookPrimitive {
        generation: 1,
        version: 1,
        admission_ns: 950_000_000,
        yes_mid: 0.5,
        executable_digest: [2; 32],
    };
    let mut core = IncrementalCore::default();
    core.advance(IncrementalPrimitives {
        cut: cut(1_000_000_000),
        sources: vec![SourcePrimitive {
            source_id: "constituent-a".into(),
            family: Family::Constituent,
            generation: 1,
            version: 1,
            admission_ns: 900_000_000,
            value: 10.0,
            reliability: 1.0,
            flow_marks: [0.0; 4],
            payload_digest: [1; 32],
        }],
        book: original_book.clone(),
        official_replacements: Vec::new(),
    })
    .expect("initial book binding");

    let replay = core
        .advance(IncrementalPrimitives {
            cut: cut(1_100_000_000),
            sources: Vec::new(),
            book: original_book.clone(),
            official_replacements: Vec::new(),
        })
        .expect("full-byte exact book replay");
    assert_eq!(replay.header.version, 2);

    let mut contradictory_book = original_book;
    contradictory_book.yes_mid = 0.51;
    assert_eq!(
        core.advance(IncrementalPrimitives {
            cut: cut(1_200_000_000),
            sources: Vec::new(),
            book: contradictory_book,
            official_replacements: Vec::new(),
        }),
        Err(CoreError::ConflictingReplay)
    );

    let after_rejection = core
        .advance(IncrementalPrimitives {
            cut: cut(1_200_000_000),
            sources: Vec::new(),
            book: BookPrimitive {
                generation: 1,
                version: 2,
                admission_ns: 1_150_000_000,
                yes_mid: 0.51,
                executable_digest: [3; 32],
            },
            official_replacements: Vec::new(),
        })
        .expect("transactional rejection preserves the prior owner cut");
    assert_eq!(after_rejection.header.version, 3);
}

#[test]
fn row7_btc_dual_clock_core() {
    use strategies::production::btc_dual_clock::{
        AffineClockMap, DriverJet, DualClockCore, DualClockPrimitives, KalshiObservation,
        SourceObservation,
    };

    assert_rust_binding("btc-dual-clock");
    let mut map = AffineClockMap::initialize(1_000.0, 5_000.0);
    let update = map.update(1_100.0, 5_100.0).expect("affine update");
    assert_close(map.c0, 1_000.0, 0.0);
    assert_close(map.offset, 5_000.0, 0.0);
    assert_close(map.drift, 1.0, 0.0);
    assert_close(update.mapped_before_update, 5_100.0, 0.0);
    assert!(!update.reset);

    let driver_jets = std::array::from_fn(|index| DriverJet {
        scale_seconds: LATENCY_SCALES_SECONDS[index],
        generation: 1,
        parent_version: 1,
        parent_admission_ns: 5_000_000_000,
        dx: 0.01,
        ddx: 0.0,
        dddx: 0.0,
        continuation_probability: 0.75,
        turn_probability: 0.25,
    });
    let output = DualClockCore::default()
        .advance(&DualClockPrimitives {
            cut: cut(6_000_000_000),
            observations: vec![SourceObservation {
                source_id: "venue-a".into(),
                message_type: "ticker".into(),
                connection_generation: 1,
                event_id: "clock-event-1".into(),
                sequence: 1,
                contract_generation: 1,
                source_event_seconds: 1.0,
                source_publication_seconds: Some(1.01),
                local_receive_ns: 5_000_000_000,
                local_admission_ns: 5_100_000_000,
                fair_probability: 0.60,
                reliability: 1.0,
                optional_half_life_seconds: None,
                payload_digest: [3; 32],
            }],
            driver_jets,
            kalshi: KalshiObservation {
                generation: 1,
                version: 1,
                admission_ns: 5_200_000_000,
                yes_mid: 0.55,
            },
            decision_to_send_seconds: vec![("send-1".into(), 0.01)],
            send_to_ack_seconds: vec![("ack-1".into(), 0.02)],
        })
        .expect("dual-clock owner transition");
    assert!(output.header.valid);
    assert_close(output.fair_log_odds, (0.6_f64 / 0.4).ln(), 1e-12);
    assert!(output.fast.probability_yes.is_finite());
    assert!(output.slow.probability_yes.is_finite());
}

#[test]
fn row7_btc_dual_clock_parent_binding_owner() {
    use strategies::production::CoreError;
    use strategies::production::btc_dual_clock::{
        DriverJet, DualClockCore, DualClockPrimitives, KalshiObservation, SourceObservation,
    };

    let driver_jets = std::array::from_fn(|index| DriverJet {
        scale_seconds: LATENCY_SCALES_SECONDS[index],
        generation: 1,
        parent_version: 1,
        parent_admission_ns: 900_000_000,
        dx: 0.01,
        ddx: 0.0,
        dddx: 0.0,
        continuation_probability: 0.75,
        turn_probability: 0.25,
    });
    let initial = DualClockPrimitives {
        cut: cut(1_000_000_000),
        observations: vec![SourceObservation {
            source_id: "venue-a".into(),
            message_type: "ticker".into(),
            connection_generation: 1,
            event_id: "clock-parent-event-1".into(),
            sequence: 1,
            contract_generation: 1,
            source_event_seconds: 0.5,
            source_publication_seconds: Some(0.51),
            local_receive_ns: 800_000_000,
            local_admission_ns: 850_000_000,
            fair_probability: 0.60,
            reliability: 1.0,
            optional_half_life_seconds: None,
            payload_digest: [31; 32],
        }],
        driver_jets,
        kalshi: KalshiObservation {
            generation: 1,
            version: 1,
            admission_ns: 950_000_000,
            yes_mid: 0.55,
        },
        decision_to_send_seconds: Vec::new(),
        send_to_ack_seconds: Vec::new(),
    };
    let mut core = DualClockCore::default();
    core.advance(&initial).expect("initial parent bindings");

    let mut exact_replay = initial.clone();
    exact_replay.cut = cut(1_100_000_000);
    exact_replay.observations.clear();
    core.advance(&exact_replay)
        .expect("exact retained parent replay");

    let mut kalshi_conflict = exact_replay.clone();
    kalshi_conflict.cut = cut(1_200_000_000);
    kalshi_conflict.kalshi.yes_mid = 0.56;
    assert_eq!(
        core.advance(&kalshi_conflict),
        Err(CoreError::ConflictingReplay)
    );

    let mut driver_conflict = exact_replay.clone();
    driver_conflict.cut = cut(1_200_000_000);
    driver_conflict.driver_jets[0].dx = 0.02;
    assert_eq!(
        core.advance(&driver_conflict),
        Err(CoreError::ConflictingReplay)
    );

    let mut late_version = exact_replay;
    late_version.cut = cut(1_200_000_000);
    late_version.driver_jets[0].parent_version = 2;
    late_version.driver_jets[0].parent_admission_ns = 1_000_000_000;
    assert_eq!(core.advance(&late_version), Err(CoreError::InvalidCut));
}

fn execution_book(
    version: u64,
    admission_ns: u64,
) -> strategies::production::btc_execution::ExecutionBookPrimitive {
    use strategies::production::btc_execution::{ExecutionBookPrimitive, FillMoment, PriceBand};

    let band = |id: &str| PriceBand {
        band_id: format!("{id}-{version}"),
        price_micros: 500_000,
        quantity_centis: 100,
    };
    let moments = vec![FillMoment {
        filled_centis: 100,
        probability_millionths: 1_000_000,
        conditional_price_micros: 500_000,
        conditional_fee_micros: 0,
    }];
    ExecutionBookPrimitive {
        version,
        event_id: format!("book-{version}"),
        market_ticker: "BTC-TEST".into(),
        rule_digest: [7; 32],
        operator_limit_digest: [8; 32],
        admission_ns,
        yes_asks: vec![band("yes-ask")],
        yes_bids: vec![band("yes-bid")],
        no_asks: vec![band("no-ask")],
        no_bids: vec![band("no-bid")],
        fok_fill_moments: moments.clone(),
        ioc_fill_moments: moments,
        unseen_slippage_per_contract_micros: 0,
        arrival_cost_per_contract_micros: 0,
        cancel_remainder_per_contract_micros: 0,
        send_to_ack_q90_ns: 0,
        tif_timeout_ns: 0,
    }
}

fn replacement_target(
    version: u64,
    admission_ns: u64,
) -> strategies::production::btc_execution::UpstreamTargetPrimitive {
    use strategies::production::btc_execution::{
        LifecycleIdentity, Side, UpstreamCandidate, UpstreamTargetPrimitive,
    };

    UpstreamTargetPrimitive {
        target_id: format!("target-{version}"),
        forecast_revision: 1,
        book_version: version,
        slot_revision: 1_000_000 + version,
        forecast_event_id: format!("forecast-{version}"),
        book_event_id: format!("book-{version}"),
        market_ticker: "BTC-TEST".into(),
        rule_digest: [7; 32],
        operator_limit_digest: [8; 32],
        admission_ns,
        candidate: UpstreamCandidate {
            candidate_id: format!("candidate-{version}"),
            lifecycle: LifecycleIdentity {
                engine_id: "replacement-engine".into(),
                generation: 1,
                lifecycle_id: "replacement-no".into(),
                side: Side::No,
                birth_ns: 100_000_000,
                horizon_ns: 10_000_000_000,
                expiry_ns: 10_100_000_000,
                geometry_digest: [7; 32],
            },
            desired_exposure_centis: -100,
            probability: 0.75,
            uncertainty_per_contract_micros: 0,
            economic_margin_per_contract_micros: 0,
        },
    }
}

#[test]
fn row7_btc_execution_owner_core() {
    use strategies::production::btc_execution::{
        AccountSnapshotPrimitive, ActionKind, BtcExecutionCore, ExecutionPrimitives,
        LifecycleIdentity, OrderRole, PrivateEventKind, PrivateEventPrimitive, Side,
        effective_exposure,
    };

    assert_rust_binding("btc-execution-owner");
    assert_eq!(effective_exposure(100, &[], None).expect("exposure"), 100);
    let old_lifecycle = LifecycleIdentity {
        engine_id: "old-engine".into(),
        generation: 1,
        lifecycle_id: "old-yes".into(),
        side: Side::Yes,
        birth_ns: 0,
        horizon_ns: 10_000_000_000,
        expiry_ns: 10_000_000_000,
        geometry_digest: [7; 32],
    };
    let mut core = BtcExecutionCore::default();
    let first = core
        .advance(&ExecutionPrimitives {
            cut: cut(1_000_000_000),
            account_id: "account".into(),
            subaccount_id: "subaccount".into(),
            target: Some(replacement_target(1, 900_000_000)),
            book: execution_book(1, 800_000_000),
            snapshot: Some(AccountSnapshotPrimitive {
                snapshot_id: "snapshot-1".into(),
                account_id: "account".into(),
                subaccount_id: "subaccount".into(),
                generation: 1,
                admission_ns: 950_000_000,
                complete: true,
                exposure_centis: 100,
                cumulative_cash_micros: 0,
                cumulative_fees_micros: 0,
                lifecycle: Some(old_lifecycle),
                open_orders: Vec::new(),
            }),
            private_events: Vec::new(),
            measured_reconciliation_cost_micros: 0,
            measured_reconciliation_q90_ns: 0,
            mandatory_private_valid: true,
            private_overflow: false,
        })
        .expect("replacement liquidation decision");
    assert_eq!(first.selected.kind, ActionKind::Submit);
    assert_eq!(first.selected.role, Some(OrderRole::Reduce));
    assert_eq!(first.selected.side, Some(Side::Yes));
    let pending = first.pending.expect("bound reduction intent");

    let second = core
        .advance(&ExecutionPrimitives {
            cut: cut(2_200_000_000),
            account_id: "account".into(),
            subaccount_id: "subaccount".into(),
            target: Some(replacement_target(2, 2_000_000_000)),
            book: execution_book(2, 2_000_000_000),
            snapshot: None,
            private_events: vec![PrivateEventPrimitive {
                event_id: "fill-reduce-1".into(),
                contract_generation: 1,
                account_id: "account".into(),
                subaccount_id: "subaccount".into(),
                connection_generation: 1,
                sequence: 1,
                kind: PrivateEventKind::Fill,
                intent_id: pending.intent_id.clone(),
                order_id: pending.order_id.clone(),
                client_id: pending.client_id.clone(),
                side: pending.side,
                role: pending.role,
                requested_centis: 100,
                filled_centis: 100,
                remaining_centis: 0,
                fill_price_micros: 500_000,
                signed_fee_micros: 0,
                authoritative_exposure_centis: 0,
                cumulative_cash_micros: 500_000,
                cumulative_fees_micros: 0,
                reconciliation_generation: 1,
                truth_complete: true,
                ambiguous: false,
                acknowledgement_ns: 2_050_000_000,
                admission_ns: 2_100_000_000,
            }],
            measured_reconciliation_cost_micros: 0,
            measured_reconciliation_q90_ns: 0,
            mandatory_private_valid: true,
            private_overflow: false,
        })
        .expect("private Flat acknowledgement");
    assert_eq!(second.actual_exposure_centis, 0);
    assert_eq!(second.selected.kind, ActionKind::Wait);
    assert!(second.pending.is_none());

    let third = core
        .advance(&ExecutionPrimitives {
            cut: cut(3_200_000_000),
            account_id: "account".into(),
            subaccount_id: "subaccount".into(),
            target: Some(replacement_target(3, 3_000_000_000)),
            book: execution_book(3, 3_000_000_000),
            snapshot: None,
            private_events: Vec::new(),
            measured_reconciliation_cost_micros: 0,
            measured_reconciliation_q90_ns: 0,
            mandatory_private_valid: true,
            private_overflow: false,
        })
        .expect("newer reread permits replacement acquisition");
    assert_eq!(third.selected.kind, ActionKind::Submit);
    assert_eq!(third.selected.role, Some(OrderRole::Acquire));
    assert_eq!(third.selected.side, Some(Side::No));
}

#[test]
fn row7_btc_execution_target_binding_owner() {
    use strategies::production::CoreError;
    use strategies::production::btc_execution::{BtcExecutionCore, ExecutionPrimitives};

    let primitives =
        |cut_ns: u64, target: strategies::production::btc_execution::UpstreamTargetPrimitive| {
            ExecutionPrimitives {
                cut: cut(cut_ns),
                account_id: "account".into(),
                subaccount_id: "subaccount".into(),
                target: Some(target),
                book: execution_book(1, 800_000_000),
                snapshot: None,
                private_events: Vec::new(),
                measured_reconciliation_cost_micros: 0,
                measured_reconciliation_q90_ns: 0,
                mandatory_private_valid: true,
                private_overflow: false,
            }
        };

    let target = replacement_target(1, 900_000_000);
    let mut core = BtcExecutionCore::default();
    core.advance(&primitives(1_000_000_000, target.clone()))
        .expect("initial target slot binding");
    core.advance(&primitives(1_100_000_000, target.clone()))
        .expect("exact target slot replay");

    let mut contradictory = target;
    contradictory.candidate.probability = 0.74;
    assert_eq!(
        core.advance(&primitives(1_200_000_000, contradictory)),
        Err(CoreError::ConflictingReplay)
    );
}

#[test]
fn row7_btc_family_fusion_core() {
    use strategies::production::btc_family_fusion::{
        BasisKind, Family, FamilyFusionCore, FusionPrimitives, SourceEvent, SourceView,
        project_capped_simplex, robust_family_location,
    };

    assert_rust_binding("btc-family-fusion");
    let views = vec![
        SourceView {
            source_id: "a".into(),
            value: 0.001,
            sigma: 0.001,
            reliability: 1.0,
        },
        SourceView {
            source_id: "b".into(),
            value: 0.0012,
            sigma: 0.001,
            reliability: 1.0,
        },
        SourceView {
            source_id: "c".into(),
            value: 0.020,
            sigma: 0.001,
            reliability: 1.0,
        },
    ];
    let (location, _, _) = robust_family_location(&views).expect("robust family location");
    assert_close(location, 0.001_849_999_999_996_141_2, 1e-12);
    let projected = project_capped_simplex(&[0.70, 0.10, 0.10, 0.10], &[0.35, 1.0, 1.0, 1.0])
        .expect("capped simplex");
    for (actual, expected) in projected.iter().zip([
        0.35,
        0.216_666_666_666_666_7,
        0.216_666_666_666_666_7,
        0.216_666_666_666_666_7,
    ]) {
        assert_close(*actual, expected, 1e-12);
    }
    let output = FamilyFusionCore::default()
        .advance(FusionPrimitives {
            cut: cut(1_000_000_000),
            source_events: vec![SourceEvent {
                source_id: "source-a".into(),
                event_id: "fusion-event-1".into(),
                logical_event_id: "logical-1".into(),
                family: Family::Constituent,
                logical_publisher: "publisher-a".into(),
                relay_cluster: String::new(),
                generation: 1,
                sequence: 1,
                admission_ns: 900_000_000,
                innovation: 0.01,
                base_reliability: 1.0,
                optional_half_life_seconds: None,
                basis_kind: BasisKind::None,
                payload_digest: [4; 32],
            }],
            geometry_probability_yes: 0.55,
            geometry_admission_ns: 900_000_000,
            kalshi_mid_yes: 0.50,
            kalshi_admission_ns: 950_000_000,
        })
        .expect("family fusion owner transition");
    assert!(output.header.valid);
    assert_close(output.families[0].innovation, 0.01, 1e-12);
    assert_close(output.families[0].weight, 0.45, 1e-12);
    assert_close(output.baseline_weight, 0.55, 1e-12);
}

#[test]
fn row7_btc_family_fusion_reliability_owner() {
    use strategies::production::btc_family_fusion::{
        BasisKind, Family, FamilyFusionCore, FusionPrimitives, OfficialReliabilityMark, SourceEvent,
    };

    let mut core = FamilyFusionCore::default();
    let initial = core
        .advance(FusionPrimitives {
            cut: cut(1_000_000_000),
            source_events: vec![SourceEvent {
                source_id: "recovering-source".into(),
                event_id: "reliability-source-1".into(),
                logical_event_id: "reliability-logical-1".into(),
                family: Family::Constituent,
                logical_publisher: "publisher".into(),
                relay_cluster: String::new(),
                generation: 1,
                sequence: 1,
                admission_ns: 900_000_000,
                innovation: 0.02,
                base_reliability: 0.20,
                optional_half_life_seconds: None,
                basis_kind: BasisKind::None,
                payload_digest: [41; 32],
            }],
            geometry_probability_yes: 0.55,
            geometry_admission_ns: 900_000_000,
            kalshi_mid_yes: 0.50,
            kalshi_admission_ns: 950_000_000,
        })
        .expect("emit owner reliability forecast");
    assert_eq!(initial.emitted_reliability_forecasts.len(), 1);
    assert_eq!(initial.pending_reliability_forecasts, 1);
    assert_close(initial.families[0].reliability, 0.20, 1e-15);
    let forecast = initial.emitted_reliability_forecasts[0].clone();
    let mark = OfficialReliabilityMark {
        event_id: "official-mark-1".into(),
        forecast_id: forecast.forecast_id.clone(),
        source_id: forecast.source_id.clone(),
        generation: 1,
        event_ns: 2_100_000_000,
        admission_ns: 2_150_000_000,
        realized_innovation: forecast.predicted_innovation,
        payload_digest: [42; 32],
    };
    let matured = core
        .advance_with_marks(
            FusionPrimitives {
                cut: cut(2_200_000_000),
                source_events: Vec::new(),
                geometry_probability_yes: 0.55,
                geometry_admission_ns: 2_000_000_000,
                kalshi_mid_yes: 0.50,
                kalshi_admission_ns: 2_000_000_000,
            },
            std::slice::from_ref(&mark),
        )
        .expect("mature bound official mark");
    assert!(matured.families[0].reliability > 0.20);
    assert_eq!(matured.pending_reliability_forecasts, 0);
    assert_eq!(matured.consumed_reliability_forecasts, 1);

    let replay = core
        .advance_with_marks(
            FusionPrimitives {
                cut: cut(2_300_000_000),
                source_events: Vec::new(),
                geometry_probability_yes: 0.55,
                geometry_admission_ns: 2_250_000_000,
                kalshi_mid_yes: 0.50,
                kalshi_admission_ns: 2_250_000_000,
            },
            &[mark],
        )
        .expect("exact official mark replay is idempotent");
    assert_eq!(replay.pending_reliability_forecasts, 0);
    assert_eq!(replay.consumed_reliability_forecasts, 1);
}

#[test]
fn row7_btc_family_fusion_relay_ttl_owner() {
    use strategies::production::btc_family_fusion::{
        BasisKind, Family, FamilyFusionCore, FusionPrimitives, SourceEvent,
    };

    let primitives =
        |cut_ns: u64, sequence: u64, admission_ns: u64, event_id: &str, innovation: f64| {
            FusionPrimitives {
                cut: cut(cut_ns),
                source_events: vec![SourceEvent {
                    source_id: "relay-a".into(),
                    event_id: event_id.into(),
                    logical_event_id: "reused-logical-key".into(),
                    family: Family::Constituent,
                    logical_publisher: "publisher-a".into(),
                    relay_cluster: "relay-cluster".into(),
                    generation: 1,
                    sequence,
                    admission_ns,
                    innovation,
                    base_reliability: 1.0,
                    optional_half_life_seconds: None,
                    basis_kind: BasisKind::None,
                    payload_digest: [sequence as u8; 32],
                }],
                geometry_probability_yes: 0.55,
                geometry_admission_ns: cut_ns,
                kalshi_mid_yes: 0.50,
                kalshi_admission_ns: cut_ns,
            }
        };

    let mut core = FamilyFusionCore::default();
    let initial = core
        .advance(primitives(
            1_000_000_000,
            1,
            900_000_000,
            "relay-event-1",
            0.01,
        ))
        .expect("first logical relay owner");
    assert_close(initial.families[0].innovation, 0.01, 1e-12);

    let deduplicated = core
        .advance(primitives(
            2_000_000_000,
            2,
            1_500_000_000,
            "relay-event-2",
            0.02,
        ))
        .expect("logical key remains deduplicated inside its TTL");
    assert_close(deduplicated.families[0].innovation, 0.01, 1e-12);

    let expired = core
        .advance(primitives(
            12_000_000_000,
            3,
            11_500_000_000,
            "relay-event-3",
            0.03,
        ))
        .expect("expired logical key can bind a fresh relay event");
    assert_close(expired.families[0].innovation, 0.03, 1e-12);
}

fn contract_geometry() -> strategies::production::btc_odds::ContractGeometry {
    use strategies::production::btc_odds::{ContractGeometry, EqualityRule, RoundRule};

    ContractGeometry {
        version: 1,
        rule_digest: [5; 32],
        opening_official_units: [100; 60],
        published_strike_units: 100,
        decimals: 0,
        round_rule: RoundRule::HalfUp,
        equality_rule: EqualityRule::YesOnEqual,
        closing_schedule_ns: std::array::from_fn(|index| 2_000_000_000 + index as u64 * 1_000_000),
        settlement_ns: 4_000_000_000,
        admission_ns: 800_000_000,
    }
}

fn odds_book() -> strategies::production::btc_odds::OddsBook {
    strategies::production::btc_odds::OddsBook {
        version: 1,
        yes_bid: 0.49,
        yes_ask: 0.51,
        no_bid: 0.49,
        no_ask: 0.51,
        quantity: 1.0,
        admission_ns: 900_000_000,
    }
}

#[test]
fn row7_btc_odds_catchup_core() {
    use strategies::production::btc_odds::{
        BtcOddsCore, OddsPrimitives, ReferenceEvent, exact_boundary, wins_exact,
    };

    assert_rust_binding("btc-odds-catchup");
    let geometry = contract_geometry();
    let (threshold, inclusive) = exact_boundary(&geometry).expect("exact contract boundary");
    assert_eq!(threshold, 11_940);
    assert!(inclusive);
    assert!(wins_exact(6_000, threshold, inclusive));
    let output = BtcOddsCore::default()
        .advance(&OddsPrimitives {
            cut: cut(1_000_000_000),
            reference_events: vec![ReferenceEvent {
                source_id: "official".into(),
                connection_generation: 1,
                sequence: 1,
                event_id: "odds-reference-1".into(),
                payload_id: "odds-payload-1".into(),
                source_event_ns: 500_000_000,
                publication_ns: Some(550_000_000),
                receive_ns: 600_000_000,
                retrieval_ns: 700_000_000,
                admission_ns: 750_000_000,
                price: 100.0,
                official_anchor: true,
                snapshot: true,
                gap: false,
            }],
            closing_events: Vec::new(),
            geometry,
            book: odds_book(),
            mandatory_private_valid: true,
            private_overflow: false,
        })
        .expect("odds owner transition");
    assert!(output.header.valid);
    assert!(output.reference.initialized);
    assert!(output.settlement.valid);
    assert_eq!(output.catchup.len(), 2);
    assert_eq!(output.pending_response_records, 2);
}

#[test]
fn row7_btc_reference_dislocation_core() {
    use strategies::production::btc_reference::{
        BtcReferenceCore, DislocationPrimitives, ReferenceObservation,
    };

    assert_rust_binding("btc-reference-dislocation");
    let output = BtcReferenceCore::default()
        .advance(&DislocationPrimitives {
            cut: cut(1_000_000_000),
            observations: vec![ReferenceObservation {
                source_id: "official".into(),
                family_id: "official".into(),
                connection_generation: 1,
                sequence: 1,
                event_id: "reference-event-1".into(),
                payload_id: "reference-payload-1".into(),
                event_ns: 500_000_000,
                receive_ns: 600_000_000,
                admission_ns: 750_000_000,
                price: 100.0,
                observation_variance: 1e-8,
                official_anchor: true,
                reported_variance: 1e-8,
                reconstruction_variance: 1e-8,
                snapshot: true,
                gap: false,
            }],
            closing_events: Vec::new(),
            geometry: contract_geometry(),
            book: odds_book(),
            mandatory_reference_valid: true,
            mandatory_private_valid: true,
        })
        .expect("reference dislocation owner transition");
    assert!(output.header.valid);
    assert_close(output.mixture_x, 100.0_f64.ln(), 1e-12);
    assert!(output.settlement.valid);
    assert_eq!(output.catchup.len(), 3);
    assert_eq!(output.pending_response_records, 3);
}

#[test]
fn row7_btc_odds_reference_parent_causality_owners() {
    use strategies::production::CoreError;
    use strategies::production::btc_odds::{BtcOddsCore, OddsPrimitives, ReferenceEvent};
    use strategies::production::btc_reference::{
        BtcReferenceCore, DislocationPrimitives, ReferenceObservation,
    };

    let mut odds = BtcOddsCore::default();
    odds.advance(&OddsPrimitives {
        cut: cut(1_000_000_000),
        reference_events: vec![ReferenceEvent {
            source_id: "official".into(),
            connection_generation: 1,
            sequence: 1,
            event_id: "odds-parent-reference-1".into(),
            payload_id: "odds-parent-payload-1".into(),
            source_event_ns: 500_000_000,
            publication_ns: Some(550_000_000),
            receive_ns: 600_000_000,
            retrieval_ns: 700_000_000,
            admission_ns: 750_000_000,
            price: 100.0,
            official_anchor: true,
            snapshot: true,
            gap: false,
        }],
        closing_events: Vec::new(),
        geometry: contract_geometry(),
        book: odds_book(),
        mandatory_private_valid: true,
        private_overflow: false,
    })
    .expect("initial odds parent bindings");
    let mut late_odds_book = odds_book();
    late_odds_book.version = 2;
    assert_eq!(
        odds.advance(&OddsPrimitives {
            cut: cut(1_100_000_000),
            reference_events: Vec::new(),
            closing_events: Vec::new(),
            geometry: contract_geometry(),
            book: late_odds_book,
            mandatory_private_valid: true,
            private_overflow: false,
        }),
        Err(CoreError::InvalidCut)
    );

    let mut reference = BtcReferenceCore::default();
    reference
        .advance(&DislocationPrimitives {
            cut: cut(1_000_000_000),
            observations: vec![ReferenceObservation {
                source_id: "official".into(),
                family_id: "official".into(),
                connection_generation: 1,
                sequence: 1,
                event_id: "reference-parent-event-1".into(),
                payload_id: "reference-parent-payload-1".into(),
                event_ns: 500_000_000,
                receive_ns: 600_000_000,
                admission_ns: 750_000_000,
                price: 100.0,
                observation_variance: 1e-8,
                official_anchor: true,
                reported_variance: 1e-8,
                reconstruction_variance: 1e-8,
                snapshot: true,
                gap: false,
            }],
            closing_events: Vec::new(),
            geometry: contract_geometry(),
            book: odds_book(),
            mandatory_reference_valid: true,
            mandatory_private_valid: true,
        })
        .expect("initial reference parent bindings");
    let mut late_reference_book = odds_book();
    late_reference_book.version = 2;
    assert_eq!(
        reference.advance(&DislocationPrimitives {
            cut: cut(1_100_000_000),
            observations: Vec::new(),
            closing_events: Vec::new(),
            geometry: contract_geometry(),
            book: late_reference_book,
            mandatory_reference_valid: true,
            mandatory_private_valid: true,
        }),
        Err(CoreError::InvalidCut)
    );
}

#[test]
fn row7_doge_lean_core() {
    use strategies::production::doge_lean::{
        DogeLeanCore, ExecutableSide, LeanPrimitives, fallback_change,
    };

    assert_rust_binding("doge-lean-forecaster");
    let features = [1.0, 0.10, 0.20, 0.30, 0.0, 0.0];
    assert_close(fallback_change(0, &features), 0.0337, 1e-15);
    assert_close(fallback_change(1, &features), 0.0717, 1e-15);
    let output = DogeLeanCore::new()
        .expect("lean owner")
        .advance(&LeanPrimitives {
            cut: cut(1_000_000_000),
            benchmark_reference: 100.0,
            published_target: 100.0,
            response_probability_yes: 0.55,
            derivative_lead: 0.0002,
            book_pressure: 0.30,
            signed_flow: 10_000.0,
            constituent_agreement: 0.90,
            yes: ExecutableSide {
                bid: 0.48,
                ask: 0.50,
            },
            no: ExecutableSide {
                bid: 0.50,
                ask: 0.52,
            },
            book_version: 1,
            book_admission_ns: 900_000_000,
        })
        .expect("lean production transition");
    assert!(output.header.valid);
    assert_eq!(output.pending_count, 4);
    assert_eq!(output.matured_count, 0);
    assert!(
        output
            .forecasts
            .iter()
            .flatten()
            .all(|row| row.probability.is_finite())
    );
}

#[test]
fn row7_doge_lean_book_binding_owner() {
    use strategies::production::CoreError;
    use strategies::production::doge_lean::{DogeLeanCore, ExecutableSide, LeanPrimitives};

    let lean_input = LeanPrimitives {
        cut: cut(1_000_000_000),
        benchmark_reference: 100.0,
        published_target: 100.0,
        response_probability_yes: 0.55,
        derivative_lead: 0.0002,
        book_pressure: 0.10,
        signed_flow: 10_000.0,
        constituent_agreement: 0.90,
        yes: ExecutableSide {
            bid: 0.49,
            ask: 0.51,
        },
        no: ExecutableSide {
            bid: 0.49,
            ask: 0.51,
        },
        book_version: 1,
        book_admission_ns: 900_000_000,
    };
    let mut lean = DogeLeanCore::new().expect("lean owner");
    lean.advance(&lean_input)
        .expect("initial lean book binding");
    let mut lean_replay = lean_input.clone();
    lean_replay.cut = cut(1_010_000_000);
    lean.advance(&lean_replay).expect("exact lean book replay");
    let mut lean_conflict = lean_replay;
    lean_conflict.cut = cut(1_020_000_000);
    lean_conflict.yes.bid = 0.48;
    assert_eq!(
        lean.advance(&lean_conflict),
        Err(CoreError::ConflictingReplay)
    );
}

#[test]
#[cfg(any())]
fn row7_doge_aggressive_extremum_core() {
    use std::path::Path;

    use strategies::production::doge_extremum::{
        AggressivePrimitives, CPP_RESPONSE_SOURCE_SHA256, CppResponseReply, DogeAggressiveCore,
        cusum_update,
    };

    let row = binding("doge-aggressive-extremum").expect("aggressive binding");
    assert!(row.production_language.contains("C/C++"));
    assert_eq!(row.constitution_sha256.len(), 64);
    let sidecar = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/doge-aggressive-response-cmake/doge-aggressive-response");
    assert!(sidecar.is_file(), "missing compiled DOGE response sidecar");
    let mut child = Command::new(sidecar)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start deterministic C++ response worker once");
    let mut worker_in = BufWriter::new(child.stdin.take().expect("worker stdin"));
    let mut worker_out = BufReader::new(child.stdout.take().expect("worker stdout"));
    let inputs = [
        AggressivePrimitives {
            cut: cut(1_000_000_000),
            fair_probability_yes: 0.50,
            market_probability_yes: 0.50,
            boundary_sensitivity: 100_000.0,
            derivative_lead: 0.0002,
            book_pressure: 0.10,
            signed_flow: 10_000.0,
            constituent_agreement: 0.90,
            yes_bid: 0.49,
            yes_ask: 0.51,
            book_version: 1,
            book_admission_ns: 900_000_000,
            measured_send_latency_seconds: 0.01,
            payout_dollars: 1.0,
            turn_proposal: 0.0,
            resumed: 0.0,
        },
        AggressivePrimitives {
            cut: cut(1_200_000_000),
            fair_probability_yes: 0.54,
            market_probability_yes: 0.50,
            boundary_sensitivity: 100_000.0,
            derivative_lead: 0.0002,
            book_pressure: 0.10,
            signed_flow: 10_000.0,
            constituent_agreement: 0.90,
            yes_bid: 0.50,
            yes_ask: 0.52,
            book_version: 2,
            book_admission_ns: 1_100_000_000,
            measured_send_latency_seconds: 0.01,
            payout_dollars: 1.0,
            turn_proposal: 0.0,
            resumed: 0.0,
        },
        AggressivePrimitives {
            cut: cut(1_400_000_000),
            fair_probability_yes: 0.56,
            market_probability_yes: 0.50,
            boundary_sensitivity: 100_000.0,
            derivative_lead: 0.0002,
            book_pressure: 0.10,
            signed_flow: 10_000.0,
            constituent_agreement: 0.90,
            yes_bid: 0.51,
            yes_ask: 0.53,
            book_version: 3,
            book_admission_ns: 1_300_000_000,
            measured_send_latency_seconds: 0.01,
            payout_dollars: 1.0,
            turn_proposal: 0.0,
            resumed: 0.0,
        },
    ];
    let mut core = DogeAggressiveCore::new().expect("aggressive owner");
    let mut outputs = Vec::new();
    for primitives in &inputs {
        let request = core.request(primitives).expect("bound sidecar request");
        write!(
            worker_in,
            "DOGE_RESPONSE_V1 {} {} {}",
            request.generation, request.cut_ns, request.source_sha256
        )
        .expect("write request header");
        for value in request.features {
            write!(worker_in, " {value:.17}").expect("write request feature");
        }
        for value in request.model_predictions {
            write!(worker_in, " {value:.17}").expect("write request prediction");
        }
        writeln!(worker_in).expect("terminate request");
        worker_in.flush().expect("flush request");

        let mut line = String::new();
        worker_out.read_line(&mut line).expect("read worker reply");
        let fields: Vec<_> = line.split_whitespace().collect();
        assert_eq!(fields.len(), 7);
        assert_eq!(fields[0], "DOGE_RESPONSE_V1");
        assert_eq!(
            fields[1].parse::<u64>().expect("generation"),
            request.generation
        );
        assert_eq!(fields[2].parse::<u64>().expect("cut"), request.cut_ns);
        assert_eq!(fields[3], CPP_RESPONSE_SOURCE_SHA256);
        let reply = CppResponseReply {
            generation: request.generation,
            cut_ns: request.cut_ns,
            source_sha256: CPP_RESPONSE_SOURCE_SHA256,
            change_log_odds: [
                fields[4].parse().expect("fast reply"),
                fields[5].parse().expect("middle reply"),
                fields[6].parse().expect("slow reply"),
            ],
        };
        outputs.push(
            core.commit_reply(primitives, &request, &reply)
                .expect("transactional response commit"),
        );
    }
    drop(worker_in);
    drop(worker_out);
    assert!(child.wait().expect("worker exit").success());
    assert_close(outputs[1].probability_velocity, 0.20, 1e-12);
    assert_close(outputs[2].probability_velocity, 0.10, 1e-12);
    assert_close(outputs[2].probability_acceleration, -0.50, 1e-11);
    let (positive, negative) = cusum_update(0.0, 0.0, 100.0);
    assert_close(positive, 6.2375, 1e-12);
    assert_close(negative, 0.0, 0.0);
}

fn transfer_endpoints(
    prefix: &str,
    scale_seconds: f64,
    cut_ns: u64,
    base: f64,
) -> Vec<strategies::production::sol_transfer::EndpointSample> {
    [0.0_f64, 0.15, 0.35, 0.60, 0.85]
        .into_iter()
        .enumerate()
        .map(|(index, fraction)| {
            let offset_ns = (scale_seconds * fraction * 1e9).round() as u64;
            let event_ns = cut_ns - offset_ns;
            let time = -(offset_ns as f64) / 1e9;
            strategies::production::sol_transfer::EndpointSample {
                generation: 1,
                event_id: format!("{prefix}-{scale_seconds:.2}-{index}"),
                sequence: index as u64 + 1,
                event_ns,
                admission_ns: event_ns,
                value: base + 2.0 * time + 3.0 * time.powi(2) + 4.0 * time.powi(3),
            }
        })
        .collect()
}

#[test]
fn row7_sol_corrected_transfer_core() {
    use strategies::production::sol_transfer::{
        SCALES_SECONDS, ScalePrimitives, SleeveSeed, SleeveSide, SolTransferCore,
        TransferPrimitives, chen_area,
    };

    assert_rust_binding("sol-corrected-transfer");
    assert_close(chen_area(0.0, (1.0, 0.0), (0.0, 1.0)), 0.5, 0.0);
    assert_close(chen_area(0.0, (0.0, 1.0), (1.0, 0.0)), -0.5, 0.0);
    let cut_ns = 10_000_000_000;
    let scales = std::array::from_fn(|index| ScalePrimitives {
        scale_seconds: SCALES_SECONDS[index],
        underlying: transfer_endpoints("underlying", SCALES_SECONDS[index], cut_ns, 100.0),
        kalshi: transfer_endpoints("kalshi", SCALES_SECONDS[index], cut_ns, 50.0),
        signed_flow: 0.0,
        book_pressure: 0.0,
        absorption: 0.5,
        response_completion: 0.5,
    });
    let output = SolTransferCore::default()
        .advance(&TransferPrimitives {
            cut: cut(cut_ns),
            scales,
            sleeves: vec![SleeveSeed {
                sleeve_id: "transfer-sleeve".into(),
                side: SleeveSide::Yes,
                primary_scale: 1,
                horizon: 0,
                birth_ns: cut_ns,
            }],
            efficient_yes_log_odds: 0.0,
            yes_spread: 0.02,
            no_spread: 0.02,
            quantity: 1.0,
            benchmark_probability_yes: 0.60,
            mandatory_benchmark_admission_ns: cut_ns - 1,
            book_admission_ns: cut_ns - 1,
        })
        .expect("corrected transfer owner transition");
    assert!(output.header.valid);
    assert_eq!(output.forecasts.len(), 1);
    assert_close(output.settlement_probability_yes, 0.60, 0.0);
    for diagnostic in output.scales {
        assert_close(diagnostic.underlying.velocity, 2.0, 1e-6);
        assert_close(diagnostic.underlying.acceleration, 6.0, 1e-4);
    }
}

#[test]
fn row7_sol_transfer_retained_history_owner() {
    use strategies::production::CoreError;
    use strategies::production::sol_transfer::{
        EndpointSample, SCALES_SECONDS, ScalePrimitives, SolTransferCore, TransferPrimitives,
    };

    let primitives = |cut_ns: u64, initial: bool| TransferPrimitives {
        cut: cut(cut_ns),
        scales: std::array::from_fn(|index| ScalePrimitives {
            scale_seconds: SCALES_SECONDS[index],
            underlying: if initial {
                transfer_endpoints("underlying", SCALES_SECONDS[index], cut_ns, 100.0)
            } else {
                vec![EndpointSample {
                    generation: 1,
                    event_id: format!("underlying-next-{index}"),
                    sequence: 6,
                    event_ns: cut_ns,
                    admission_ns: cut_ns,
                    value: 100.01,
                }]
            },
            kalshi: if initial {
                transfer_endpoints("kalshi", SCALES_SECONDS[index], cut_ns, 50.0)
            } else {
                vec![EndpointSample {
                    generation: 1,
                    event_id: format!("kalshi-next-{index}"),
                    sequence: 6,
                    event_ns: cut_ns,
                    admission_ns: cut_ns,
                    value: 50.01,
                }]
            },
            signed_flow: 0.0,
            book_pressure: 0.0,
            absorption: 0.5,
            response_completion: 0.5,
        }),
        sleeves: Vec::new(),
        efficient_yes_log_odds: 0.0,
        yes_spread: 0.02,
        no_spread: 0.02,
        quantity: 1.0,
        benchmark_probability_yes: 0.60,
        mandatory_benchmark_admission_ns: cut_ns,
        book_admission_ns: cut_ns,
    };

    let initial_cut = 10_000_000_000;
    let second_cut = 10_001_000_000;
    let third_cut = 10_002_000_000;
    let mut core = SolTransferCore::default();
    core.advance(&primitives(initial_cut, true))
        .expect("initial retained transfer banks");
    let second = core
        .advance(&primitives(second_cut, false))
        .expect("one new endpoint advances each retained jet");
    assert_eq!(second.header.version, 2);
    assert!(
        second
            .scales
            .iter()
            .all(|row| row.underlying.level.is_finite())
    );

    let mut late = primitives(third_cut, false);
    for scale in &mut late.scales {
        scale.underlying.clear();
        scale.kalshi.clear();
    }
    late.scales[0].underlying.push(EndpointSample {
        generation: 1,
        event_id: "underlying-late-7".into(),
        sequence: 7,
        event_ns: initial_cut,
        admission_ns: initial_cut,
        value: 100.02,
    });
    assert_eq!(core.advance(&late), Err(CoreError::InvalidCut));

    let mut fresh = primitives(third_cut, false);
    for scale in &mut fresh.scales {
        scale.underlying.clear();
        scale.kalshi.clear();
    }
    fresh.scales[0].underlying.push(EndpointSample {
        generation: 1,
        event_id: "underlying-fresh-7".into(),
        sequence: 7,
        event_ns: third_cut,
        admission_ns: third_cut,
        value: 100.02,
    });
    let third = core
        .advance(&fresh)
        .expect("late rejection leaves the prior endpoint bank unchanged");
    assert_eq!(third.header.version, 3);
}

#[test]
fn row7_sol_hybrid_slot_core() {
    use strategies::production::sol_slot::{
        BranchSeed, Commitment, HazardOutcome, HybridPrimitives, NativeIntent, SolSlotCore,
        normalized_posterior, one_dimensional_saltation,
    };

    assert_rust_binding("sol-hybrid-slot");
    assert_close(
        one_dimensional_saltation(1.0, 1.0, 0.5, 1.0, 1.0).expect("saltation"),
        0.5,
        0.0,
    );
    let posterior = normalized_posterior([0.5, 0.5], [3.0, 1.0]).expect("posterior");
    assert_close(posterior[0], 0.75, 1e-15);
    assert_close(posterior[1], 0.25, 1e-15);
    let output = SolSlotCore::default()
        .advance(&HybridPrimitives {
            cut: cut(1_000_000_000),
            branch_seeds: vec![BranchSeed {
                branch_id: "canonical".into(),
                probability: 1.0,
                mean: [0.0; 12],
                covariance_diagonal: [1e-4; 12],
                commitment: Commitment::Processed,
                conflict: false,
                leader_id: "leader-a".into(),
            }],
            events: Vec::new(),
            measurements: Vec::new(),
            native: NativeIntent {
                standardized_priority_fee: 0.0,
                account_conflict: false,
                leader_reliability: 1.0,
                congestion: 0.0,
                observed_outcome: HazardOutcome::Survive,
            },
            dependency_versions: vec![("branch-bank".into(), 1)],
            efficient_yes_log_odds: 0.0,
            yes_spread: 0.02,
            no_spread: 0.02,
            quantity: 1.0,
            mandatory_branch_truth_valid: true,
            book_admission_ns: 900_000_000,
        })
        .expect("hybrid branch transition");
    assert!(output.header.valid);
    assert_eq!(output.branches.len(), 1);
    assert_close(output.branches[0].probability, 1.0, 1e-15);
    assert!(!output.resampled);
}

fn graph_edge(
    id: &str,
    from: usize,
    to: usize,
    cost: f64,
    account_mask: u64,
) -> strategies::production::sol_graph::EdgePrimitive {
    strategies::production::sol_graph::EdgePrimitive {
        id: id.into(),
        from,
        to,
        exchange_rate: (-cost).exp(),
        reference_rate: 1.0,
        fee_fraction: 0.0,
        latency_seconds: 0.0,
        failure_probability: 0.0,
        age_seconds: 0.0,
        quoted_input_quantity: 1.0,
        exchange_rate_slope: 0.0,
        quantity_out: 10.0,
        account_mask,
        admission_ns: 900_000_000,
    }
}

#[test]
fn row7_sol_liquidity_graph_core() {
    use strategies::production::sol_graph::{
        GraphNode, GraphPrimitives, SolGraphCore, top_two_routes,
    };

    assert_rust_binding("sol-liquidity-graph");
    let nodes = vec![
        GraphNode { id: "A".into() },
        GraphNode { id: "B".into() },
        GraphNode { id: "S".into() },
        GraphNode { id: "T".into() },
    ];
    let edges = vec![
        graph_edge("E1", 2, 0, 0.4, 1),
        graph_edge("E2", 0, 3, 0.6, 2),
        graph_edge("E3", 2, 1, 0.3, 4),
        graph_edge("E4", 1, 3, 1.0, 8),
    ];
    let envelope = top_two_routes(&nodes, &edges, 2, 3, 1.0).expect("two executable routes");
    assert_eq!(envelope.best.edge_ids, ["E1", "E2"]);
    assert_close(envelope.best.cost, 1.0, 1e-12);
    assert_close(
        envelope.second.as_ref().expect("second route").cost,
        1.3,
        1e-12,
    );
    assert_close(envelope.margin, 0.3, 1e-12);

    let tiny = (-640.0_f64).exp();
    let k6 = (-6.0_f64).exp();
    let k8 = (-8.0_f64).exp();
    let k12 = (-12.0_f64).exp();
    let k20 = (-20.0_f64).exp();
    let source_measure = vec![
        1.0 + 2.0 * tiny + k12,
        1.0 + 2.0 * tiny + k20,
        1.0 + k8 + k6 + k20,
        1.0 + 3.0 * tiny,
    ];
    let target_measure = vec![
        1.0 + k8 + 2.0 * tiny,
        1.0 + k6 + 2.0 * tiny,
        1.0 + 3.0 * tiny,
        1.0 + k12 + 2.0 * k20,
    ];
    let output = SolGraphCore::default()
        .advance(&GraphPrimitives {
            cut: cut(1_000_000_000),
            nodes,
            edges,
            faces: Vec::new(),
            sheaf_restrictions: Vec::new(),
            source_node: 2,
            target_node: 3,
            source_measure,
            target_measure,
            native_buy_intent: 2.0,
            native_sell_intent: 1.0,
            quantity: 1.0,
        })
        .expect("graph owner transition");
    assert!(output.header.valid);
    assert_close(output.route.margin, 0.3, 1e-12);
    assert!(output.uot.residual <= 1e-8);
    assert!(
        output
            .forecasts
            .iter()
            .all(|row| row.delta_log_odds.is_finite())
    );
}

#[test]
#[cfg(any())]
fn row7_sol_flow_exhaustion_core() {
    use strategies::production::sol_flow::{
        EventType, FlowContext, FlowPrimitives, MarkedEvent, SolFlowCore, competing_hazards,
        kernel_update, spectral_radius,
    };

    assert_rust_binding("sol-flow-exhaustion");
    assert_close(
        kernel_update(10.0, 1.0, std::f64::consts::LN_2, 4.0),
        9.0,
        1e-15,
    );
    let mut matrix = [[0.0; 32]; 32];
    for (index, row) in matrix.iter_mut().enumerate() {
        row[index] = 0.5;
    }
    assert_close(spectral_radius(&matrix), 0.5, 1e-12);
    let hazard = competing_hazards(1.0, 0.2, 0.1, 0.1, 0.5, 0.5, 1.0);
    assert_close(
        hazard.survival
            + hazard.turn_probability
            + hazard.pause_probability
            + hazard.resume_probability,
        1.0,
        1e-12,
    );
    let output = SolFlowCore::default()
        .advance(FlowPrimitives {
            cut: cut(1_000_000_000),
            generation_birth_ns: 0,
            events: vec![MarkedEvent {
                source_id: "cex-a".into(),
                connection_generation: 1,
                event_id: "flow-event-1".into(),
                event_type: EventType::CexBuyTrade,
                parent_id: "parent-1".into(),
                logical_publisher: "publisher-a".into(),
                payload_digest: [9; 32],
                generation: 1,
                sequence: 1,
                event_ns: 490_000_000,
                admission_ns: 500_000_000,
                quantity_native: 1.0,
                standardized_notional: 0.5,
                standardized_priority: 0.25,
                proxy: false,
                signed_executable_quantity: 10.0,
                delta_k: 2.0,
                preimpact_depleted_depth: 10.0,
                restored_depleted_depth: [2.0, 4.0, 6.0, 8.0],
                add_depth: 6.0,
                cancel_depth: 2.0,
                preimpact_depth: 10.0,
                burst_rms: 3.0,
                continuation_rms: 0.1,
            }],
            context: FlowContext {
                book_pressure: 0.2,
                conflict: 0.1,
                congestion: 0.3,
                admission_ns: 900_000_000,
            },
        })
        .expect("marked-flow owner transition");
    assert!(output.header.valid);
    assert_eq!(output.admitted_events, 1);
    assert_eq!(output.resilience_by_kernel, [0.2, 0.4, 0.6, 0.8]);
    assert!(output.branching_radius <= 0.95 + 1e-12);
    assert!(
        output
            .forecasts
            .iter()
            .all(|row| row.delta_log_odds.is_finite())
    );
}

#[test]
#[cfg(any())]
fn row7_sol_flow_gap_reset_owner() {
    use strategies::production::sol_flow::{
        EventType, FlowContext, FlowControl, FlowPrimitives, MarkedEvent, SolFlowCore,
    };

    let event = |connection_generation: u64, sequence: u64, admission_ns: u64| MarkedEvent {
        source_id: "cex-a".into(),
        connection_generation,
        event_id: format!("flow-event-{connection_generation}-{sequence}"),
        event_type: EventType::CexBuyTrade,
        parent_id: format!("parent-{connection_generation}-{sequence}"),
        logical_publisher: "publisher-a".into(),
        payload_digest: [9; 32],
        generation: 1,
        sequence,
        event_ns: admission_ns,
        admission_ns,
        quantity_native: 1.0,
        standardized_notional: 0.5,
        standardized_priority: 0.25,
        proxy: false,
        signed_executable_quantity: 10.0,
        delta_k: 2.0,
        preimpact_depleted_depth: 10.0,
        restored_depleted_depth: [2.0, 4.0, 6.0, 8.0],
        add_depth: 6.0,
        cancel_depth: 2.0,
        preimpact_depth: 10.0,
        burst_rms: 3.0,
        continuation_rms: 0.1,
    };
    let primitives = |cut_ns: u64, events: Vec<MarkedEvent>| FlowPrimitives {
        cut: cut(cut_ns),
        generation_birth_ns: 0,
        events,
        context: FlowContext {
            book_pressure: 0.2,
            conflict: 0.1,
            congestion: 0.3,
            admission_ns: cut_ns,
        },
    };

    let mut core = SolFlowCore::default();
    let initial = core
        .advance(primitives(1_000_000_000, vec![event(1, 1, 500_000_000)]))
        .expect("initial flow generation");
    assert_eq!(initial.flow_generation, 1);
    assert!(initial.mandatory_increases_valid);

    let gap = core
        .advance_with_control(
            primitives(1_100_000_000, Vec::new()),
            FlowControl {
                generation_gap: true,
                source_overflow: false,
            },
        )
        .expect("explicit flow gap reset");
    assert_eq!(gap.flow_generation, 2);
    assert_eq!(gap.warming_until_ns, Some(6_100_000_000));
    assert!(!gap.mandatory_increases_valid);
    assert!(!gap.header.valid);
    assert_eq!(gap.branching_radius, 0.0);
    assert!(gap.forecasts.iter().all(|row| row.delta_log_odds == 0.0));

    let warming = core
        .advance(primitives(2_000_000_000, vec![event(2, 1, 1_500_000_000)]))
        .expect("sequence-one reconnect warms the new flow generation");
    assert_eq!(warming.flow_generation, 2);
    assert!(!warming.mandatory_increases_valid);
    assert!(!warming.header.valid);

    let ready = core
        .advance(primitives(6_100_000_000, Vec::new()))
        .expect("five-second warm period completes");
    assert!(ready.mandatory_increases_valid);
    assert!(ready.header.valid);
}

#[test]
fn row7_sol_oracle_imitation_core() {
    use strategies::production::sol_imitation::{
        ChannelSample, OraclePrimitives, SolImitationCore, fixed_score, widely_linear,
    };

    assert_rust_binding("sol-oracle-imitation");
    let transformed = widely_linear(
        ComplexState::new(1.0, 1.0),
        ComplexState::new(1.0, 0.0),
        ComplexState::new(1.0, 0.0),
        ComplexState::new(1.0, 1.0),
    );
    assert_close(transformed.re, 3.0, 0.0);
    assert_close(transformed.im, 1.0, 0.0);
    let (raw, target) = fixed_score(&[1.0; 16]);
    assert_close(raw, 1.65, 1e-15);
    assert_close(target, 0.928_857_621_454_727_7, 1e-15);

    let channels = [(4, 100.0), (10, 0.60), (11, 0.10), (15, 0.20)]
        .into_iter()
        .map(|(channel, value)| ChannelSample {
            generation: 1,
            channel,
            event_id: format!("oracle-channel-{channel}"),
            sequence: 1,
            event_ns: 800_000_000,
            admission_ns: 900_000_000,
            value,
        })
        .collect();
    let output = SolImitationCore::default()
        .advance(&OraclePrimitives {
            cut: cut(1_000_000_000),
            channels,
            sheaf_cells: Vec::new(),
            sleeves: Vec::new(),
            graph_uot_z: 0.0,
            pending_demand_z: 0.0,
            route_envelope: Some(0.004),
            account_conflict_probability: 0.0,
            efficient_yes_log_odds: 0.0,
            yes_spread: 0.02,
            no_spread: 0.02,
            quantity: 1.0,
            book_admission_ns: 950_000_000,
        })
        .expect("oracle imitation owner transition");
    assert!(output.header.valid);
    assert!(output.raw_score.is_finite());
    assert!(output.target_proposal.is_finite());
    assert!(
        output
            .forecasts
            .iter()
            .all(|row| row.probability_yes.is_finite())
    );
}

#[test]
fn row7_sol_oracle_channel_causality_owner() {
    use strategies::production::CoreError;
    use strategies::production::sol_imitation::{
        ChannelSample, OraclePrimitives, SolImitationCore,
    };

    let mandatory_channels = |sequence: u64, admission_ns: u64| {
        [(4, 100.0), (10, 0.60), (11, 0.10), (15, 0.20)]
            .into_iter()
            .map(|(channel, value)| ChannelSample {
                generation: 1,
                channel,
                event_id: format!("oracle-channel-{channel}-{sequence}"),
                sequence,
                event_ns: admission_ns,
                admission_ns,
                value,
            })
            .collect::<Vec<_>>()
    };
    let primitives = |cut_ns: u64, channels: Vec<ChannelSample>| OraclePrimitives {
        cut: cut(cut_ns),
        channels,
        sheaf_cells: Vec::new(),
        sleeves: Vec::new(),
        graph_uot_z: 0.0,
        pending_demand_z: 0.0,
        route_envelope: Some(0.004),
        account_conflict_probability: 0.0,
        efficient_yes_log_odds: 0.0,
        yes_spread: 0.02,
        no_spread: 0.02,
        quantity: 1.0,
        book_admission_ns: cut_ns,
    };

    let mut bad_initial = SolImitationCore::default();
    assert_eq!(
        bad_initial.advance(&primitives(
            1_000_000_000,
            mandatory_channels(2, 900_000_000),
        )),
        Err(CoreError::InvalidGeneration)
    );

    let mut core = SolImitationCore::default();
    core.advance(&primitives(
        1_000_000_000,
        mandatory_channels(1, 900_000_000),
    ))
    .expect("initial channel sequences");
    let late = ChannelSample {
        generation: 1,
        channel: 4,
        event_id: "oracle-channel-4-2-late".into(),
        sequence: 2,
        event_ns: 950_000_000,
        admission_ns: 950_000_000,
        value: 101.0,
    };
    assert_eq!(
        core.advance(&primitives(1_100_000_000, vec![late])),
        Err(CoreError::InvalidCut)
    );

    let fresh = ChannelSample {
        generation: 1,
        channel: 4,
        event_id: "oracle-channel-4-2".into(),
        sequence: 2,
        event_ns: 1_050_000_000,
        admission_ns: 1_050_000_000,
        value: 101.0,
    };
    let output = core
        .advance(&primitives(1_100_000_000, vec![fresh]))
        .expect("strictly post-cut channel update");
    assert_eq!(output.header.version, 2);
}
