use std::collections::BTreeMap;

use bot_domain::Asset;
use market_data::{
    AggressorSide, AuthoritativePrivateSnapshot, BasisFrame, BenchmarkRole, BookFrame,
    CanonicalObservation, CanonicalSourceFrame, CausalClocks, ContractDescriptor,
    DeliverySemantics, DerivativeFrame, DiscoveryFrame, Engine, ExecutionOutcomeFrame,
    NativeStateFrame, OracleFrame, PredictionFrame, PrivateSnapshotSection, ProfileDataPlane,
    ReferenceFrame, RouteFrame, RpcCommitment, RpcFrame, SOURCE_CONTRACTS,
    SOURCE_FRAME_SCHEMA_VERSION, SourceContract, SourceEnvelope, SourceKind, TradeFrame,
    authoritative_private_snapshot_digest, payload_digest, shared_payload, shared_payload_digest,
};
use strategies::runtime_data_plane::ConcreteProductionCore;
use strategies::stream_adapters::{
    EngineEvaluation, IncreaseReadiness, StreamAdapterError, evaluate_cut,
};

const CUT_NS: u64 = 100_000_000_000;

#[test]
#[cfg(any())]
fn row9_btc_latency_stream_ablations() {
    prove_engine(Engine::BtcLatencyRescue, 39);
}

#[test]
fn row9_btc_incremental_stream_ablations() {
    prove_engine(Engine::BtcIncrementalState, 39);
}

#[test]
fn row9_btc_dual_clock_stream_ablations() {
    prove_engine(Engine::BtcDualClock, 39);
}

#[test]
fn row9_btc_execution_stream_ablations() {
    prove_engine(Engine::BtcExecutionOwner, 39);
}

#[test]
fn row9_btc_family_fusion_stream_ablations() {
    prove_engine(Engine::BtcFamilyFusion, 39);
}

#[test]
fn row9_btc_odds_stream_ablations() {
    prove_engine(Engine::BtcOddsCatchup, 39);
}

#[test]
fn row9_btc_reference_stream_ablations() {
    prove_engine(Engine::BtcReferenceDislocation, 39);
}

#[test]
fn row9_doge_lean_stream_ablations() {
    prove_engine(Engine::DogeLeanForecaster, 16);
}

#[test]
#[cfg(any())]
fn row9_doge_extremum_stream_ablations() {
    prove_engine(Engine::DogeAggressiveExtremum, 16);
}

#[test]
fn row9_sol_transfer_stream_ablations() {
    prove_engine(Engine::SolCorrectedTransfer, 18);
}

#[test]
fn row9_sol_hybrid_stream_ablations() {
    prove_engine(Engine::SolHybridSlot, 24);
}

#[test]
fn row9_sol_graph_stream_ablations() {
    prove_engine(Engine::SolLiquidityGraph, 22);
}

#[test]
#[cfg(any())]
fn row9_sol_flow_stream_ablations() {
    prove_engine(Engine::SolFlowExhaustion, 24);
}

#[test]
fn row9_sol_imitation_stream_ablations() {
    prove_engine(Engine::SolOracleImitation, 22);
}

fn prove_engine(engine: Engine, expected_contracts: usize) {
    let contracts = SOURCE_CONTRACTS
        .iter()
        .filter(|contract| contract.consumers.contains(&engine))
        .collect::<Vec<_>>();
    assert_eq!(contracts.len(), expected_contracts);
    let baseline = evaluate(engine, None, None).expect("complete typed baseline must evaluate");
    assert_eq!(baseline.readiness, IncreaseReadiness::Ready);
    assert_eq!(baseline.intermediates.len(), expected_contracts);
    assert!(!baseline.forecast_values.is_empty());

    for contract in contracts {
        let baseline_intermediate = baseline
            .intermediate(contract.id)
            .unwrap_or_else(|| panic!("{} baseline intermediate", contract.id));
        let ablated = evaluate(engine, Some(contract.id), None)
            .unwrap_or_else(|error| panic!("{} ablation failed to evaluate: {error}", contract.id));
        assert!(
            ablated.intermediate(contract.id).is_none(),
            "{} ablation retained its assigned intermediate",
            contract.id
        );
        if contract.is_mandatory() {
            assert_eq!(
                ablated.readiness,
                IncreaseReadiness::InvalidMandatoryTruth,
                "{} mandatory ablation remained exposure-ready",
                contract.id
            );
            assert!(
                ablated.invalid_contracts.contains(&contract.id),
                "{} mandatory invalidation was not explicit",
                contract.id
            );
            assert_ne!(
                baseline.candidate_digest, ablated.candidate_digest,
                "{} mandatory ablation did not invalidate candidate bytes",
                contract.id
            );
        } else {
            assert_eq!(
                ablated.readiness,
                IncreaseReadiness::Ready,
                "{} optional ablation invalidated unrelated truth",
                contract.id
            );
            assert!(
                baseline.forecast_digest != ablated.forecast_digest
                    || baseline.candidate_digest != ablated.candidate_digest,
                "{} is decorative: no downstream forecast/candidate changed",
                contract.id
            );
            assert_specialized_path(engine, contract.id, &baseline, &ablated);
        }
        assert_ne!(
            baseline_intermediate.semantic_digest, [0; 32],
            "{} baseline intermediate is unbound",
            contract.id
        );

        if contract.kind == SourceKind::PrivateAccount {
            let mutated = evaluate(engine, None, Some(contract.id))
                .unwrap_or_else(|error| panic!("{} private mutation: {error}", contract.id));
            assert_eq!(mutated.readiness, IncreaseReadiness::Ready);
            assert_ne!(
                baseline_intermediate.semantic_digest,
                mutated
                    .intermediate(contract.id)
                    .expect("mutated private intermediate")
                    .semantic_digest,
                "{} private truth digest did not advance",
                contract.id
            );
            assert_eq!(
                baseline.forecast_digest, mutated.forecast_digest,
                "{} private account truth leaked into alpha",
                contract.id
            );
            assert_ne!(
                baseline.candidate_digest, mutated.candidate_digest,
                "{} private truth did not reach candidate ownership",
                contract.id
            );
        }
    }

    if matches!(
        engine,
        Engine::SolLiquidityGraph | Engine::SolOracleImitation
    ) {
        for contract_id in ["SL09", "SL10", "SL19"] {
            if baseline.intermediate(contract_id).is_none() {
                continue;
            }
            let mutated = evaluate(engine, None, Some(contract_id))
                .unwrap_or_else(|error| panic!("{contract_id} sheaf mutation: {error}"));
            assert_eq!(mutated.readiness, IncreaseReadiness::Ready);
            assert_ne!(
                baseline
                    .intermediate(contract_id)
                    .expect("baseline sheaf intermediate")
                    .semantic_digest,
                mutated
                    .intermediate(contract_id)
                    .expect("mutated sheaf intermediate")
                    .semantic_digest,
                "{contract_id} sheaf intermediate did not change"
            );
            assert_sheaf_path(engine, contract_id, &baseline, &mutated);
        }
    }
}

fn assert_specialized_path(
    engine: Engine,
    contract_id: &str,
    baseline: &EngineEvaluation,
    changed: &EngineEvaluation,
) {
    match (engine, contract_id) {
        (Engine::SolLiquidityGraph, "SL06" | "SL07" | "SL08") => {
            assert_ne!(baseline.forecast_values[0], changed.forecast_values[0]);
            assert!(
                [22, 25, 28]
                    .into_iter()
                    .any(|index| baseline.forecast_values[index] != changed.forecast_values[index]),
                "{contract_id} selected route did not reach a q-specific graph candidate"
            );
        }
        (Engine::SolHybridSlot, "SL01" | "SL02" | "SL03" | "SL04" | "SL05") => {
            let baseline_forecasts =
                &baseline.forecast_values[baseline.forecast_values.len() - 15..];
            let changed_forecasts = &changed.forecast_values[changed.forecast_values.len() - 15..];
            assert_ne!(
                baseline_forecasts, changed_forecasts,
                "{contract_id} hybrid forecast"
            );
            assert_ne!(
                &baseline.forecast_values[..baseline.forecast_values.len() - 15],
                &changed.forecast_values[..changed.forecast_values.len() - 15],
                "{contract_id} hybrid branch/hazard"
            );
        }
        (Engine::SolFlowExhaustion, "SL01" | "SL02" | "SL03" | "SL04" | "SL05") => {
            assert_ne!(
                &baseline.forecast_values[10..17],
                &changed.forecast_values[10..17],
                "{contract_id} flow hazard"
            );
            assert_ne!(
                &baseline.forecast_values[baseline.forecast_values.len() - 3..],
                &changed.forecast_values[changed.forecast_values.len() - 3..],
                "{contract_id} flow forecast"
            );
        }
        (Engine::SolLiquidityGraph | Engine::SolOracleImitation, "SL09" | "SL10") => {
            assert_sheaf_path(engine, contract_id, baseline, changed);
        }
        _ => {}
    }
}

fn assert_sheaf_path(
    engine: Engine,
    contract_id: &str,
    baseline: &EngineEvaluation,
    changed: &EngineEvaluation,
) {
    match engine {
        Engine::SolLiquidityGraph => {
            assert!(
                [21, 24, 27]
                    .into_iter()
                    .any(|index| baseline.forecast_values[index] != changed.forecast_values[index]),
                "{contract_id} graph sheaf did not reach forecast uncertainty"
            );
        }
        Engine::SolOracleImitation => {
            assert_ne!(
                baseline.forecast_values[2], changed.forecast_values[2],
                "{contract_id} imitation sheaf residual"
            );
            assert!(
                [55, 61, 67]
                    .into_iter()
                    .any(|index| baseline.forecast_values[index] != changed.forecast_values[index]),
                "{contract_id} imitation sheaf did not reach forecast uncertainty"
            );
        }
        _ => unreachable!("sheaf proof is graph/imitation only"),
    }
}

fn evaluate(
    engine: Engine,
    omitted_contract: Option<&str>,
    mutated_contract: Option<&str>,
) -> Result<EngineEvaluation, StreamAdapterError> {
    let mut plane = ProfileDataPlane::new(engine).expect("profile data plane");
    let private_contract = SOURCE_CONTRACTS
        .iter()
        .find(|contract| {
            contract.consumers.contains(&engine) && contract.kind == SourceKind::PrivateAccount
        })
        .expect("one private contract");
    for contract in SOURCE_CONTRACTS.iter().filter(|contract| {
        contract.consumers.contains(&engine)
            && contract.delivery != DeliverySemantics::LosslessPrivate
            && omitted_contract != Some(contract.id)
    }) {
        let variant = u8::from(mutated_contract == Some(contract.id));
        let frame = frame_for(contract, variant);
        let bytes = frame.encode_for(contract.id).expect("canonical frame");
        let payload = shared_payload(bytes);
        let ordinal = ordinal(contract.id);
        let admission_ns = CUT_NS - 1_000_000 - ordinal * 10_000;
        let envelope = SourceEnvelope {
            contract_id: contract.id,
            instrument_id: format!("{}-instrument", contract.id),
            schema_version: u32::from(SOURCE_FRAME_SCHEMA_VERSION),
            connection_generation: 1,
            sequence: 1,
            clocks: CausalClocks {
                source_event_ms: Some((frame.event_ns / 1_000_000) as i64),
                source_publication_ms: frame.publication_ns.map(|value| (value / 1_000_000) as i64),
                local_receive_ns: admission_ns - 2_000,
                local_retrieval_ns: admission_ns - 1_000,
                local_admission_ns: admission_ns,
            },
            payload_digest: shared_payload_digest(&payload),
            payload,
            snapshot: true,
            gap: false,
            parse_valid: true,
            checksum_valid: true,
        };
        plane
            .admit_public(envelope)
            .unwrap_or_else(|error| panic!("{} admission: {error}", contract.id));
    }
    if omitted_contract != Some(private_contract.id) {
        reconcile_private(
            &mut plane,
            private_contract,
            u8::from(mutated_contract == Some(private_contract.id)),
        );
    }
    let cut = plane.prepare_cut(CUT_NS).expect("consistent cut");
    let mut core = ConcreteProductionCore::new(engine).expect("concrete core");
    evaluate_cut(&mut core, &cut)
}

fn reconcile_private(plane: &mut ProfileDataPlane, contract: &'static SourceContract, variant: u8) {
    let payload = shared_payload(format!("authoritative-private-snapshot-{variant}").into_bytes());
    let complete_sections = [
        PrivateSnapshotSection::Orders,
        PrivateSnapshotSection::Fills,
        PrivateSnapshotSection::Positions,
        PrivateSnapshotSection::Settlements,
    ]
    .into_iter()
    .map(|section| {
        (
            section,
            payload_digest(format!("{section:?}-{variant}").as_bytes()),
        )
    })
    .collect::<BTreeMap<_, _>>();
    let mut snapshot = AuthoritativePrivateSnapshot {
        contract_id: contract.id,
        account_id: "row9-account".to_owned(),
        connection_generation: 1,
        last_sequence: 0,
        snapshot_version: u64::from(variant) + 1,
        admission_ns: CUT_NS - 10_000_000,
        payload_digest: [0; 32],
        payload,
        complete_sections,
        account_consistent: true,
        open_increasing_order_ids: Vec::new(),
    };
    snapshot.payload_digest = authoritative_private_snapshot_digest(&snapshot);
    plane
        .reconcile_private(snapshot)
        .expect("authoritative private reconciliation");
}

fn frame_for(contract: &SourceContract, variant: u8) -> CanonicalSourceFrame {
    let ordinal = ordinal(contract.id);
    let event_ns = CUT_NS - 20_000_000 - ordinal * 10_000;
    let publication_ns = Some(event_ns + 1_000);
    let asset_price = match contract.asset {
        Asset::Btc => 100.0,
        Asset::Doge => 0.20,
        Asset::Sol => 100.0,
    };
    let shift = f64::from(variant);
    let descriptor = || ContractDescriptor {
        generation: 1,
        instrument: format!("{}-MARKET", contract.id),
        underlying: format!("{:?}", contract.asset),
        rule_digest: [(ordinal as u8).wrapping_add(1); 32],
        strike: asset_price * (1.0 + 0.001 * shift),
        payout_dollars: 1.0,
        price_tick: 0.0001,
        quantity_increment: 0.01,
        opens_ns: event_ns - 1_000_000,
        closes_ns: CUT_NS + 60_000_000_000,
        settlement_ns: CUT_NS + 120_000_000_000,
        active: true,
    };
    let observation = match contract.kind {
        SourceKind::Discovery => CanonicalObservation::Discovery(DiscoveryFrame {
            catalog_generation: u64::from(variant) + 1,
            descriptor: descriptor(),
            mapped_probability: 0.58 + 0.03 * shift,
        }),
        SourceKind::Book => {
            let contract_book = contract.benchmark_role == BenchmarkRole::ContractTruth;
            let reference_price = if contract_book { 0.50 } else { asset_price };
            let bid = if contract_book {
                0.48 + 0.005 * shift
            } else {
                reference_price * (0.999 + 0.0002 * shift)
            };
            let ask = if contract_book {
                0.52 + 0.005 * shift
            } else {
                reference_price * (1.001 + 0.0002 * shift)
            };
            CanonicalObservation::Book(BookFrame {
                symbol: format!("{}-BOOK", contract.id),
                reference_price,
                bid,
                ask,
                bid_quantity: 10.0 + shift,
                ask_quantity: 11.0 + shift,
                depth_imbalance: 0.10 + 0.05 * shift,
                signed_flow: 2.0 + shift,
                uncertainty: 0.001 + 0.0002 * shift,
                contract: contract_book.then(descriptor),
            })
        }
        SourceKind::Trade => CanonicalObservation::Trade(TradeFrame {
            symbol: format!("{}-TRADE", contract.id),
            trade_id: format!("{}-trade-{variant}", contract.id),
            price: asset_price * (1.0 + 0.001 * shift),
            quantity: 1.0 + shift,
            aggressor: AggressorSide::Buy,
        }),
        SourceKind::Reference => CanonicalObservation::Reference(ReferenceFrame {
            symbol: format!("{}-REFERENCE", contract.id),
            price: asset_price * (1.0 + 0.002 * shift),
            confidence: 0.001 + 0.0005 * shift,
            sample_slot: Some((ordinal % 60) as u8),
            official: true,
        }),
        SourceKind::Oracle => CanonicalObservation::Oracle(OracleFrame {
            feed_id: format!("{}-feed", contract.id),
            price: asset_price * (1.0 + 0.002 * shift),
            confidence: 0.001 + 0.0005 * shift,
            exponent: -8,
        }),
        SourceKind::Derivative => CanonicalObservation::Derivative(DerivativeFrame {
            symbol: format!("{}-DERIVATIVE", contract.id),
            mark_price: asset_price * (1.001 + 0.002 * shift),
            index_price: asset_price,
            funding_rate: 0.0001 + 0.0002 * shift,
            open_interest: 10_000.0 + 100.0 * shift,
            liquidation_notional: 100.0 + 10.0 * shift,
            signed_flow: 5.0 + shift,
        }),
        SourceKind::Prediction => CanonicalObservation::Prediction(PredictionFrame {
            instrument: format!("{}-PREDICTION", contract.id),
            probability_yes: 0.58 + 0.03 * shift,
            bid: 0.55 + 0.01 * shift,
            ask: 0.61 + 0.01 * shift,
            traded_quantity: 2.0 + shift,
        }),
        SourceKind::Basis => CanonicalObservation::Basis(BasisFrame {
            pair: format!("{}-BASIS", contract.id),
            bid: 0.999 + 0.0005 * shift,
            ask: 1.001 + 0.0005 * shift,
            quantity: 1_000.0 + 100.0 * shift,
            confidence: 0.0002 + 0.0001 * shift,
        }),
        SourceKind::Rpc => CanonicalObservation::Rpc(RpcFrame {
            slot: 10_000 + u64::from(variant),
            parent_slot: 9_999 + u64::from(variant),
            commitment: RpcCommitment::Processed,
            value: 0.20 + 0.10 * shift,
            fork_probability: 0.05 + 0.02 * shift,
            conflict: false,
        }),
        SourceKind::Route => CanonicalObservation::Route(RouteFrame {
            route_id: format!("{}-route-{variant}", contract.id),
            from_asset: "SOL".to_owned(),
            to_asset: "USD".to_owned(),
            exchange_rate: 1.02 + 0.01 * shift,
            reference_rate: 1.0,
            fee_fraction: 0.001 + 0.0002 * shift,
            latency_seconds: 0.01 + 0.005 * shift,
            failure_probability: 0.01 + 0.005 * shift,
            input_quantity: 1.0,
            output_quantity: 1.01 + 0.01 * shift,
            account_mask: 1,
        }),
        SourceKind::NativeState => CanonicalObservation::NativeState(NativeStateFrame {
            state_id: format!("{}-state", contract.id),
            value: 0.30 + 0.10 * shift,
            priority: 0.20 + 0.05 * shift,
            congestion: 0.10 + 0.03 * shift,
            leader_reliability: 0.80 - 0.05 * shift,
            conflict: false,
            quantity: 1.0 + shift,
        }),
        SourceKind::ExecutionOutcome => {
            CanonicalObservation::ExecutionOutcome(ExecutionOutcomeFrame {
                target_id: format!("{}-target", contract.id),
                action_id: format!("{}-action-{variant}", contract.id),
                desired_quantity: 1.0 + shift,
                filled_quantity: 0.8 + 0.1 * shift,
                fee_dollars: 0.001 + 0.0005 * shift,
                realized_pnl_dollars: 0.01 + 0.005 * shift,
                decision_to_send_seconds: 0.005 + 0.002 * shift,
                send_to_ack_seconds: 0.010 + 0.003 * shift,
                success: true,
            })
        }
        SourceKind::PrivateAccount => unreachable!("private truth has a separate lossless path"),
    };
    CanonicalSourceFrame {
        schema_version: SOURCE_FRAME_SCHEMA_VERSION,
        observation_id: format!("{}-observation-{variant}", contract.id),
        event_ns,
        publication_ns,
        observation,
    }
}

fn ordinal(id: &str) -> u64 {
    id.bytes().fold(0_u64, |state, byte| {
        state.wrapping_mul(131) + u64::from(byte)
    }) % 10_000
}
