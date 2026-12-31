use std::collections::{BTreeMap, BTreeSet};
use std::thread;
use std::time::{Duration, Instant};

use bot_domain::Asset;
use market_data::{
    AggressorSide, AuthoritativePrivateSnapshot, BasisFrame, BenchmarkRole, BookFrame,
    CanonicalObservation, CanonicalSourceFrame, CausalClocks, ContractDescriptor,
    DeliverySemantics, DerivativeFrame, DiscoveryFrame, Engine, ExecutionOutcomeFrame,
    NativeStateFrame, OracleFrame, PredictionFrame, PrivateSnapshotSection, PublicAdmission,
    ReferenceFrame, RouteFrame, RpcCommitment, RpcFrame, SOURCE_CONTRACTS,
    SOURCE_FRAME_SCHEMA_VERSION, SharedPayload, SourceContract, SourceEnvelope, SourceKind,
    TradeFrame, authoritative_private_snapshot_digest, payload_digest, shared_payload,
    shared_payload_digest,
};
use strategies::production::btc_execution::AccountSnapshotPrimitive;
use strategies::production_lifecycle::{
    ContractState, ImplementationState, LifecycleAdvanceInput, LifecycleMarket, PrivateTruthState,
    ProductionLifecycleOwner, SettlementMode,
};
use strategies::runtime_data_plane::{ProductionProfileRuntime, all_runtime_engines};
use strategies::stream_adapters::IncreaseReadiness;

const DURATION: Duration = Duration::from_mins(15);
const TARGET_ADMISSIONS_PER_SECOND: u64 = 520;
const REQUIRED_ADMISSIONS: u64 = TARGET_ADMISSIONS_PER_SECOND * DURATION.as_secs();
const DEFAULT_MANDATORY_REFRESH: Duration = Duration::from_millis(1_450);
const BTC_LATENCY_REFRESH: Duration = Duration::from_millis(1_115);
const GRAPH_DECISION_CADENCE: Duration = Duration::from_millis(20);
const MAX_ACTIONABLE_AGE_NS: u64 = 3_000_000_000;
const MAX_P99_STATE_TO_DECISION_US: u64 = 50_000;
const BASE_CUT_NS: u64 = 200_000_000_000;
const CLOCK_STEP_NS: u64 = 1_920_000;
const ACCOUNT_ID: &str = "row14-sustained-account";
const SUBACCOUNT_ID: &str = "row14-sustained-subaccount";

#[derive(Debug)]
struct ProfileDriver {
    runtime: ProductionProfileRuntime,
    lifecycle: ProductionLifecycleOwner,
    versions: BTreeMap<&'static str, u64>,
    mandatory_contracts: Vec<&'static str>,
    last_admission_ns: u64,
    pending_started: Option<Instant>,
    inputs: u64,
    admissions: u64,
    calculations: u64,
    targets: u64,
    actions: u64,
    maximum_actionable_age_ns: u64,
}

#[derive(Debug)]
struct SustainedHarness {
    profiles: BTreeMap<Engine, ProfileDriver>,
    input_digests: BTreeSet<[u8; 32]>,
    state_to_decision_us: Vec<u64>,
}

impl SustainedHarness {
    fn bootstrap() -> Self {
        let mut profiles = BTreeMap::new();
        for engine in all_runtime_engines() {
            let mut runtime = ProductionProfileRuntime::new(engine).expect("production runtime");
            let contracts = SOURCE_CONTRACTS
                .iter()
                .filter(|contract| contract.consumers.contains(&engine))
                .collect::<Vec<_>>();
            let public_count = contracts
                .iter()
                .filter(|contract| contract.delivery != DeliverySemantics::LosslessPrivate)
                .count();
            let spacing = 2_000_000_u64 / public_count.max(1) as u64;
            let mut versions = BTreeMap::new();
            let mut mandatory_contracts = Vec::new();
            let mut private_contract = None;
            let mut public_index = 0_u64;
            let mut last_admission_ns = 0_u64;
            for contract in contracts {
                if contract.delivery == DeliverySemantics::LosslessPrivate {
                    assert!(private_contract.replace(contract).is_none());
                    continue;
                }
                let admission_ns = BASE_CUT_NS - 2_000_000 + public_index * spacing;
                public_index += 1;
                let envelope = generated_envelope(contract, 1, admission_ns, true);
                assert!(matches!(
                    runtime
                        .data_plane_mut()
                        .admit_public(envelope)
                        .expect("bootstrap public admission"),
                    PublicAdmission::AcceptedLatest | PublicAdmission::AcceptedOrdered
                ));
                versions.insert(contract.id, 1);
                if contract.is_mandatory() {
                    mandatory_contracts.push(contract.id);
                }
                last_admission_ns = last_admission_ns.max(admission_ns);
            }
            reconcile_private(
                &mut runtime,
                private_contract.expect("one private contract"),
                BASE_CUT_NS - 1_000,
            );
            let cut = runtime.prepare_cut(BASE_CUT_NS).expect("bootstrap cut");
            let evaluation = runtime
                .evaluate_and_commit(cut)
                .expect("bootstrap core evaluation");
            assert_eq!(evaluation.readiness, IncreaseReadiness::Ready);
            let account_id = format!("{ACCOUNT_ID}:{engine:?}");
            let mut lifecycle =
                ProductionLifecycleOwner::new(engine, account_id.clone(), SUBACCOUNT_ID, 100)
                    .expect("lifecycle owner");
            let snapshot = AccountSnapshotPrimitive {
                snapshot_id: format!("row14-bootstrap:{engine:?}"),
                account_id,
                subaccount_id: SUBACCOUNT_ID.to_owned(),
                generation: 1,
                admission_ns: BASE_CUT_NS - 1,
                complete: true,
                exposure_centis: 0,
                cumulative_cash_micros: 0,
                cumulative_fees_micros: 0,
                lifecycle: None,
                open_orders: Vec::new(),
            };
            lifecycle
                .advance(LifecycleAdvanceInput {
                    evaluation: evaluation.clone(),
                    market: lifecycle_market(engine, evaluation.target_generation, BASE_CUT_NS),
                    snapshot: Some(snapshot),
                    private_events: Vec::new(),
                    optional_source: None,
                    settlement_mode: SettlementMode::CatchUpOnly,
                    contract_state: ContractState::Open,
                    private_state: PrivateTruthState::Ready,
                    implementation: ImplementationState::Active,
                })
                .expect("bootstrap lifecycle decision");
            assert!(
                profiles
                    .insert(
                        engine,
                        ProfileDriver {
                            runtime,
                            lifecycle,
                            versions,
                            mandatory_contracts,
                            last_admission_ns,
                            pending_started: None,
                            inputs: 0,
                            admissions: 0,
                            calculations: 0,
                            targets: 0,
                            actions: 0,
                            maximum_actionable_age_ns: 0,
                        },
                    )
                    .is_none()
            );
        }
        assert_eq!(profiles.len(), 11);
        Self {
            profiles,
            input_digests: BTreeSet::new(),
            state_to_decision_us: Vec::with_capacity(64_000),
        }
    }

    fn mandatory_contracts(&self, engine: Engine, refresh_round: u64) -> Vec<&'static str> {
        self.profiles[&engine]
            .mandatory_contracts
            .iter()
            .copied()
            .filter(|contract_id| {
                SOURCE_CONTRACTS
                    .iter()
                    .find(|contract| contract.id == *contract_id)
                    .expect("cataloged mandatory contract")
                    .hard_age_ms
                    .is_some_and(|hard_age_ms| hard_age_ms <= 2_000)
                    || refresh_round.is_multiple_of(2)
            })
            .collect()
    }

    fn admit(&mut self, engine: Engine, contract_id: &'static str, admission_ns: u64) {
        let profile = self.profiles.get_mut(&engine).expect("known profile");
        let version = profile
            .versions
            .get(contract_id)
            .copied()
            .expect("profile source")
            .checked_add(1)
            .expect("source version capacity");
        let contract = SOURCE_CONTRACTS
            .iter()
            .find(|contract| contract.id == contract_id && contract.consumers.contains(&engine))
            .expect("assigned source contract");
        assert!(admission_ns > profile.last_admission_ns);
        let envelope = generated_envelope(contract, version, admission_ns, false);
        profile.inputs += 1;
        assert!(
            self.input_digests.insert(envelope.payload_digest),
            "distinct input aliased an earlier payload digest"
        );
        let admission = profile
            .runtime
            .data_plane_mut()
            .admit_public(envelope)
            .expect("truthful sustained admission");
        assert!(matches!(
            admission,
            PublicAdmission::AcceptedLatest | PublicAdmission::AcceptedOrdered
        ));
        profile.versions.insert(contract_id, version);
        profile.last_admission_ns = admission_ns;
        profile.admissions += 1;
        if profile.pending_started.is_none() {
            profile.pending_started = Some(Instant::now());
        }
    }

    fn calculate(&mut self, engine: Engine) {
        let profile = self.profiles.get_mut(&engine).expect("known profile");
        let started = profile
            .pending_started
            .take()
            .expect("calculation follows at least one admitted input");
        let cut_ns = profile.last_admission_ns + 1;
        let cut = profile.runtime.prepare_cut(cut_ns).expect("consistent cut");
        let actionable_age_ns = cut
            .oldest_mandatory_admission_ns
            .map_or(0, |oldest| cut_ns.saturating_sub(oldest));
        let evaluation = profile
            .runtime
            .evaluate_and_commit(cut)
            .unwrap_or_else(|error| {
                panic!(
                    "{engine:?} sustained core evaluation at cut {cut_ns} after {} admissions: {error}",
                    profile.admissions
                )
            });
        assert_eq!(evaluation.readiness, IncreaseReadiness::Ready);
        let decision = profile
            .lifecycle
            .advance(LifecycleAdvanceInput {
                evaluation: evaluation.clone(),
                market: lifecycle_market(engine, evaluation.target_generation, cut_ns),
                snapshot: None,
                private_events: Vec::new(),
                optional_source: None,
                settlement_mode: SettlementMode::CatchUpOnly,
                contract_state: ContractState::Open,
                private_state: PrivateTruthState::Ready,
                implementation: ImplementationState::Active,
            })
            .expect("sustained lifecycle decision");
        assert!(!decision.target.target_id.is_empty());
        assert!(!decision.execution.selected.action_id.is_empty());
        profile.calculations += 1;
        profile.targets += 1;
        profile.actions += 1;
        profile.maximum_actionable_age_ns =
            profile.maximum_actionable_age_ns.max(actionable_age_ns);
        self.state_to_decision_us
            .push(u64::try_from(started.elapsed().as_micros()).expect("duration fits in u64"));
    }

    fn has_pending(&self, engine: Engine) -> bool {
        self.profiles[&engine].pending_started.is_some()
    }

    fn total_admissions(&self) -> u64 {
        self.profiles
            .values()
            .map(|profile| profile.admissions)
            .sum()
    }

    fn total_inputs(&self) -> u64 {
        self.profiles.values().map(|profile| profile.inputs).sum()
    }

    fn total_calculations(&self) -> u64 {
        self.profiles
            .values()
            .map(|profile| profile.calculations)
            .sum()
    }

    fn total_targets(&self) -> u64 {
        self.profiles.values().map(|profile| profile.targets).sum()
    }

    fn total_actions(&self) -> u64 {
        self.profiles.values().map(|profile| profile.actions).sum()
    }

    fn maximum_actionable_age_ns(&self) -> u64 {
        self.profiles
            .values()
            .map(|profile| profile.maximum_actionable_age_ns)
            .max()
            .unwrap_or_default()
    }

    fn p99_state_to_decision_us(&mut self) -> u64 {
        assert!(!self.state_to_decision_us.is_empty());
        self.state_to_decision_us.sort_unstable();
        let rank = self
            .state_to_decision_us
            .len()
            .saturating_mul(99)
            .div_ceil(100);
        self.state_to_decision_us[rank.saturating_sub(1)]
    }
}

#[test]
#[ignore = "one-shot row-14 gate: runs for fifteen real minutes"]
fn row14_fifteen_minute_truthful_load_exceeds_500_per_second_with_bounded_latency() {
    let mut harness = SustainedHarness::bootstrap();
    let engines = all_runtime_engines();
    let graph_engine = Engine::SolLiquidityGraph;
    let high_rate_contract = SOURCE_CONTRACTS
        .iter()
        .find(|contract| {
            contract.consumers.contains(&graph_engine)
                && contract.delivery == DeliverySemantics::LatestValue
                && !contract.is_mandatory()
        })
        .expect("SOL Graph has a coalescing optional source")
        .id;
    let mut next_refresh = engines
        .into_iter()
        .enumerate()
        .map(|(index, engine)| {
            let first = if matches!(engine, Engine::BtcLatencyRescue) {
                BTC_LATENCY_REFRESH
            } else {
                Duration::from_millis(100 + index as u64 * 100)
            };
            (engine, first)
        })
        .collect::<BTreeMap<_, _>>();
    let mut refresh_round = engines
        .into_iter()
        .map(|engine| (engine, 0_u64))
        .collect::<BTreeMap<_, _>>();
    let mut next_graph_decision = GRAPH_DECISION_CADENCE;
    let mut logical_admission_ns = BASE_CUT_NS + 10_000_000;
    let started = Instant::now();

    while started.elapsed() < DURATION {
        let elapsed = started.elapsed();
        for engine in engines {
            while elapsed >= next_refresh[&engine] {
                let round = refresh_round[&engine];
                for contract_id in harness.mandatory_contracts(engine, round) {
                    logical_admission_ns += CLOCK_STEP_NS;
                    harness.admit(engine, contract_id, logical_admission_ns);
                }
                harness.calculate(engine);
                *next_refresh.get_mut(&engine).expect("refresh schedule") +=
                    profile_refresh(engine);
                *refresh_round.get_mut(&engine).expect("refresh round") += 1;
            }
        }

        let desired = u64::try_from(
            elapsed.as_nanos() * u128::from(TARGET_ADMISSIONS_PER_SECOND) / 1_000_000_000_u128,
        )
        .expect("fifteen-minute admission count fits in u64");
        while harness.total_admissions() < desired {
            logical_admission_ns += CLOCK_STEP_NS;
            harness.admit(graph_engine, high_rate_contract, logical_admission_ns);
        }
        let after_work = started.elapsed();
        if after_work >= next_graph_decision {
            if harness.has_pending(graph_engine) {
                harness.calculate(graph_engine);
            }
            while next_graph_decision <= after_work {
                next_graph_decision += GRAPH_DECISION_CADENCE;
            }
        }
        thread::sleep(Duration::from_micros(200));
    }

    while harness.total_admissions() < REQUIRED_ADMISSIONS {
        logical_admission_ns += CLOCK_STEP_NS;
        harness.admit(graph_engine, high_rate_contract, logical_admission_ns);
    }
    if harness.has_pending(graph_engine) {
        harness.calculate(graph_engine);
    }

    let elapsed = started.elapsed();
    let elapsed_seconds = elapsed.as_secs_f64();
    let inputs = harness.total_inputs();
    let admissions = harness.total_admissions();
    let rate = admissions as f64 / elapsed_seconds;
    let calculations = harness.total_calculations();
    let targets = harness.total_targets();
    let actions = harness.total_actions();
    let p99_us = harness.p99_state_to_decision_us();
    let maximum_actionable_age_ns = harness.maximum_actionable_age_ns();

    for (engine, profile) in &harness.profiles {
        assert_eq!(profile.inputs, profile.admissions);
        assert!(profile.admissions > 0, "{engine:?} admitted no input");
        assert!(
            profile.calculations > 0,
            "{engine:?} performed no calculation"
        );
        assert_eq!(profile.targets, profile.calculations);
        assert_eq!(profile.actions, profile.calculations);
        println!(
            "ROW14_PROFILE engine={engine:?} inputs={} admissions={} calculations={} targets={} actions={} max_actionable_age_ns={}",
            profile.inputs,
            profile.admissions,
            profile.calculations,
            profile.targets,
            profile.actions,
            profile.maximum_actionable_age_ns
        );
    }
    assert_eq!(inputs, admissions);
    assert_eq!(harness.input_digests.len() as u64, inputs);
    println!(
        "ROW14_RESULT process_id={} elapsed_seconds={elapsed_seconds:.6} distinct_inputs={inputs} admissions={admissions} rate_per_second={rate:.6} calculations={calculations} targets={targets} actions={actions} p99_state_to_decision_us={p99_us} max_actionable_age_ns={maximum_actionable_age_ns} heartbeats=0 state_aliases=0",
        std::process::id()
    );

    assert!(elapsed >= DURATION);
    assert!(admissions >= REQUIRED_ADMISSIONS);
    assert!(rate >= 500.0, "observed admission rate was {rate:.3}/s");
    assert_eq!(targets, calculations);
    assert_eq!(actions, calculations);
    assert!(
        maximum_actionable_age_ns <= MAX_ACTIONABLE_AGE_NS,
        "maximum actionable age was {maximum_actionable_age_ns}ns"
    );
    assert!(
        p99_us < MAX_P99_STATE_TO_DECISION_US,
        "p99 state-to-decision was {p99_us}us"
    );
}

fn generated_envelope(
    contract: &'static SourceContract,
    version: u64,
    admission_ns: u64,
    snapshot: bool,
) -> SourceEnvelope<SharedPayload> {
    let frame = frame_for(contract, version, admission_ns);
    let bytes = frame.encode_for(contract.id).expect("canonical frame");
    let payload = shared_payload(bytes);
    SourceEnvelope {
        contract_id: contract.id,
        instrument_id: format!("{}-row14-instrument", contract.id),
        schema_version: u32::from(SOURCE_FRAME_SCHEMA_VERSION),
        connection_generation: 1,
        sequence: version,
        clocks: CausalClocks {
            source_event_ms: Some((frame.event_ns / 1_000_000) as i64),
            source_publication_ms: frame
                .publication_ns
                .map(|publication| (publication / 1_000_000) as i64),
            local_receive_ns: admission_ns - 2_000,
            local_retrieval_ns: admission_ns - 1_000,
            local_admission_ns: admission_ns,
        },
        payload_digest: shared_payload_digest(&payload),
        payload,
        snapshot,
        gap: false,
        parse_valid: true,
        checksum_valid: true,
    }
}

fn frame_for(contract: &SourceContract, version: u64, admission_ns: u64) -> CanonicalSourceFrame {
    let phase = (version % 97) as f64 / 96.0;
    let signed = phase.mul_add(2.0, -1.0);
    let event_ns = admission_ns - 20_000;
    let publication_ns = Some(event_ns + 1_000);
    let asset_price = match contract.asset {
        Asset::Btc | Asset::Sol => 100.0,
        Asset::Doge => 0.20,
    };
    let descriptor = || ContractDescriptor {
        generation: version,
        instrument: format!("{}-ROW14-MARKET", contract.id),
        underlying: format!("{:?}", contract.asset),
        rule_digest: [contract_byte(contract); 32],
        strike: asset_price,
        payout_dollars: 1.0,
        price_tick: 0.0001,
        quantity_increment: 0.01,
        opens_ns: 1,
        closes_ns: 10_000_000_000_000,
        settlement_ns: 10_060_000_000_000,
        active: true,
    };
    let observation = match contract.kind {
        SourceKind::Discovery => CanonicalObservation::Discovery(DiscoveryFrame {
            catalog_generation: version,
            descriptor: descriptor(),
            mapped_probability: 0.55 + 0.02 * signed,
        }),
        SourceKind::Book => {
            let contract_book = contract.benchmark_role == BenchmarkRole::ContractTruth;
            let reference_price = if contract_book { 0.50 } else { asset_price };
            let midpoint = if contract_book {
                0.50 + 0.005 * signed
            } else {
                reference_price * (1.0 + 0.0001 * signed)
            };
            let half_spread = if contract_book {
                0.02
            } else {
                reference_price * 0.001
            };
            CanonicalObservation::Book(BookFrame {
                symbol: format!("{}-ROW14-BOOK", contract.id),
                reference_price,
                bid: midpoint - half_spread,
                ask: midpoint + half_spread,
                bid_quantity: 10.0 + phase,
                ask_quantity: 11.0 + phase,
                depth_imbalance: 0.10 + 0.05 * signed,
                signed_flow: 2.0 + signed,
                uncertainty: 0.001 + 0.0002 * phase,
                contract: contract_book.then(descriptor),
            })
        }
        SourceKind::Trade => CanonicalObservation::Trade(TradeFrame {
            symbol: format!("{}-ROW14-TRADE", contract.id),
            trade_id: format!("{}-trade-{version}", contract.id),
            price: asset_price * (1.0 + 0.0002 * signed),
            quantity: 1.0 + phase,
            aggressor: if version.is_multiple_of(2) {
                AggressorSide::Buy
            } else {
                AggressorSide::Sell
            },
        }),
        SourceKind::Reference => CanonicalObservation::Reference(ReferenceFrame {
            symbol: format!("{}-ROW14-REFERENCE", contract.id),
            price: asset_price * (1.0 + 0.0002 * signed),
            confidence: 0.001 + 0.0002 * phase,
            sample_slot: Some(((contract_ordinal(contract.id) + version) % 60) as u8),
            official: true,
        }),
        SourceKind::Oracle => CanonicalObservation::Oracle(OracleFrame {
            feed_id: format!("{}-row14-feed", contract.id),
            price: asset_price * (1.0 + 0.0002 * signed),
            confidence: 0.001 + 0.0002 * phase,
            exponent: -8,
        }),
        SourceKind::Derivative => CanonicalObservation::Derivative(DerivativeFrame {
            symbol: format!("{}-ROW14-DERIVATIVE", contract.id),
            mark_price: asset_price * (1.0005 + 0.0002 * signed),
            index_price: asset_price,
            funding_rate: 0.0001 + 0.00005 * signed,
            open_interest: 10_000.0 + 100.0 * phase,
            liquidation_notional: 100.0 + 10.0 * phase,
            signed_flow: 5.0 + signed,
        }),
        SourceKind::Prediction => CanonicalObservation::Prediction(PredictionFrame {
            instrument: format!("{}-ROW14-PREDICTION", contract.id),
            probability_yes: 0.55 + 0.02 * signed,
            bid: 0.52 + 0.01 * signed,
            ask: 0.58 + 0.01 * signed,
            traded_quantity: 2.0 + phase,
        }),
        SourceKind::Basis => CanonicalObservation::Basis(BasisFrame {
            pair: format!("{}-ROW14-BASIS", contract.id),
            bid: 0.999 + 0.0002 * signed,
            ask: 1.001 + 0.0002 * signed,
            quantity: 1_000.0 + 100.0 * phase,
            confidence: 0.0002 + 0.0001 * phase,
        }),
        SourceKind::Rpc => CanonicalObservation::Rpc(RpcFrame {
            slot: 10_000 + version,
            parent_slot: 9_999 + version,
            commitment: RpcCommitment::Processed,
            value: 0.20 + 0.05 * phase,
            fork_probability: 0.05 + 0.01 * phase,
            conflict: false,
        }),
        SourceKind::Route => CanonicalObservation::Route(RouteFrame {
            route_id: format!("{}-row14-route-{version}", contract.id),
            from_asset: "SOL".to_owned(),
            to_asset: "USD".to_owned(),
            exchange_rate: 1.02 + 0.005 * signed,
            reference_rate: 1.0,
            fee_fraction: 0.001 + 0.0001 * phase,
            latency_seconds: 0.01 + 0.002 * phase,
            failure_probability: 0.01 + 0.002 * phase,
            input_quantity: 1.0,
            output_quantity: 1.01 + 0.005 * phase,
            account_mask: 1_u64 << (version % 32),
        }),
        SourceKind::NativeState => CanonicalObservation::NativeState(NativeStateFrame {
            state_id: format!("{}-row14-state", contract.id),
            value: 0.30 + 0.05 * signed,
            priority: 0.20 + 0.03 * phase,
            congestion: 0.10 + 0.02 * phase,
            leader_reliability: 0.80 - 0.03 * phase,
            conflict: false,
            quantity: 1.0 + phase,
        }),
        SourceKind::ExecutionOutcome => {
            CanonicalObservation::ExecutionOutcome(ExecutionOutcomeFrame {
                target_id: format!("{}-row14-target-{version}", contract.id),
                action_id: format!("{}-row14-action-{version}", contract.id),
                desired_quantity: 1.0 + phase,
                filled_quantity: 0.8 + 0.1 * phase,
                fee_dollars: 0.001 + 0.0002 * phase,
                realized_pnl_dollars: 0.01 + 0.002 * signed,
                decision_to_send_seconds: 0.005 + 0.001 * phase,
                send_to_ack_seconds: 0.010 + 0.002 * phase,
                success: true,
            })
        }
        SourceKind::PrivateAccount => panic!("private truth uses reconciliation"),
    };
    CanonicalSourceFrame {
        schema_version: SOURCE_FRAME_SCHEMA_VERSION,
        observation_id: format!("{}-row14-observation-{version}", contract.id),
        event_ns,
        publication_ns,
        observation,
    }
}

fn reconcile_private(
    runtime: &mut ProductionProfileRuntime,
    contract: &'static SourceContract,
    admission_ns: u64,
) {
    let payload = shared_payload(format!(
        "row14-private-snapshot:{:?}",
        runtime.profile().engine
    ));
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
            payload_digest(format!("row14:{:?}:{section:?}", runtime.profile().engine).as_bytes()),
        )
    })
    .collect::<BTreeMap<_, _>>();
    let mut snapshot = AuthoritativePrivateSnapshot {
        contract_id: contract.id,
        account_id: format!("{ACCOUNT_ID}:{:?}", runtime.profile().engine),
        connection_generation: 1,
        last_sequence: 0,
        snapshot_version: 1,
        admission_ns,
        payload_digest: [0; 32],
        payload,
        complete_sections,
        account_consistent: true,
        open_increasing_order_ids: Vec::new(),
    };
    snapshot.payload_digest = authoritative_private_snapshot_digest(&snapshot);
    runtime
        .data_plane_mut()
        .reconcile_private(snapshot)
        .expect("private bootstrap reconciliation");
}

fn lifecycle_market(engine: Engine, version: u64, cut_ns: u64) -> LifecycleMarket {
    let byte = engine_byte(engine);
    LifecycleMarket {
        version,
        event_id: format!("row14-book:{byte}:{version}"),
        market_ticker: format!("ROW14-{byte}"),
        rule_digest: [byte; 32],
        operator_limit_digest: [byte.wrapping_add(1); 32],
        admission_ns: cut_ns - 1,
        yes_ask_micros: 400_000,
        yes_bid_micros: 390_000,
        no_ask_micros: 400_000,
        no_bid_micros: 390_000,
        visible_depth_centis: 100,
        payout_micros: 1_000_000,
        entry_fee_micros: 1_000,
        future_exit_fee_micros: 1_000,
        unseen_slippage_per_contract_micros: 1_000,
        arrival_cost_per_contract_micros: 1_000,
        settlement_cost_micros: 1_000,
        cancel_remainder_per_contract_micros: 500,
        send_to_ack_q90_ns: 10_000,
        tif_timeout_ns: 10_000,
        measured_reconciliation_cost_micros: 1_000,
        measured_reconciliation_q90_ns: 10_000,
    }
}

fn contract_byte(contract: &SourceContract) -> u8 {
    contract.id.bytes().fold(17_u8, u8::wrapping_add).max(1)
}

fn contract_ordinal(contract_id: &str) -> u64 {
    contract_id.bytes().fold(0_u64, |state, byte| {
        state.wrapping_mul(131).wrapping_add(u64::from(byte))
    })
}

const fn engine_byte(engine: Engine) -> u8 {
    match engine {
        Engine::BtcLatencyRescue => 1,
        Engine::BtcIncrementalState => 2,
        Engine::BtcDualClock => 3,
        Engine::BtcExecutionOwner => 4,
        Engine::BtcFamilyFusion => 5,
        Engine::BtcOddsCatchup => 6,
        Engine::BtcReferenceDislocation => 7,
        Engine::DogeLeanForecaster => 8,
        Engine::DogeAggressiveExtremum => 9,
        Engine::SolCorrectedTransfer => 10,
        Engine::SolHybridSlot => 11,
        Engine::SolLiquidityGraph => 12,
        Engine::SolFlowExhaustion => 13,
        Engine::SolOracleImitation => 14,
    }
}

const fn profile_refresh(engine: Engine) -> Duration {
    if matches!(engine, Engine::BtcLatencyRescue) {
        BTC_LATENCY_REFRESH
    } else {
        DEFAULT_MANDATORY_REFRESH
    }
}
