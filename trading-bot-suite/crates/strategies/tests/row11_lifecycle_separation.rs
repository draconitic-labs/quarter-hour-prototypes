use market_data::{Engine, PayloadDigest};
use strategies::production::btc_execution::{
    AccountSnapshotPrimitive, ActionKind, LifecycleIdentity, OrderRole, PendingIntent,
    PrivateEventKind, PrivateEventPrimitive, Side,
};
use strategies::production_lifecycle::{
    ContractState, ForecastSurface, ImplementationState, LifecycleAdvanceInput, LifecycleClass,
    LifecycleMarket, PrivateTruthState, ProductionLifecycleOwner, SettlementMode,
    SettlementValuation,
};
use strategies::stream_adapters::{EngineEvaluation, IncreaseReadiness};

const START_NS: u64 = 20_000_000_000;
const STEP_NS: u64 = 1_000_000;
const SETTLEMENT_NS: u64 = START_NS + 60_000_000_000;
const ACCOUNT_ID: &str = "row11-account";
const SUBACCOUNT_ID: &str = "primary";

#[test]
#[cfg(any())]
fn row11_btc_latency_lifecycle_separation() {
    prove_engine(Engine::BtcLatencyRescue);
}

#[test]
fn row11_btc_incremental_lifecycle_separation() {
    prove_engine(Engine::BtcIncrementalState);
}

#[test]
fn row11_btc_dual_clock_lifecycle_separation() {
    prove_engine(Engine::BtcDualClock);
}

#[test]
fn row11_btc_execution_lifecycle_separation() {
    prove_engine(Engine::BtcExecutionOwner);
}

#[test]
fn row11_btc_fusion_lifecycle_separation() {
    prove_engine(Engine::BtcFamilyFusion);
}

#[test]
fn row11_btc_odds_lifecycle_separation() {
    prove_engine(Engine::BtcOddsCatchup);
}

#[test]
fn row11_btc_reference_lifecycle_separation() {
    prove_engine(Engine::BtcReferenceDislocation);
}

#[test]
fn row11_doge_lean_lifecycle_separation() {
    prove_engine(Engine::DogeLeanForecaster);
}

#[test]
#[cfg(any())]
fn row11_doge_extremum_lifecycle_separation() {
    prove_engine(Engine::DogeAggressiveExtremum);
}

#[test]
fn row11_sol_transfer_lifecycle_separation() {
    prove_engine(Engine::SolCorrectedTransfer);
}

#[test]
fn row11_sol_hybrid_lifecycle_separation() {
    prove_engine(Engine::SolHybridSlot);
}

#[test]
fn row11_sol_graph_lifecycle_separation() {
    prove_engine(Engine::SolLiquidityGraph);
}

#[test]
#[cfg(any())]
fn row11_sol_flow_lifecycle_separation() {
    prove_engine(Engine::SolFlowExhaustion);
}

#[test]
fn row11_sol_imitation_lifecycle_separation() {
    prove_engine(Engine::SolOracleImitation);
}

fn prove_engine(engine: Engine) {
    let base_evaluation = evaluation(engine, 1, 1, START_NS, 0.72, 0.05);
    let poisoned_settlement = evaluation(engine, 1, 1, START_NS, 0.72, 0.99);
    let base_market = market(engine, 1, START_NS);
    let catchup_surface =
        ForecastSurface::decode(&base_evaluation, &base_market).expect("CatchUp surface");
    let poisoned_surface = ForecastSurface::decode(&poisoned_settlement, &base_market)
        .expect("settlement-poisoned CatchUp surface");
    assert!(
        catchup_surface
            .candidates
            .iter()
            .all(|row| row.lifecycle == LifecycleClass::CatchUp),
        "terminal decoding must never manufacture Settle"
    );
    assert_eq!(
        catchup_surface.candidates, poisoned_surface.candidates,
        "settlement-only terminal bytes leaked into CatchUp valuation/provenance"
    );

    let mut owner = ProductionLifecycleOwner::new(engine, ACCOUNT_ID, SUBACCOUNT_ID, 100)
        .expect("valid row-11 owner");
    let mut truth = AccountTruth::default();
    let mut cut_ns = START_NS;
    let mut revision = 1;

    let catchup = owner
        .advance(input(
            base_evaluation,
            base_market,
            Some(truth.snapshot(1, cut_ns - 5)),
            Vec::new(),
            SettlementMode::CatchUpOnly,
        ))
        .expect("CatchUp-only acquisition");
    assert_eq!(
        catchup.selected_candidate.as_ref().map(|row| row.lifecycle),
        Some(LifecycleClass::CatchUp)
    );
    assert!(
        catchup
            .target
            .candidate
            .lifecycle
            .lifecycle_id
            .contains("CATCHUP")
    );
    let catchup_intent = catchup.execution.pending.expect("CatchUp intent");

    cut_ns += STEP_NS;
    revision += 1;
    let fill = truth.fill(&catchup_intent, cut_ns - 3);
    let held = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72, 0.99),
            market(engine, revision, cut_ns),
            None,
            vec![fill],
            SettlementMode::CatchUpOnly,
        ))
        .expect("held CatchUp");
    assert_eq!(held.execution.actual_exposure_centis, 100);
    assert_eq!(held.execution.selected.kind, ActionKind::Wait);
    let held_lifecycle = owner
        .confirmed_lifecycle()
        .expect("authoritative held CatchUp")
        .clone();
    assert!(held_lifecycle.lifecycle_id.contains("CATCHUP"));

    cut_ns += STEP_NS;
    revision += 1;
    let settlement = settlement(engine);
    let handoff = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72, 0.01),
            market(engine, revision, cut_ns),
            None,
            Vec::new(),
            SettlementMode::CatchUpAndSettle(settlement.clone()),
        ))
        .expect("Settle can challenge only through typed settlement truth");
    assert_eq!(
        handoff.selected_candidate.as_ref().map(|row| row.lifecycle),
        Some(LifecycleClass::Settle)
    );
    assert_eq!(handoff.execution.actual_exposure_centis, 100);
    assert_eq!(handoff.execution.selected.kind, ActionKind::Submit);
    assert_eq!(handoff.execution.selected.role, Some(OrderRole::Reduce));
    assert_eq!(handoff.execution.selected.side, Some(Side::Yes));
    assert_eq!(owner.confirmed_lifecycle(), Some(&held_lifecycle));
    let reduction = handoff
        .execution
        .pending
        .expect("CatchUp-to-Settle reduction intent");
    assert!(reduction.lifecycle.lifecycle_id.contains("SETTLE"));

    cut_ns += STEP_NS;
    revision += 1;
    let flat_fill = truth.fill(&reduction, cut_ns - 3);
    let flat_admission_ns = flat_fill.admission_ns;
    let replacement = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72, 0.99),
            market(engine, revision, cut_ns),
            None,
            vec![flat_fill],
            SettlementMode::CatchUpAndSettle(settlement.clone()),
        ))
        .expect("private Flat plus newer Settle reread");
    assert_eq!(replacement.execution.actual_exposure_centis, 0);
    assert_eq!(replacement.execution.selected.kind, ActionKind::Submit);
    assert_eq!(
        replacement.execution.selected.role,
        Some(OrderRole::Acquire)
    );
    assert_eq!(replacement.execution.selected.side, Some(Side::Yes));
    assert!(replacement.target.admission_ns > flat_admission_ns);
    assert!(replacement.target.book_version > handoff.target.book_version);
    assert_eq!(replacement.target.candidate.lifecycle, reduction.lifecycle);
    let settle_intent = replacement
        .execution
        .pending
        .expect("new Settle acquisition intent");
    assert!(settle_intent.lifecycle.lifecycle_id.contains("SETTLE"));

    cut_ns += STEP_NS;
    revision += 1;
    let settle_fill = truth.fill(&settle_intent, cut_ns - 3);
    let settled_lifecycle = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72, 0.50),
            market(engine, revision, cut_ns),
            None,
            vec![settle_fill],
            SettlementMode::CatchUpAndSettle(settlement),
        ))
        .expect("authoritative Settle acquisition");
    assert_eq!(settled_lifecycle.execution.actual_exposure_centis, 100);
    assert_eq!(settled_lifecycle.execution.selected.kind, ActionKind::Wait);
    assert_eq!(owner.confirmed_lifecycle(), Some(&settle_intent.lifecycle));
    assert_ne!(held_lifecycle, settle_intent.lifecycle);
}

fn input(
    evaluation: EngineEvaluation,
    market: LifecycleMarket,
    snapshot: Option<AccountSnapshotPrimitive>,
    private_events: Vec<PrivateEventPrimitive>,
    settlement_mode: SettlementMode,
) -> LifecycleAdvanceInput {
    LifecycleAdvanceInput {
        evaluation,
        market,
        snapshot,
        private_events,
        optional_source: None,
        settlement_mode,
        contract_state: ContractState::Open,
        private_state: PrivateTruthState::Ready,
        implementation: ImplementationState::Active,
    }
}

fn settlement(engine: Engine) -> SettlementValuation {
    SettlementValuation {
        geometry_generation: 1,
        geometry_digest: [engine_byte(engine); 32],
        settlement_ns: SETTLEMENT_NS,
        probability_yes: 0.90,
        uncertainty_probability: 0.01,
    }
}

fn evaluation(
    engine: Engine,
    generation: u64,
    revision: u64,
    cut_ns: u64,
    probability_yes: f64,
    settlement_probability_yes: f64,
) -> EngineEvaluation {
    let digest = digest(
        engine,
        generation,
        revision,
        probability_yes,
        settlement_probability_yes,
    );
    EngineEvaluation {
        engine,
        contract_generation: generation,
        target_generation: revision,
        cut_ns,
        readiness: IncreaseReadiness::Ready,
        invalid_contracts: Vec::new(),
        intermediates: Vec::new(),
        forecast_values: terminal(engine, probability_yes, settlement_probability_yes),
        forecast_digest: digest,
        candidate_digest: digest,
    }
}

fn terminal(engine: Engine, probability_yes: f64, settlement_probability_yes: f64) -> Vec<f64> {
    let probability_no = 1.0 - probability_yes;
    let bid_yes = (probability_yes - 0.01).clamp(0.001, 0.999);
    let bid_no = (probability_no - 0.01).clamp(0.001, 0.999);
    match engine {
        Engine::BtcLatencyRescue => {
            let mut values = vec![0.0, bid_yes, bid_no, 0.01];
            values.extend([0.0; 12]);
            values
        }
        Engine::BtcIncrementalState => vec![100.0, probability_yes, 0.0, 0.0],
        Engine::BtcDualClock => vec![
            0.0,
            0.0,
            0.0,
            0.0,
            0.01,
            0.0,
            probability_yes,
            0.01,
            0.0,
            0.0,
            0.0,
            probability_yes,
            0.01,
            0.0,
            0.0,
        ],
        Engine::BtcExecutionOwner => {
            let mut values = vec![0.0; 12];
            values[2] = 100.0;
            values
        }
        Engine::BtcFamilyFusion => vec![
            0.0,
            0.0,
            0.01,
            0.01,
            logit(probability_yes),
            0.0,
            probability_yes,
            0.01,
            0.0,
            probability_yes,
            0.01,
        ],
        Engine::BtcOddsCatchup => {
            let mut values = vec![0.0; 24];
            values[7] = settlement_probability_yes;
            values[8] = 0.01;
            for start in [14, 19] {
                values[start + 1] = probability_yes;
                values[start + 2] = bid_yes;
                values[start + 3] = bid_no;
                values[start + 4] = 0.01;
            }
            values
        }
        Engine::BtcReferenceDislocation => {
            let mut values = vec![0.0; 25];
            values[4] = settlement_probability_yes;
            values[5] = 0.01;
            for start in [7, 13, 19] {
                values[start + 2] = probability_yes;
                values[start + 3] = bid_yes;
                values[start + 4] = bid_no;
                values[start + 5] = 0.01;
            }
            values
        }
        Engine::DogeLeanForecaster => {
            let mut values = vec![0.0; 24];
            for start in [12, 15] {
                values[start + 1] = probability_yes;
                values[start + 2] = 0.01;
            }
            for start in [18, 21] {
                values[start + 1] = probability_no;
                values[start + 2] = 0.01;
            }
            values
        }
        Engine::DogeAggressiveExtremum => {
            let mut values = vec![0.0; 30];
            for start in [15, 20, 25] {
                values[start + 1] = probability_yes;
                values[start + 2] = probability_no;
                values[start + 3] = 0.01;
            }
            values
        }
        Engine::SolCorrectedTransfer => {
            let mut values = vec![0.0; 81];
            values[0] = settlement_probability_yes;
            values[72] = bid_yes;
            values[73] = 0.01;
            values[78] = bid_no;
            values[79] = 0.01;
            values
        }
        Engine::SolHybridSlot => {
            let mut values = vec![0.0; 15];
            for start in [0, 5, 10] {
                values[start] = probability_yes;
                values[start + 1] = probability_no;
                values[start + 2] = bid_yes;
                values[start + 3] = bid_no;
                values[start + 4] = 0.01;
            }
            values
        }
        Engine::SolLiquidityGraph => {
            let delta = logit(probability_yes) - logit(0.395);
            let mut values = vec![0.0; 29];
            for start in [20, 23, 26] {
                values[start] = delta;
                values[start + 1] = 0.01;
                values[start + 2] = delta - 0.01;
            }
            values
        }
        Engine::SolFlowExhaustion => {
            let delta = logit(probability_yes) - logit(0.395);
            let mut values = vec![0.0; 64];
            values[61..64].fill(delta);
            values
        }
        Engine::SolOracleImitation => {
            let mut values = vec![0.0; 69];
            for start in [51, 57, 63] {
                values[start] = probability_yes;
                values[start + 1] = probability_no;
                values[start + 2] = bid_yes;
                values[start + 3] = bid_no;
                values[start + 4] = 0.01;
            }
            values
        }
    }
}

fn market(engine: Engine, version: u64, cut_ns: u64) -> LifecycleMarket {
    let byte = engine_byte(engine);
    LifecycleMarket {
        version,
        event_id: format!("row11-book:{byte}:{version}"),
        market_ticker: format!("ROW11-{byte}"),
        rule_digest: [byte; 32],
        operator_limit_digest: [byte.wrapping_add(1); 32],
        admission_ns: cut_ns - 2,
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

#[derive(Debug, Default)]
struct AccountTruth {
    exposure_centis: i64,
    cumulative_cash_micros: i64,
    cumulative_fees_micros: i64,
    lifecycle: Option<LifecycleIdentity>,
    private_sequence: u64,
}

impl AccountTruth {
    fn snapshot(&self, generation: u64, admission_ns: u64) -> AccountSnapshotPrimitive {
        AccountSnapshotPrimitive {
            snapshot_id: format!("row11-snapshot:{generation}:{admission_ns}"),
            account_id: ACCOUNT_ID.to_owned(),
            subaccount_id: SUBACCOUNT_ID.to_owned(),
            generation,
            admission_ns,
            complete: true,
            exposure_centis: self.exposure_centis,
            cumulative_cash_micros: self.cumulative_cash_micros,
            cumulative_fees_micros: self.cumulative_fees_micros,
            lifecycle: self.lifecycle.clone(),
            open_orders: Vec::new(),
        }
    }

    fn fill(&mut self, pending: &PendingIntent, admission_ns: u64) -> PrivateEventPrimitive {
        self.private_sequence += 1;
        let signed_quantity = match (pending.side, pending.role) {
            (Side::Yes, OrderRole::Acquire) | (Side::No, OrderRole::Reduce) => {
                pending.requested_centis
            }
            (Side::No, OrderRole::Acquire) | (Side::Yes, OrderRole::Reduce) => {
                -pending.requested_centis
            }
        };
        self.exposure_centis += signed_quantity;
        let notional_micros = pending.requested_centis * pending.limit_price_micros / 100;
        self.cumulative_cash_micros += match pending.role {
            OrderRole::Acquire => -notional_micros,
            OrderRole::Reduce => notional_micros,
        };
        if self.exposure_centis == 0 {
            self.lifecycle = None;
        } else if pending.role == OrderRole::Acquire {
            self.lifecycle = Some(pending.lifecycle.clone());
        }
        PrivateEventPrimitive {
            event_id: format!("row11-fill:{}:{}", self.private_sequence, pending.intent_id),
            contract_generation: pending.lifecycle.generation,
            account_id: ACCOUNT_ID.to_owned(),
            subaccount_id: SUBACCOUNT_ID.to_owned(),
            connection_generation: 1,
            sequence: self.private_sequence,
            kind: PrivateEventKind::Fill,
            intent_id: pending.intent_id.clone(),
            order_id: pending.order_id.clone(),
            client_id: pending.client_id.clone(),
            side: pending.side,
            role: pending.role,
            requested_centis: pending.requested_centis,
            filled_centis: pending.requested_centis,
            remaining_centis: 0,
            fill_price_micros: pending.limit_price_micros,
            signed_fee_micros: 0,
            authoritative_exposure_centis: self.exposure_centis,
            cumulative_cash_micros: self.cumulative_cash_micros,
            cumulative_fees_micros: self.cumulative_fees_micros,
            reconciliation_generation: 1,
            truth_complete: true,
            ambiguous: false,
            acknowledgement_ns: admission_ns - 1,
            admission_ns,
        }
    }
}

fn digest(
    engine: Engine,
    generation: u64,
    revision: u64,
    probability_yes: f64,
    settlement_probability_yes: f64,
) -> PayloadDigest {
    let mut digest = [0_u8; 32];
    digest[0] = engine_byte(engine);
    digest[1..9].copy_from_slice(&generation.to_be_bytes());
    digest[9..17].copy_from_slice(&revision.to_be_bytes());
    digest[17..25].copy_from_slice(&probability_yes.to_bits().to_be_bytes());
    digest[25..].copy_from_slice(&settlement_probability_yes.to_bits().to_be_bytes()[1..]);
    digest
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

fn logit(probability: f64) -> f64 {
    (probability / (1.0 - probability)).ln()
}
