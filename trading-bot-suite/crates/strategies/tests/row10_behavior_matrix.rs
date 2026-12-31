use market_data::{Engine, PayloadDigest};
use strategies::production::CoreError;
use strategies::production::btc_execution::{
    AccountSnapshotPrimitive, ActionKind, LifecycleIdentity, OrderRole, PendingIntent,
    PrivateEventKind, PrivateEventPrimitive, Side,
};
use strategies::production_lifecycle::{
    ContractState, DecisionReason, ImplementationState, LifecycleAdvanceInput, LifecycleError,
    LifecycleMarket, OptionalSourceFreshness, PrivateTruthState, ProductionLifecycleOwner,
    SettlementMode,
};
use strategies::stream_adapters::{EngineEvaluation, IncreaseReadiness};

const START_NS: u64 = 1_000_000_000;
const STEP_NS: u64 = 1_000_000;
const ACCOUNT_ID: &str = "row10-account";
const SUBACCOUNT_ID: &str = "primary";

#[test]
#[cfg(any())]
fn row10_btc_latency_behavior_matrix() {
    prove_engine(Engine::BtcLatencyRescue);
}

#[test]
fn row10_btc_incremental_behavior_matrix() {
    prove_engine(Engine::BtcIncrementalState);
}

#[test]
fn row10_btc_dual_clock_behavior_matrix() {
    prove_engine(Engine::BtcDualClock);
}

#[test]
fn row10_btc_execution_behavior_matrix() {
    prove_engine(Engine::BtcExecutionOwner);
}

#[test]
fn row10_btc_fusion_behavior_matrix() {
    prove_engine(Engine::BtcFamilyFusion);
}

#[test]
fn row10_btc_odds_behavior_matrix() {
    prove_engine(Engine::BtcOddsCatchup);
}

#[test]
fn row10_btc_reference_behavior_matrix() {
    prove_engine(Engine::BtcReferenceDislocation);
}

#[test]
fn row10_doge_lean_behavior_matrix() {
    prove_engine(Engine::DogeLeanForecaster);
}

#[test]
#[cfg(any())]
fn row10_doge_extremum_behavior_matrix() {
    prove_engine(Engine::DogeAggressiveExtremum);
}

#[test]
fn row10_sol_transfer_behavior_matrix() {
    prove_engine(Engine::SolCorrectedTransfer);
}

#[test]
fn row10_sol_hybrid_behavior_matrix() {
    prove_engine(Engine::SolHybridSlot);
}

#[test]
fn row10_sol_graph_behavior_matrix() {
    prove_engine(Engine::SolLiquidityGraph);
}

#[test]
#[cfg(any())]
fn row10_sol_flow_behavior_matrix() {
    prove_engine(Engine::SolFlowExhaustion);
}

#[test]
fn row10_sol_imitation_behavior_matrix() {
    prove_engine(Engine::SolOracleImitation);
}

fn prove_engine(engine: Engine) {
    let mut owner = owner(engine);
    let mut truth = AccountTruth::default();
    let mut cut_ns = START_NS;
    let mut revision = 1;

    let yes = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            market(engine, revision, cut_ns),
            Some(truth.snapshot(1, cut_ns - 5)),
            Vec::new(),
        ))
        .expect("causal YES evaluation");
    assert_eq!(yes.reason, DecisionReason::Candidate);
    assert_eq!(
        yes.selected_candidate.as_ref().map(|row| row.side),
        Some(Side::Yes)
    );
    assert_eq!(yes.execution.selected.kind, ActionKind::Submit);
    assert_eq!(yes.execution.selected.role, Some(OrderRole::Acquire));
    assert_eq!(yes.execution.selected.side, Some(Side::Yes));
    let yes_pending = yes.execution.pending.expect("YES acquisition intent");

    cut_ns += STEP_NS;
    revision += 1;
    let yes_fill = truth.fill(&yes_pending, cut_ns - 3);
    let acquired_yes = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            market(engine, revision, cut_ns),
            None,
            vec![yes_fill],
        ))
        .expect("authoritative YES fill");
    assert_eq!(acquired_yes.execution.actual_exposure_centis, 100);
    assert_eq!(acquired_yes.execution.selected.kind, ActionKind::Wait);
    assert_eq!(
        owner.confirmed_lifecycle().map(|row| row.side),
        Some(Side::Yes)
    );

    cut_ns += STEP_NS;
    revision += 1;
    let hold = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            market(engine, revision, cut_ns),
            None,
            Vec::new(),
        ))
        .expect("held YES reevaluation");
    assert_eq!(hold.execution.selected.kind, ActionKind::Wait);
    assert_eq!(hold.execution.actual_exposure_centis, 100);
    assert!(hold.execution.pending.is_none());

    cut_ns += STEP_NS;
    revision += 1;
    let adverse = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.28),
            market(engine, revision, cut_ns),
            None,
            Vec::new(),
        ))
        .expect("causal NO reversal evaluation");
    assert_eq!(
        adverse.selected_candidate.as_ref().map(|row| row.side),
        Some(Side::No)
    );
    assert_eq!(adverse.execution.selected.kind, ActionKind::Submit);
    assert_eq!(adverse.execution.selected.role, Some(OrderRole::Reduce));
    assert_eq!(adverse.execution.selected.side, Some(Side::Yes));
    assert_eq!(adverse.execution.actual_exposure_centis, 100);
    let reduction = adverse
        .execution
        .pending
        .expect("sell-current-position intent");

    cut_ns += STEP_NS;
    revision += 1;
    let flat_fill = truth.fill(&reduction, cut_ns - 3);
    let flat_admission_ns = flat_fill.admission_ns;
    let replacement = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.28),
            market(engine, revision, cut_ns),
            None,
            vec![flat_fill],
        ))
        .expect("private Flat then newer NO reread");
    assert_eq!(replacement.execution.actual_exposure_centis, 0);
    assert_eq!(replacement.execution.selected.kind, ActionKind::Submit);
    assert_eq!(
        replacement.execution.selected.role,
        Some(OrderRole::Acquire)
    );
    assert_eq!(replacement.execution.selected.side, Some(Side::No));
    assert!(replacement.target.admission_ns > flat_admission_ns);
    assert!(replacement.target.book_version > adverse.target.book_version);
    let no_pending = replacement
        .execution
        .pending
        .expect("replacement NO acquisition intent");

    cut_ns += STEP_NS;
    revision += 1;
    let no_fill = truth.fill(&no_pending, cut_ns - 3);
    let acquired_no = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.28),
            market(engine, revision, cut_ns),
            None,
            vec![no_fill],
        ))
        .expect("authoritative NO fill");
    assert_eq!(acquired_no.execution.actual_exposure_centis, -100);
    assert_eq!(acquired_no.execution.selected.kind, ActionKind::Wait);
    assert_eq!(
        owner.confirmed_lifecycle().map(|row| row.side),
        Some(Side::No)
    );

    cut_ns += STEP_NS;
    revision += 1;
    let before_inactive = owner.state_digest();
    let mut inactive = input(
        evaluation(engine, 1, revision, cut_ns, 0.28),
        market(engine, revision, cut_ns),
        None,
        Vec::new(),
    );
    inactive.implementation = ImplementationState::Inactive;
    assert!(matches!(
        owner.advance(inactive),
        Err(LifecycleError::Core(CoreError::Inactive))
    ));
    assert_eq!(owner.state_digest(), before_inactive);

    cut_ns += STEP_NS;
    revision += 1;
    let before_rollover = owner.state_digest();
    assert!(matches!(
        owner.advance(input(
            evaluation(engine, 2, revision, cut_ns, 0.28),
            market(engine, revision, cut_ns),
            None,
            Vec::new(),
        )),
        Err(LifecycleError::Core(CoreError::MissingMandatoryTruth))
    ));
    assert_ne!(owner.state_digest(), before_rollover);
    assert_eq!(
        owner.confirmed_lifecycle().map(|row| row.side),
        Some(Side::No),
        "rollover must retain separately owned exposure"
    );
    truth.reconciliation_generation = 2;
    truth.private_sequence = 0;

    cut_ns += STEP_NS;
    revision += 1;
    let invalid = owner
        .advance(input(
            invalid_evaluation(engine, 2, revision, cut_ns),
            market(engine, revision, cut_ns),
            Some(truth.snapshot(2, cut_ns - 5)),
            Vec::new(),
        ))
        .expect("mandatory invalidation remains reduction-capable after reconciliation");
    assert_eq!(invalid.reason, DecisionReason::MandatoryTruthInvalid);
    assert!(invalid.selected_candidate.is_none());
    assert_eq!(invalid.execution.actual_exposure_centis, -100);
    assert_eq!(invalid.execution.selected.kind, ActionKind::Submit);
    assert_eq!(invalid.execution.selected.role, Some(OrderRole::Reduce));
    assert_eq!(invalid.execution.selected.side, Some(Side::No));
    let invalidation_reduction = invalid
        .execution
        .pending
        .expect("mandatory invalidation reduction intent");

    cut_ns += STEP_NS;
    revision += 1;
    let invalidation_flat = truth.fill(&invalidation_reduction, cut_ns - 3);
    let invalid_flat = owner
        .advance(input(
            invalid_evaluation(engine, 2, revision, cut_ns),
            market(engine, revision, cut_ns),
            None,
            vec![invalidation_flat],
        ))
        .expect("mandatory invalidation reaches authoritative Flat");
    assert_eq!(invalid_flat.execution.actual_exposure_centis, 0);
    assert_eq!(truth.exposure_centis, 0);

    prove_expiry_and_realization(engine, cut_ns + 20 * STEP_NS, revision + 20);
    prove_costs_to_flat(engine, cut_ns + 40 * STEP_NS, revision + 40);
    prove_optional_decay(engine, cut_ns + 60 * STEP_NS, revision + 60);
}

fn prove_expiry_and_realization(engine: Engine, mut cut_ns: u64, mut revision: u64) {
    let mut owner = owner(engine);
    let mut truth = AccountTruth::default();
    let acquire = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            market(engine, revision, cut_ns),
            Some(truth.snapshot(1, cut_ns - 5)),
            Vec::new(),
        ))
        .expect("expiry fixture acquisition");
    let pending = acquire
        .execution
        .pending
        .expect("expiry acquisition intent");
    cut_ns += STEP_NS;
    revision += 1;
    let fill = truth.fill(&pending, cut_ns - 3);
    owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            market(engine, revision, cut_ns),
            None,
            vec![fill],
        ))
        .expect("expiry fixture authoritative acquisition");
    let expiry_ns = owner
        .confirmed_lifecycle()
        .expect("confirmed expiry lifecycle")
        .expiry_ns;
    cut_ns = expiry_ns;
    revision += 1;
    let expiry = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            market(engine, revision, cut_ns),
            None,
            Vec::new(),
        ))
        .expect("expiry must produce an executable reduction");
    assert_eq!(expiry.reason, DecisionReason::Expiry);
    assert_eq!(expiry.execution.selected.kind, ActionKind::Submit);
    assert_eq!(expiry.execution.selected.role, Some(OrderRole::Reduce));
    let reduction = expiry.execution.pending.expect("expiry reduction intent");
    cut_ns += STEP_NS;
    revision += 1;
    let fill = truth.fill(&reduction, cut_ns - 3);
    let realized = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            market(engine, revision, cut_ns),
            None,
            vec![fill],
        ))
        .expect("expiry reduction reaches authoritative Flat");
    assert_eq!(realized.execution.actual_exposure_centis, 0);
    assert_eq!(truth.exposure_centis, 0);
}

fn prove_costs_to_flat(engine: Engine, cut_ns: u64, revision: u64) {
    let mut owner = owner(engine);
    let truth = AccountTruth::default();
    let mut costly_market = market(engine, revision, cut_ns);
    costly_market.arrival_cost_per_contract_micros = 500_000;
    let costly = owner
        .advance(input(
            evaluation(engine, 1, revision, cut_ns, 0.72),
            costly_market,
            Some(truth.snapshot(1, cut_ns - 5)),
            Vec::new(),
        ))
        .expect("sufficient cost must produce Flat");
    assert_eq!(costly.reason, DecisionReason::CostsToFlat);
    assert!(costly.selected_candidate.is_none());
    assert_eq!(costly.target.candidate.desired_exposure_centis, 0);
    assert_eq!(costly.execution.selected.kind, ActionKind::Wait);
    assert!(costly.execution.pending.is_none());
}

fn prove_optional_decay(engine: Engine, cut_ns: u64, revision: u64) {
    let mut owner = owner(engine);
    let truth = AccountTruth::default();
    let mut decayed = input(
        evaluation(engine, 1, revision, cut_ns, 0.72),
        market(engine, revision, cut_ns),
        Some(truth.snapshot(1, cut_ns - 5)),
        Vec::new(),
    );
    decayed.optional_source = Some(OptionalSourceFreshness {
        age_ns: 80_000_000_000,
        half_life_ns: 1_000_000_000,
    });
    let decision = owner
        .advance(decayed)
        .expect("optional evidence decays without invalidating mandatory truth");
    assert_eq!(decision.reason, DecisionReason::OptionalDecayToFlat);
    assert!(decision.optional_decay_factor < 1e-20);
    assert!(decision.selected_candidate.is_none());
    assert_eq!(decision.target.candidate.desired_exposure_centis, 0);
    assert_eq!(decision.execution.selected.kind, ActionKind::Wait);
}

fn owner(engine: Engine) -> ProductionLifecycleOwner {
    ProductionLifecycleOwner::new(engine, ACCOUNT_ID, SUBACCOUNT_ID, 100)
        .expect("valid row-10 lifecycle owner")
}

fn input(
    evaluation: EngineEvaluation,
    market: LifecycleMarket,
    snapshot: Option<AccountSnapshotPrimitive>,
    private_events: Vec<PrivateEventPrimitive>,
) -> LifecycleAdvanceInput {
    LifecycleAdvanceInput {
        evaluation,
        market,
        snapshot,
        private_events,
        optional_source: None,
        settlement_mode: SettlementMode::CatchUpOnly,
        contract_state: ContractState::Open,
        private_state: PrivateTruthState::Ready,
        implementation: ImplementationState::Active,
    }
}

fn evaluation(
    engine: Engine,
    generation: u64,
    revision: u64,
    cut_ns: u64,
    probability_yes: f64,
) -> EngineEvaluation {
    let forecast_values = terminal(engine, probability_yes);
    let digest = digest(engine, generation, revision, probability_yes);
    EngineEvaluation {
        engine,
        contract_generation: generation,
        target_generation: revision,
        cut_ns,
        readiness: IncreaseReadiness::Ready,
        invalid_contracts: Vec::new(),
        intermediates: Vec::new(),
        forecast_values,
        forecast_digest: digest,
        candidate_digest: digest,
    }
}

fn invalid_evaluation(
    engine: Engine,
    generation: u64,
    revision: u64,
    cut_ns: u64,
) -> EngineEvaluation {
    let digest = digest(engine, generation, revision, 0.5);
    EngineEvaluation {
        engine,
        contract_generation: generation,
        target_generation: revision,
        cut_ns,
        readiness: IncreaseReadiness::InvalidMandatoryTruth,
        invalid_contracts: vec!["MANDATORY"],
        intermediates: Vec::new(),
        forecast_values: Vec::new(),
        forecast_digest: digest,
        candidate_digest: digest,
    }
}

fn terminal(engine: Engine, probability_yes: f64) -> Vec<f64> {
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
            values[2] = if probability_yes > 0.5 { 100.0 } else { -100.0 };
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
            values[7] = probability_yes;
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
            values[4] = probability_yes;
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
            values[0] = probability_yes;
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
        event_id: format!("book:{byte}:{version}"),
        market_ticker: format!("ROW10-{byte}"),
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
    reconciliation_generation: u64,
}

impl AccountTruth {
    fn snapshot(&self, generation: u64, admission_ns: u64) -> AccountSnapshotPrimitive {
        AccountSnapshotPrimitive {
            snapshot_id: format!("snapshot:{generation}:{admission_ns}"),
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
            event_id: format!(
                "fill:{}:{}:{}",
                pending.lifecycle.generation, self.private_sequence, pending.intent_id
            ),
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
            reconciliation_generation: self.reconciliation_generation.max(1),
            truth_complete: true,
            ambiguous: false,
            acknowledgement_ns: admission_ns - 1,
            admission_ns,
        }
    }
}

fn digest(engine: Engine, generation: u64, revision: u64, probability_yes: f64) -> PayloadDigest {
    let mut digest = [0_u8; 32];
    digest[0] = engine_byte(engine);
    digest[1..9].copy_from_slice(&generation.to_be_bytes());
    digest[9..17].copy_from_slice(&revision.to_be_bytes());
    digest[17..25].copy_from_slice(&probability_yes.to_bits().to_be_bytes());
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
