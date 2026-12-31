use kalshi_hype_dual_momentum_bot::{
    domain::{ContractSide, OrderAction},
    intent_contract::{
        build_multi_flip_trace, build_reference_cycle, ContextEvidenceKind, ExtremumIdentity,
        ExtremumKind, IntentContract, IntentContractError, LegDirection, ReferenceCycleStep,
        ResumedContinuationLabel, TargetTransition,
    },
};
use rust_decimal::{prelude::Signed, Decimal};

fn assert_reference_cycle(starting_side: ContractSide) {
    let trace = build_reference_cycle(starting_side);
    assert_eq!(trace.starting_side, starting_side);
    assert_ne!(trace.completed_leg_id, trace.flip_leg_id);

    let targets = trace
        .steps
        .iter()
        .filter_map(|step| match step {
            ReferenceCycleStep::Target(target) => Some(target),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(targets.len(), 2);
    assert_eq!(targets[0].direction.contract_side(), starting_side);
    assert_eq!(
        targets[1].direction.contract_side(),
        starting_side.opposite()
    );
    assert_eq!(targets[1].transition, TargetTransition::PairedFlip);
    assert_eq!(targets[1].supersedes_version, Some(targets[0].version));
    assert_eq!(targets[0].signed_contracts.signum(), starting_side.sign());
    assert_eq!(
        targets[1].signed_contracts.signum(),
        starting_side.opposite().sign()
    );

    let orders = trace
        .steps
        .iter()
        .filter_map(|step| match step {
            ReferenceCycleStep::Order(order) => Some(order),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(orders.len(), 3);
    assert_eq!(
        (orders[0].side, orders[0].action),
        (starting_side, OrderAction::Buy)
    );
    assert_eq!(
        (orders[1].side, orders[1].action),
        (starting_side, OrderAction::Sell)
    );
    assert_eq!(
        (orders[2].side, orders[2].action),
        (starting_side.opposite(), OrderAction::Buy)
    );
    assert_eq!(orders[0].price_dollars, Decimal::new(32, 2));
    assert_eq!(orders[1].price_dollars, Decimal::new(60, 2));
    assert_eq!(orders[2].price_dollars, Decimal::new(40, 2));

    let fills = trace
        .steps
        .iter()
        .filter(|step| matches!(step, ReferenceCycleStep::Fill(_)))
        .count();
    assert_eq!(fills, 3);
    assert!(trace.steps.iter().any(|step| matches!(
        step,
        ReferenceCycleStep::HeldThroughContinuation { side } if *side == starting_side
    )));

    let ledger = trace.steps.iter().find_map(|step| match step {
        ReferenceCycleStep::Ledger(entry) => Some(entry),
        _ => None,
    });
    let ledger = ledger.expect("completed side must have a realized ledger entry");
    assert_eq!(ledger.completed_side, starting_side);
    assert_eq!(ledger.gross_pnl_dollars, Decimal::new(28, 2));
    assert_eq!(ledger.fee_cost_dollars, Decimal::new(2, 2));
    assert_eq!(ledger.net_realized_pnl_dollars, Decimal::new(26, 2));
}

#[test]
fn no_reference_cycle_traces_entry_hold_exit_flip_and_ledger() {
    assert_reference_cycle(ContractSide::No);
}

#[test]
fn yes_reference_cycle_is_the_exact_side_mirror() {
    assert_reference_cycle(ContractSide::Yes);
    let yes = build_reference_cycle(ContractSide::Yes);
    let no = build_reference_cycle(ContractSide::No);
    assert_eq!(yes.steps.len(), no.steps.len());
    let yes_ledger = yes.steps.iter().find_map(|step| match step {
        ReferenceCycleStep::Ledger(entry) => Some(entry),
        _ => None,
    });
    let no_ledger = no.steps.iter().find_map(|step| match step {
        ReferenceCycleStep::Ledger(entry) => Some(entry),
        _ => None,
    });
    assert_eq!(
        yes_ledger.unwrap().gross_pnl_dollars,
        no_ledger.unwrap().gross_pnl_dollars
    );
    assert_eq!(
        yes_ledger.unwrap().net_realized_pnl_dollars,
        no_ledger.unwrap().net_realized_pnl_dollars
    );
}

#[test]
fn startup_is_uninitialized_and_has_no_arbitrary_side() {
    let mut contract = IntentContract::new("generation-startup");
    assert!(contract.is_uninitialized());
    assert!(contract.current_target().is_none());
    assert_eq!(
        contract.apply_context(
            ContextEvidenceKind::FairValue,
            Decimal::ONE,
            Decimal::new(5, 1)
        ),
        Err(IntentContractError::UninitializedLeg)
    );
    let target = contract
        .initialize(LegDirection::No, Decimal::ONE, Decimal::new(5, 1))
        .unwrap();
    assert_eq!(target.signed_contracts, -Decimal::ONE);
}

#[test]
fn multiple_flips_and_same_side_reentry_keep_distinct_leg_identity() {
    let trace = build_multi_flip_trace();
    assert_eq!(trace.targets.len(), 6);
    assert!(trace
        .targets
        .iter()
        .all(|target| target.market_generation == trace.market_generation));
    assert_eq!(
        trace
            .targets
            .iter()
            .map(|target| target.direction)
            .collect::<Vec<_>>(),
        vec![
            LegDirection::No,
            LegDirection::Yes,
            LegDirection::No,
            LegDirection::Yes,
            LegDirection::No,
            LegDirection::Yes,
        ]
    );
    let ids = trace
        .targets
        .iter()
        .map(|target| target.active_leg_id)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids.len(), trace.targets.len());
    for pair in trace.targets.windows(2) {
        assert_eq!(pair[1].supersedes_version, Some(pair[0].version));
    }
    let no_reentries = trace
        .targets
        .iter()
        .filter(|target| target.direction == LegDirection::No)
        .map(|target| target.active_leg_id)
        .collect::<std::collections::BTreeSet<_>>();
    let yes_reentries = trace
        .targets
        .iter()
        .filter(|target| target.direction == LegDirection::Yes)
        .map(|target| target.active_leg_id)
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(no_reentries.len(), 3);
    assert_eq!(yes_reentries.len(), 3);

    let mut nested = IntentContract::new("generation-nested");
    let parent = nested
        .initialize(LegDirection::Yes, Decimal::ONE, Decimal::new(5, 1))
        .unwrap();
    let child = nested
        .begin_reversal_attempt(LegDirection::No, Decimal::ONE, Decimal::new(6, 1))
        .unwrap();
    nested.confirm_reversal().unwrap();
    let reentry = nested
        .return_to_parent(Decimal::ONE, Decimal::new(8, 1))
        .unwrap();
    assert_eq!(reentry.direction, LegDirection::Yes);
    assert_eq!(reentry.transition, TargetTransition::SameSideReentry);
    assert_ne!(reentry.active_leg_id, parent.active_leg_id);
    assert_ne!(reentry.active_leg_id, child.active_leg_id);
    assert_eq!(reentry.parent_leg_id, Some(parent.active_leg_id));

    let first_extremum = ExtremumIdentity {
        market_generation: "generation-nested".into(),
        scale_ms: 1_000,
        source_sequence: 10,
        kind: ExtremumKind::LocalLow,
    };
    let distinct_same_kind = ExtremumIdentity {
        source_sequence: 20,
        ..first_extremum.clone()
    };
    assert!(nested.register_extremum(first_extremum.clone()));
    assert!(!nested.register_extremum(first_extremum));
    assert!(nested.register_extremum(distinct_same_kind));
}

fn assert_failed_turn(prior: LegDirection, continuation_label: ResumedContinuationLabel) {
    let mut contract = IntentContract::new(format!("failed-{prior:?}"));
    contract
        .initialize(prior, Decimal::ONE, Decimal::new(5, 1))
        .unwrap();
    assert_eq!(
        contract.resumed_continuation(prior, continuation_label, Decimal::ONE, Decimal::ONE),
        Err(IntentContractError::MissingReversalAttempt)
    );
    let attempted = contract
        .begin_reversal_attempt(prior.opposite(), Decimal::ONE, Decimal::new(8, 1))
        .unwrap();
    let recovered = contract
        .resumed_continuation(prior, continuation_label, Decimal::ONE, Decimal::ONE)
        .unwrap();
    assert_eq!(recovered.direction, prior);
    assert_eq!(recovered.transition, TargetTransition::StopFlip);
    assert_eq!(recovered.supersedes_version, Some(attempted.version));
    let memory = contract.stop_flip_memory().unwrap();
    assert_eq!(memory.resumed_direction, prior);
    assert_eq!(memory.continuation_label, continuation_label);
    assert_eq!(memory.superseded_target_version, attempted.version);
    assert_eq!(memory.recovery_target_version, recovered.version);
    assert!(contract.reversal_attempt().is_none());
}

#[test]
fn failed_bottom_requires_attempt_then_labels_resumed_down_and_stop_flips_yes() {
    assert_failed_turn(LegDirection::Yes, ResumedContinuationLabel::ResumedDown);
}

#[test]
fn failed_top_requires_attempt_then_labels_resumed_up_and_stop_flips_no() {
    assert_failed_turn(LegDirection::No, ResumedContinuationLabel::ResumedUp);
}

#[test]
fn context_and_optional_models_cannot_write_or_veto_sign() {
    let mut contract = IntentContract::new("generation-anti-drift");
    contract
        .initialize(LegDirection::No, Decimal::new(8, 1), Decimal::new(5, 1))
        .unwrap();
    let kinds = [
        ContextEvidenceKind::FairValue,
        ContextEvidenceKind::SettlementProbability,
        ContextEvidenceKind::SourceLead,
        ContextEvidenceKind::OptionalSourceAbsent,
        ContextEvidenceKind::SpecialistOutput,
        ContextEvidenceKind::ModelPromotion,
        ContextEvidenceKind::SpreadDepthFees,
    ];
    for (index, kind) in kinds.into_iter().enumerate() {
        let amplitude = Decimal::new((index + 1) as i64, 1);
        let target = contract
            .apply_context(kind, amplitude, Decimal::new(4, 1))
            .unwrap();
        assert_eq!(target.direction, LegDirection::No);
        assert!(target.signed_contracts < Decimal::ZERO);
        assert_eq!(target.signed_contracts.abs(), amplitude);
        assert_eq!(target.transition, TargetTransition::AdjustMagnitude);
    }
}
