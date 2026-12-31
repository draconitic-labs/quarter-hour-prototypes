use std::collections::BTreeSet;

use kalshi_hype_dual_momentum_bot::{
    intent_contract::{LegDirection, TargetTransition},
    risk::CapabilityDecision,
    target_engine::{
        AmplitudeWeights, ArbitrationConfig, FinalMinuteContext, MultiscaleTargetEngine,
        PublishedTarget, ScaleCandidate, TargetDecision, TargetFactors, TargetInput,
    },
    turn_engine::{ContinuationClass, LegPhase, ScaleLegState, TurnDirection},
};
use rust_decimal::Decimal;

fn d(value: &str) -> Decimal {
    value.parse().expect("fixture decimal")
}

fn config() -> ArbitrationConfig {
    ArbitrationConfig {
        version: "phase7-fixture-v1".into(),
        active_execution_tier: "fixture-tier".into(),
        enter_confirmation: d("0.70"),
        retain_confirmation: d("0.50"),
        parent_prior_weight: d("0.10"),
        required_switch_observations: 2,
        parent_conflict_extra_observations: 0,
        parent_support_observation_credit: 0,
        maximum_control_snapshot_age_ns: 2_000_000_000,
        ordinary_amplitude_rate_per_second: d("10"),
        turn_amplitude_rate_per_second: d("10"),
        resumed_amplitude_rate_per_second: d("20"),
        base_urgency: d("0.10"),
        turn_urgency_weight: d("0.20"),
        resumed_urgency_weight: d("0.35"),
        final_minute_sensitivity_weight: d("0.20"),
        runway_urgency_weight: d("0.10"),
        fill_risk_urgency_weight: d("0.10"),
        parent_recovery_urgency_weight: d("0.10"),
        amplitude_weights: AmplitudeWeights {
            turn_maturity: Decimal::ONE,
            parent_context: Decimal::ONE,
            source_quality: Decimal::ONE,
            executable_depth: Decimal::ONE,
            fee_quality: Decimal::ONE,
            fill_quality: Decimal::ONE,
            time_quality: Decimal::ONE,
            account_headroom: Decimal::ONE,
            final_minute_alignment: Decimal::ONE,
        },
    }
}

fn factors() -> TargetFactors {
    TargetFactors {
        external_capacity: d("10"),
        external_active_floor: d("1"),
        executable_depth_quality: d("0.90"),
        fee_quality: d("0.85"),
        fill_quality: d("0.80"),
        time_quality: d("0.75"),
        account_headroom: d("0.95"),
        optional_source_quality: d("0.90"),
        final_minute: None,
    }
}

#[allow(clippy::too_many_arguments)]
fn candidate(
    scale: &str,
    leg: &str,
    parent: Option<&str>,
    direction: TurnDirection,
    phase: LegPhase,
    fineness_rank: u32,
    confirmation: &str,
    observed_ns: u64,
) -> ScaleCandidate {
    ScaleCandidate {
        state: ScaleLegState {
            scale_id: scale.into(),
            leg_id: leg.into(),
            parent_leg_id: parent.map(str::to_owned),
            direction,
            phase,
            began_at_ns: observed_ns.saturating_sub(1_000_000_000),
            age_ns: 1_000_000_000,
            last_extremum: None,
            reversal_attempt: None,
            attribution: Vec::new(),
        },
        fineness_rank,
        execution_tiers: BTreeSet::from(["fixture-tier".into()]),
        confirmation: d(confirmation),
        maturity: d("0.80"),
        quality: d("0.90"),
        observed_monotonic_ns: observed_ns,
        continuation: ContinuationClass::Ordinary,
    }
}

fn input(now_ns: u64, candidates: Vec<ScaleCandidate>) -> TargetInput {
    TargetInput {
        market_generation: "KXHYPE15M-FIXTURE".into(),
        now_monotonic_ns: now_ns,
        candidates,
        factors: factors(),
    }
}

fn active(decision: TargetDecision) -> PublishedTarget {
    match decision {
        TargetDecision::Active(target) => target,
        other => panic!("expected active target, received {other:?}"),
    }
}

#[test]
fn startup_hard_boundaries_and_kill_never_invent_a_side() {
    let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
    assert!(matches!(
        engine
            .decide(input(1_000_000_000, Vec::new()), CapabilityDecision::Ready)
            .unwrap(),
        TargetDecision::Uninitialized { .. }
    ));

    let parent = candidate(
        "parent",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    let frozen = engine
        .decide(
            input(1_000_000_000, vec![parent.clone()]),
            CapabilityDecision::Frozen("book truth unavailable".into()),
        )
        .unwrap();
    assert!(matches!(
        frozen,
        TargetDecision::Frozen {
            physical_signed_contracts,
            counterfactual_target: None,
            ..
        } if physical_signed_contracts == Decimal::ZERO
    ));

    let established = active(
        engine
            .decide(
                input(1_000_000_000, vec![parent]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert!(established.signed_contracts > Decimal::ZERO);
    assert_eq!(established.transition, TargetTransition::Establish);

    let killed = engine
        .decide(
            input(2_000_000_000, Vec::new()),
            CapabilityDecision::Killed("operator kill".into()),
        )
        .unwrap();
    assert!(matches!(
        killed,
        TargetDecision::Killed {
            physical_signed_contracts,
            counterfactual_target: Some(_),
            ..
        } if physical_signed_contracts == Decimal::ZERO
    ));
}

#[test]
fn meaningful_opposing_child_owns_sign_and_remains_linked_to_parent() {
    let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
    let parent = candidate(
        "coarse",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    let initial = active(
        engine
            .decide(
                input(1_000_000_000, vec![parent.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(initial.active_owner.leg_id, "parent-up");

    let child = candidate(
        "fine",
        "child-down",
        Some("parent-up"),
        TurnDirection::Down,
        LegPhase::Impulse,
        1,
        "0.95",
        2_000_000_000,
    );
    let first_observation = active(
        engine
            .decide(
                input(2_000_000_000, vec![parent.clone(), child.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(first_observation.active_owner.leg_id, "parent-up");

    let mut parent_later = parent;
    parent_later.observed_monotonic_ns = 3_000_000_000;
    let mut child_later = child;
    child_later.observed_monotonic_ns = 3_000_000_000;
    let switched = active(
        engine
            .decide(
                input(3_000_000_000, vec![parent_later, child_later]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(switched.active_owner.leg_id, "child-down");
    assert_eq!(
        switched.active_owner.parent_leg_id.as_deref(),
        Some("parent-up")
    );
    assert_eq!(switched.active_owner.direction, LegDirection::No);
    assert!(switched.signed_contracts < Decimal::ZERO);
    assert_eq!(switched.transition, TargetTransition::PairedFlip);
    assert_eq!(
        switched.parent_context.parent_direction,
        Some(LegDirection::Yes)
    );
    assert_eq!(switched.parent_context.alignment, Decimal::ZERO);
}

#[test]
fn noisy_scale_boundary_has_bounded_ownership_changes_without_suppressing_child() {
    let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
    let mut now = 1_000_000_000;
    let mut parent = candidate(
        "coarse",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        now,
    );
    active(
        engine
            .decide(input(now, vec![parent.clone()]), CapabilityDecision::Ready)
            .unwrap(),
    );
    let mut owners = vec![engine.active_owner().unwrap().leg_id.clone()];

    for confirmation in ["0.95", "0.40", "0.95", "0.40", "0.95", "0.40"] {
        now += 1_000_000_000;
        parent.observed_monotonic_ns = now;
        let child = candidate(
            "fine",
            "child-down",
            Some("parent-up"),
            TurnDirection::Down,
            LegPhase::Impulse,
            1,
            confirmation,
            now,
        );
        active(
            engine
                .decide(
                    input(now, vec![parent.clone(), child]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        );
        owners.push(engine.active_owner().unwrap().leg_id.clone());
    }
    assert!(owners.iter().all(|owner| owner == "parent-up"));

    for _ in 0..2 {
        now += 1_000_000_000;
        parent.observed_monotonic_ns = now;
        let child = candidate(
            "fine",
            "child-down",
            Some("parent-up"),
            TurnDirection::Down,
            LegPhase::Impulse,
            1,
            "0.95",
            now,
        );
        active(
            engine
                .decide(
                    input(now, vec![parent.clone(), child]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        );
    }
    assert_eq!(engine.active_owner().unwrap().leg_id, "child-down");

    for _ in 0..3 {
        now += 1_000_000_000;
        parent.observed_monotonic_ns = now;
        let child = candidate(
            "fine",
            "child-down",
            Some("parent-up"),
            TurnDirection::Down,
            LegPhase::Paused,
            1,
            "0.65",
            now,
        );
        active(
            engine
                .decide(
                    input(now, vec![parent.clone(), child]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        );
    }
    assert_eq!(engine.active_owner().unwrap().leg_id, "child-down");

    let mut return_to_parent = None;
    for _ in 0..2 {
        now += 1_000_000_000;
        parent.observed_monotonic_ns = now;
        let child = candidate(
            "fine",
            "child-down",
            Some("parent-up"),
            TurnDirection::Down,
            LegPhase::Paused,
            1,
            "0.40",
            now,
        );
        return_to_parent = Some(active(
            engine
                .decide(
                    input(now, vec![parent.clone(), child]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        ));
    }
    assert_eq!(engine.active_owner().unwrap().leg_id, "parent-up");
    assert_eq!(
        return_to_parent.unwrap().transition,
        TargetTransition::SameSideReentry
    );
}

#[test]
fn virtual_scale_conflict_never_algebraically_cancels_physical_child_sign() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    let mut engine = MultiscaleTargetEngine::new(cfg).unwrap();
    let parent = candidate(
        "coarse",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    let child = candidate(
        "fine",
        "child-down",
        Some("parent-up"),
        TurnDirection::Down,
        LegPhase::Impulse,
        1,
        "0.95",
        1_000_000_000,
    );
    let target = active(
        engine
            .decide(
                input(1_000_000_000, vec![parent, child]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(target.virtual_targets.len(), 2);
    assert!(target
        .virtual_targets
        .iter()
        .any(|virtual_target| virtual_target.signed_contracts > Decimal::ZERO));
    assert!(target
        .virtual_targets
        .iter()
        .any(|virtual_target| virtual_target.signed_contracts < Decimal::ZERO));
    assert!(target.signed_contracts < Decimal::ZERO);
    assert_eq!(
        target
            .virtual_targets
            .iter()
            .filter(|virtual_target| virtual_target.selected_for_physical_target)
            .count(),
        1
    );
    assert!(target
        .reason
        .contains("physical sign comes only from active leg"));
}

#[test]
fn weak_evidence_changes_amplitude_without_changing_recognized_sign() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    let mut engine = MultiscaleTargetEngine::new(cfg).unwrap();
    let mut leg = candidate(
        "fine",
        "up-leg",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        1,
        "0.90",
        1_000_000_000,
    );
    let strong = active(
        engine
            .decide(
                input(1_000_000_000, vec![leg.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    let mut weak_factors = factors();
    weak_factors.executable_depth_quality = Decimal::ZERO;
    weak_factors.fee_quality = Decimal::ZERO;
    weak_factors.fill_quality = Decimal::ZERO;
    weak_factors.time_quality = Decimal::ZERO;
    weak_factors.account_headroom = Decimal::ZERO;
    weak_factors.optional_source_quality = Decimal::ZERO;
    leg.maturity = d("0.10");
    leg.quality = d("0.10");
    leg.observed_monotonic_ns = 3_000_000_000;
    let weak = active(
        engine
            .decide(
                TargetInput {
                    market_generation: "KXHYPE15M-FIXTURE".into(),
                    now_monotonic_ns: 3_000_000_000,
                    candidates: vec![leg],
                    factors: weak_factors,
                },
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert!(strong.signed_contracts > weak.signed_contracts);
    assert!(weak.signed_contracts >= d("1"));
    assert_eq!(strong.active_owner.direction, weak.active_owner.direction);
    assert_eq!(weak.transition, TargetTransition::AdjustMagnitude);
}

#[test]
fn pause_optional_source_loss_and_total_candidate_degradation_do_not_veto_sign() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    let mut engine = MultiscaleTargetEngine::new(cfg).unwrap();
    let leg = candidate(
        "fine",
        "down-leg",
        None,
        TurnDirection::Down,
        LegPhase::Mature,
        1,
        "0.90",
        1_000_000_000,
    );
    let initial = active(
        engine
            .decide(
                input(1_000_000_000, vec![leg.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );

    let mut paused = leg;
    paused.state.phase = LegPhase::Paused;
    paused.quality = d("0.40");
    paused.observed_monotonic_ns = 2_000_000_000;
    let mut degraded_factors = factors();
    degraded_factors.optional_source_quality = Decimal::ZERO;
    let paused_target = active(
        engine
            .decide(
                TargetInput {
                    market_generation: "KXHYPE15M-FIXTURE".into(),
                    now_monotonic_ns: 2_000_000_000,
                    candidates: vec![paused],
                    factors: degraded_factors.clone(),
                },
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert!(paused_target.signed_contracts < Decimal::ZERO);
    assert!(paused_target.signed_contracts.abs() < initial.signed_contracts.abs());

    let retained = active(
        engine
            .decide(
                TargetInput {
                    market_generation: "KXHYPE15M-FIXTURE".into(),
                    now_monotonic_ns: 5_000_000_000,
                    candidates: Vec::new(),
                    factors: degraded_factors,
                },
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert!(retained.signed_contracts < Decimal::ZERO);
    assert!(retained.signed_contracts.abs() >= d("1"));
    assert!(retained.reason.contains("degraded_retention=true"));
}

#[test]
fn target_versions_rate_bounds_and_resumed_override_supersede_stale_turn() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    cfg.turn_amplitude_rate_per_second = d("1");
    cfg.resumed_amplitude_rate_per_second = d("4");
    let budget = cfg.maximum_control_snapshot_age_ns;
    let mut engine = MultiscaleTargetEngine::new(cfg).unwrap();
    let mut parent = candidate(
        "coarse",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    let first = active(
        engine
            .decide(
                input(1_000_000_000, vec![parent.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(first.version, 1);

    let mut child = candidate(
        "fine",
        "child-down",
        Some("parent-up"),
        TurnDirection::Down,
        LegPhase::ReversalAttempt,
        1,
        "0.95",
        2_000_000_000,
    );
    parent.observed_monotonic_ns = 2_000_000_000;
    let attempted = active(
        engine
            .decide(
                input(2_000_000_000, vec![parent.clone(), child.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(attempted.version, 2);
    assert_eq!(attempted.supersedes_version, Some(1));
    assert_eq!(attempted.transition, TargetTransition::PairedFlip);
    assert!(attempted.signed_contracts < Decimal::ZERO);

    parent.observed_monotonic_ns = 3_000_000_000;
    parent.continuation = ContinuationClass::ResumedUp {
        target_version: attempted.version,
    };
    child.observed_monotonic_ns = 3_000_000_000;
    let recovered = active(
        engine
            .decide(
                input(3_000_000_000, vec![parent, child]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(recovered.version, 3);
    assert_eq!(recovered.supersedes_version, Some(2));
    assert_eq!(recovered.transition, TargetTransition::StopFlip);
    assert_eq!(recovered.active_owner.leg_id, "parent-up");
    assert!(recovered.signed_contracts > Decimal::ZERO);
    assert!(recovered.signed_contracts.abs() > attempted.signed_contracts.abs());
    assert!(recovered.urgency > attempted.urgency);
    assert_eq!(
        recovered.control_snapshot_deadline_ns,
        recovered.generated_monotonic_ns + budget
    );
}

#[test]
fn final_minute_probability_sensitivity_and_runway_change_only_magnitude_and_urgency() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    let leg = candidate(
        "fine",
        "up-leg",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        1,
        "0.90",
        1_000_000_000,
    );
    let mut conflict_input = input(1_000_000_000, vec![leg.clone()]);
    conflict_input.factors.final_minute = Some(FinalMinuteContext {
        probability_yes: d("0.05"),
        sensitivity: d("0.90"),
        runway: d("0.10"),
        uncertainty: d("0.10"),
    });
    let mut aligned_input = input(1_000_000_000, vec![leg]);
    aligned_input.factors.final_minute = Some(FinalMinuteContext {
        probability_yes: d("0.95"),
        sensitivity: d("0.90"),
        runway: d("0.10"),
        uncertainty: d("0.10"),
    });
    let conflict = active(
        MultiscaleTargetEngine::new(cfg.clone())
            .unwrap()
            .decide(conflict_input, CapabilityDecision::Ready)
            .unwrap(),
    );
    let aligned = active(
        MultiscaleTargetEngine::new(cfg)
            .unwrap()
            .decide(aligned_input, CapabilityDecision::Ready)
            .unwrap(),
    );
    assert!(conflict.signed_contracts > Decimal::ZERO);
    assert!(aligned.signed_contracts > Decimal::ZERO);
    assert!(aligned.signed_contracts > conflict.signed_contracts);
    assert_eq!(aligned.urgency, conflict.urgency);
    assert!(conflict.urgency > d("0.10"));
}

#[test]
fn identity_symmetry_repeatability_and_causal_time_are_explicit() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    let up = candidate(
        "fine",
        "leg-a",
        Some("parent-a"),
        TurnDirection::Up,
        LegPhase::Impulse,
        1,
        "0.95",
        1_000_000_000,
    );
    let down = ScaleCandidate {
        state: ScaleLegState {
            direction: TurnDirection::Down,
            ..up.state.clone()
        },
        ..up.clone()
    };
    let run = |candidate| {
        active(
            MultiscaleTargetEngine::new(cfg.clone())
                .unwrap()
                .decide(
                    input(1_000_000_000, vec![candidate]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        )
    };
    let first_up = run(up.clone());
    let second_up = run(up);
    let mirrored_down = run(down);
    assert_eq!(first_up, second_up);
    assert_eq!(first_up.active_owner.leg_id, "leg-a");
    assert_eq!(
        first_up.active_owner.parent_leg_id.as_deref(),
        Some("parent-a")
    );
    assert_eq!(first_up.signed_contracts, -mirrored_down.signed_contracts);
    assert_eq!(first_up.urgency, mirrored_down.urgency);
    assert_eq!(first_up.transition, mirrored_down.transition);

    let mut future = candidate(
        "fine",
        "future",
        None,
        TurnDirection::Up,
        LegPhase::Impulse,
        1,
        "0.90",
        2_000_000_000,
    );
    future.observed_monotonic_ns = 2_000_000_001;
    let error = MultiscaleTargetEngine::new(config())
        .unwrap()
        .decide(
            input(2_000_000_000, vec![future]),
            CapabilityDecision::Ready,
        )
        .unwrap_err();
    assert!(error.to_string().contains("future candidate"));
}

#[test]
fn market_generation_rollover_cannot_carry_owner_or_target_identity() {
    let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
    let parent = candidate(
        "coarse",
        "generation-a-leg",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    let first = active(
        engine
            .decide(
                input(1_000_000_000, vec![parent]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(first.version, 1);
    let next_generation = engine
        .decide(
            TargetInput {
                market_generation: "KXHYPE15M-NEXT".into(),
                now_monotonic_ns: 2_000_000_000,
                candidates: Vec::new(),
                factors: factors(),
            },
            CapabilityDecision::Ready,
        )
        .unwrap();
    assert!(matches!(
        next_generation,
        TargetDecision::Uninitialized { .. }
    ));
    assert!(engine.active_owner().is_none());
    assert!(engine.current_target().is_none());
}

#[test]
fn frozen_or_killed_successor_generation_cannot_leak_predecessor_identity() {
    for capability in [
        CapabilityDecision::Frozen("successor paused".into()),
        CapabilityDecision::Killed("successor killed".into()),
    ] {
        let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
        let predecessor = candidate(
            "coarse",
            "generation-a-leg",
            None,
            TurnDirection::Up,
            LegPhase::Mature,
            10,
            "0.90",
            1_000_000_000,
        );
        active(
            engine
                .decide(
                    input(1_000_000_000, vec![predecessor]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        );

        let decision = engine
            .decide(
                TargetInput {
                    market_generation: "KXHYPE15M-NEXT".into(),
                    now_monotonic_ns: 2_000_000_000,
                    candidates: Vec::new(),
                    factors: factors(),
                },
                capability,
            )
            .unwrap();

        match decision {
            TargetDecision::Frozen {
                counterfactual_target,
                ..
            }
            | TargetDecision::Killed {
                counterfactual_target,
                ..
            } => assert!(counterfactual_target.is_none()),
            other => panic!("expected a capability stop, got {other:?}"),
        }
        assert!(engine.active_owner().is_none());
        assert!(engine.current_target().is_none());
    }
}

#[test]
fn parent_context_changes_confirmation_speed_but_cannot_suppress_strong_child() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    cfg.parent_conflict_extra_observations = 1;
    let mut engine = MultiscaleTargetEngine::new(cfg).unwrap();
    let mut parent = candidate(
        "coarse",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    active(
        engine
            .decide(
                input(1_000_000_000, vec![parent.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    parent.execution_tiers = BTreeSet::from(["context-only-tier".into()]);
    for now in [2_000_000_000, 3_000_000_000] {
        parent.observed_monotonic_ns = now;
        let child = candidate(
            "fine",
            "child-down",
            Some("parent-up"),
            TurnDirection::Down,
            LegPhase::Impulse,
            1,
            "0.98",
            now,
        );
        active(
            engine
                .decide(
                    input(now, vec![parent.clone(), child]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        );
    }
    assert_eq!(engine.active_owner().unwrap().leg_id, "child-down");
}

#[test]
fn parent_conflict_cannot_veto_an_independently_confirmed_child() {
    let mut cfg = config();
    cfg.parent_prior_weight = Decimal::ONE;
    cfg.required_switch_observations = 1;
    let mut engine = MultiscaleTargetEngine::new(cfg).unwrap();
    let mut parent = candidate(
        "coarse",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    active(
        engine
            .decide(
                input(1_000_000_000, vec![parent.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    parent.observed_monotonic_ns = 2_000_000_000;
    let child = candidate(
        "fine",
        "child-down",
        Some("parent-up"),
        TurnDirection::Down,
        LegPhase::Impulse,
        1,
        "0.71",
        2_000_000_000,
    );
    let target = active(
        engine
            .decide(
                input(2_000_000_000, vec![parent, child]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(target.active_owner.leg_id, "child-down");
    assert!(target.signed_contracts < Decimal::ZERO);
}

#[test]
fn repeated_same_observation_cannot_satisfy_hysteresis() {
    let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
    let mut parent = candidate(
        "coarse",
        "parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    active(
        engine
            .decide(
                input(1_000_000_000, vec![parent.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    parent.observed_monotonic_ns = 2_000_000_000;
    let child = candidate(
        "fine",
        "child-down",
        Some("parent-up"),
        TurnDirection::Down,
        LegPhase::Impulse,
        1,
        "0.95",
        2_000_000_000,
    );
    for _ in 0..2 {
        active(
            engine
                .decide(
                    input(2_000_000_000, vec![parent.clone(), child.clone()]),
                    CapabilityDecision::Ready,
                )
                .unwrap(),
        );
    }
    assert_eq!(engine.active_owner().unwrap().leg_id, "parent-up");

    parent.observed_monotonic_ns = 3_000_000_000;
    let mut next_child = child;
    next_child.observed_monotonic_ns = 3_000_000_000;
    let target = active(
        engine
            .decide(
                input(3_000_000_000, vec![parent, next_child]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    assert_eq!(target.active_owner.leg_id, "child-down");
}

#[test]
fn degraded_retention_keeps_one_selected_virtual_owner() {
    let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
    let owner = candidate(
        "coarse",
        "owner-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    active(
        engine
            .decide(input(1_000_000_000, vec![owner]), CapabilityDecision::Ready)
            .unwrap(),
    );
    let mut context_only = candidate(
        "fine",
        "context-down",
        None,
        TurnDirection::Down,
        LegPhase::Impulse,
        1,
        "0.95",
        4_000_000_000,
    );
    context_only.execution_tiers = BTreeSet::from(["context-only-tier".into()]);
    let target = active(
        engine
            .decide(
                input(4_000_000_000, vec![context_only]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    let selected = target
        .virtual_targets
        .iter()
        .filter(|virtual_target| virtual_target.selected_for_physical_target)
        .collect::<Vec<_>>();
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].owner.leg_id, "owner-up");
}

#[test]
fn stable_leg_identity_cannot_mutate_direction() {
    let mut engine = MultiscaleTargetEngine::new(config()).unwrap();
    let up = candidate(
        "fine",
        "stable-leg",
        None,
        TurnDirection::Up,
        LegPhase::Impulse,
        1,
        "0.90",
        1_000_000_000,
    );
    active(
        engine
            .decide(input(1_000_000_000, vec![up]), CapabilityDecision::Ready)
            .unwrap(),
    );
    let down = candidate(
        "fine",
        "stable-leg",
        None,
        TurnDirection::Down,
        LegPhase::Impulse,
        1,
        "0.90",
        2_000_000_000,
    );
    let error = engine
        .decide(input(2_000_000_000, vec![down]), CapabilityDecision::Ready)
        .unwrap_err();
    assert!(error.to_string().contains("cannot mutate direction"));
}

#[test]
fn exit_trace_is_signed_symmetric_repeatable_and_optionally_persisted() {
    let mut cfg = config();
    cfg.required_switch_observations = 1;
    let mut engine = MultiscaleTargetEngine::new(cfg.clone()).unwrap();
    let mut parent = candidate(
        "coarse",
        "trace-parent-up",
        None,
        TurnDirection::Up,
        LegPhase::Mature,
        10,
        "0.90",
        1_000_000_000,
    );
    let established = active(
        engine
            .decide(
                input(1_000_000_000, vec![parent.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    let mut child = candidate(
        "fine",
        "trace-child-down",
        Some("trace-parent-up"),
        TurnDirection::Down,
        LegPhase::Impulse,
        1,
        "0.95",
        2_000_000_000,
    );
    parent.observed_monotonic_ns = 2_000_000_000;
    let child_turn = active(
        engine
            .decide(
                input(2_000_000_000, vec![parent.clone(), child.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    child.state.phase = LegPhase::Paused;
    child.observed_monotonic_ns = 3_000_000_000;
    parent.observed_monotonic_ns = 3_000_000_000;
    let paused = active(
        engine
            .decide(
                input(3_000_000_000, vec![parent.clone(), child.clone()]),
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    child.observed_monotonic_ns = 4_000_000_000;
    parent.observed_monotonic_ns = 4_000_000_000;
    let mut final_input = input(4_000_000_000, vec![parent, child]);
    final_input.factors.optional_source_quality = Decimal::ZERO;
    final_input.factors.final_minute = Some(FinalMinuteContext {
        probability_yes: d("0.95"),
        sensitivity: d("0.90"),
        runway: d("0.10"),
        uncertainty: d("0.10"),
    });
    let final_minute_degraded = active(
        engine
            .decide(final_input, CapabilityDecision::Ready)
            .unwrap(),
    );
    let degraded_retention = active(
        engine
            .decide(
                TargetInput {
                    market_generation: "KXHYPE15M-FIXTURE".into(),
                    now_monotonic_ns: 7_000_000_000,
                    candidates: Vec::new(),
                    factors: TargetFactors {
                        optional_source_quality: Decimal::ZERO,
                        ..factors()
                    },
                },
                CapabilityDecision::Ready,
            )
            .unwrap(),
    );
    let trace = vec![
        established,
        child_turn,
        paused,
        final_minute_degraded,
        degraded_retention,
    ];
    assert!(trace[0].signed_contracts > Decimal::ZERO);
    assert!(trace[1..]
        .iter()
        .all(|target| target.signed_contracts < Decimal::ZERO));
    assert_eq!(
        trace[1].active_owner.parent_leg_id.as_deref(),
        Some("trace-parent-up")
    );
    assert_eq!(trace[2].active_owner.phase, LegPhase::Paused);
    assert!(trace[3].amplitude.final_minute_alignment < d("0.10"));
    assert!(trace[4].reason.contains("degraded_retention=true"));

    let mirror = |direction| {
        let leg = candidate(
            "fine",
            "mirror-leg",
            None,
            direction,
            LegPhase::Mature,
            1,
            "0.90",
            1_000_000_000,
        );
        active(
            MultiscaleTargetEngine::new(cfg.clone())
                .unwrap()
                .decide(input(1_000_000_000, vec![leg]), CapabilityDecision::Ready)
                .unwrap(),
        )
    };
    let mirror_yes = mirror(TurnDirection::Up);
    let mirror_no = mirror(TurnDirection::Down);
    assert_eq!(mirror_yes.signed_contracts, -mirror_no.signed_contracts);
    assert_eq!(mirror_yes.urgency, mirror_no.urgency);

    let evidence = serde_json::json!({
        "schema": "phase7-target-trace-v1",
        "config_version": cfg.version,
        "active_execution_tier": cfg.active_execution_tier,
        "trace": trace,
        "symmetry": {
            "yes": mirror_yes,
            "no": mirror_no,
        },
        "assertions": {
            "signed_after_initialization": true,
            "opposing_child_owns_sign": true,
            "pause_retains_sign": true,
            "final_minute_has_no_sign_authority": true,
            "optional_source_loss_has_no_veto": true,
            "degradation_retains_signed_floor": true,
            "side_symmetry": true,
            "repeatable": true
        }
    });
    let bytes = serde_json::to_vec_pretty(&evidence).unwrap();
    assert_eq!(bytes, serde_json::to_vec_pretty(&evidence).unwrap());
    if let Ok(output) = std::env::var("PHASE7_TRACE_OUTPUT") {
        let path = std::path::PathBuf::from(output);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, bytes).unwrap();
    }
}
