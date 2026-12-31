//! Golden tapes for the advisory/stance/thesis contract.
//! These start from a fresh session and assert the ordered sequence.

use observer_domain::{
    AdvisoryAction, DirectionalState, ExecutableQuote, ExecutableSurface, LegState, OutcomeSide,
    ScaleContribution, SettlementState,
};
use rust_decimal::Decimal;

use crate::{AdvisoryEngine, LegStateMachine, Stance};

// Re-export helpers used by runtime mapping tests.
pub fn cue_for(action: AdvisoryAction) -> (&'static str, &'static str, &'static str, &'static str) {
    match action {
        AdvisoryAction::YesEntryFavorable => ("buy", "idle", "BUY YES", "WAIT"),
        AdvisoryAction::YesLegForming => ("hold", "idle", "YES FORMING", "WAIT"),
        AdvisoryAction::RideYes => ("hold", "idle", "HOLD YES", "WAIT"),
        AdvisoryAction::TakeYesProfit => ("sell", "idle", "SELL YES", "WAIT"),
        AdvisoryAction::PrepareFlipToNo => ("sell", "buy", "SELL YES", "BUY NO"),
        AdvisoryAction::NoEntryFavorable => ("idle", "buy", "WAIT", "BUY NO"),
        AdvisoryAction::NoLegForming => ("idle", "hold", "WAIT", "NO FORMING"),
        AdvisoryAction::RideNo => ("idle", "hold", "WAIT", "HOLD NO"),
        AdvisoryAction::TakeNoProfit => ("idle", "sell", "WAIT", "SELL NO"),
        AdvisoryAction::PrepareFlipToYes => ("buy", "sell", "BUY YES", "SELL NO"),
        AdvisoryAction::SourceRecovery => ("idle", "idle", "WAIT", "WAIT"),
        AdvisoryAction::InsufficientEvidence => ("idle", "idle", "WAIT", "WAIT"),
        _ => ("idle", "idle", "WAIT", "WAIT"),
    }
}

pub fn theme_for(action: AdvisoryAction, side: Option<OutcomeSide>) -> &'static str {
    match action {
        AdvisoryAction::TakeYesProfit | AdvisoryAction::TakeNoProfit => "theme-exit",
        AdvisoryAction::PrepareFlipToYes
        | AdvisoryAction::PrepareFlipToNo
        | AdvisoryAction::ReversalDeveloping => "theme-turn",
        AdvisoryAction::YesLegForming
        | AdvisoryAction::YesEntryFavorable
        | AdvisoryAction::RideYes => "theme-yes",
        AdvisoryAction::NoLegForming
        | AdvisoryAction::NoEntryFavorable
        | AdvisoryAction::RideNo => "theme-no",
        AdvisoryAction::HoldCurrentThesis if side == Some(OutcomeSide::Yes) => "theme-yes",
        AdvisoryAction::HoldCurrentThesis if side == Some(OutcomeSide::No) => "theme-no",
        AdvisoryAction::SourceRecovery | AdvisoryAction::InsufficientEvidence => "theme-recovery",
        _ => "theme-neutral",
    }
}

pub fn scale(
    direction: DirectionalState,
    continuation: f64,
    exhaustion: f64,
    turn_up: f64,
    turn_down: f64,
) -> ScaleContribution {
    ScaleContribution {
        name: "tape".into(),
        horizon_ms: 1000,
        direction,
        leg_state: LegState::RotationalChop,
        continuation,
        exhaustion,
        turn_up,
        turn_down,
        source_quality: 1.0,
    }
}

pub fn empty_surface() -> ExecutableSurface {
    let quote = |price: Option<Decimal>, qty: Decimal| ExecutableQuote {
        quantity: Decimal::TEN,
        average_price: price,
        worst_price: price,
        available_quantity: qty,
    };
    ExecutableSurface {
        evaluation_quantity: Decimal::TEN,
        yes_buy: quote(Some(Decimal::new(50, 2)), Decimal::TEN),
        yes_sell: quote(Some(Decimal::new(49, 2)), Decimal::TEN),
        no_buy: quote(Some(Decimal::new(51, 2)), Decimal::TEN),
        no_sell: quote(Some(Decimal::new(50, 2)), Decimal::TEN),
        yes_best_bid: Some(Decimal::new(49, 2)),
        yes_best_ask: Some(Decimal::new(50, 2)),
        no_best_bid: Some(Decimal::new(50, 2)),
        no_best_ask: Some(Decimal::new(51, 2)),
        updated_monotonic_ns: 0,
    }
}

pub fn empty_settlement() -> SettlementState {
    SettlementState {
        opening_reference: Some(Decimal::new(50, 0)),
        official_instantaneous: None,
        public_replica: Some(Decimal::new(501, 1)),
        projected_closing_average: None,
        final_minute_sum: Decimal::ZERO,
        final_minute_count: 0,
        required_remaining_mean: None,
        distance_from_reference: None,
        distance_percent: None,
        time_remaining_ms: 400_000,
        exact_window_start_exclusive: None,
        exact_window_end_inclusive: None,
    }
}

pub struct TapeStep {
    pub action: AdvisoryAction,
    pub stance: Stance,
    pub thesis_state: String,
}

pub fn drive(
    engine: &mut AdvisoryEngine,
    legs: &mut LegStateMachine,
    scales: &[ScaleContribution],
    quality: f64,
    now_ns: u64,
    exhaustion: f64,
) -> TapeStep {
    let decision = legs.update_with(scales, exhaustion, quality, engine.thresholds());
    let snapshot = engine.build(
        1,
        "TAPE",
        now_ns,
        decision,
        scales.to_vec(),
        empty_surface(),
        empty_settlement(),
        quality,
        None,
    );
    TapeStep {
        action: snapshot.action,
        stance: engine.stance(),
        thesis_state: snapshot.local_micro_thesis.state,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AdvisoryEngine, LegStateMachine, SignalThresholds};

    fn rising_strong() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Rising, 0.9, 0.05, 0.0, 0.0),
            scale(DirectionalState::Rising, 0.85, 0.05, 0.0, 0.0),
            scale(DirectionalState::Rising, 0.8, 0.05, 0.0, 0.0),
            scale(DirectionalState::Rising, 0.75, 0.05, 0.0, 0.0),
        ]
    }

    fn falling_strong() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Falling, 0.9, 0.05, 0.0, 0.0),
            scale(DirectionalState::Falling, 0.85, 0.05, 0.0, 0.0),
            scale(DirectionalState::Falling, 0.8, 0.05, 0.0, 0.0),
            scale(DirectionalState::Falling, 0.75, 0.05, 0.0, 0.0),
        ]
    }

    fn rising_weak() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Rising, 0.35, 0.05, 0.0, 0.0),
            scale(DirectionalState::Rising, 0.30, 0.05, 0.0, 0.0),
            scale(DirectionalState::Rising, 0.28, 0.05, 0.0, 0.0),
            scale(DirectionalState::Rising, 0.22, 0.05, 0.0, 0.0),
        ]
    }

    fn falling_weak() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Falling, 0.35, 0.05, 0.0, 0.0),
            scale(DirectionalState::Falling, 0.30, 0.05, 0.0, 0.0),
            scale(DirectionalState::Falling, 0.28, 0.05, 0.0, 0.0),
            scale(DirectionalState::Falling, 0.22, 0.05, 0.0, 0.0),
        ]
    }

    fn rise_exhaust() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Rising, 0.4, 0.85, 0.0, 0.2),
            scale(DirectionalState::Rising, 0.35, 0.8, 0.0, 0.15),
            scale(DirectionalState::Rising, 0.3, 0.75, 0.0, 0.1),
            scale(DirectionalState::Rising, 0.25, 0.7, 0.0, 0.1),
        ]
    }

    fn fall_exhaust() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Falling, 0.4, 0.85, 0.2, 0.0),
            scale(DirectionalState::Falling, 0.35, 0.8, 0.15, 0.0),
            scale(DirectionalState::Falling, 0.3, 0.75, 0.1, 0.0),
            scale(DirectionalState::Falling, 0.25, 0.7, 0.1, 0.0),
        ]
    }

    fn turn_down() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Rising, 0.3, 0.7, 0.0, 0.9),
            scale(DirectionalState::Rising, 0.25, 0.65, 0.0, 0.85),
            scale(DirectionalState::Rising, 0.2, 0.6, 0.0, 0.8),
            scale(DirectionalState::Rising, 0.2, 0.55, 0.0, 0.7),
        ]
    }

    fn turn_up() -> Vec<ScaleContribution> {
        vec![
            scale(DirectionalState::Falling, 0.3, 0.7, 0.9, 0.0),
            scale(DirectionalState::Falling, 0.25, 0.65, 0.85, 0.0),
            scale(DirectionalState::Falling, 0.2, 0.6, 0.8, 0.0),
            scale(DirectionalState::Falling, 0.2, 0.55, 0.7, 0.0),
        ]
    }

    #[test]
    fn weak_rise_while_flat_is_forming_wait_never_buy_or_ride() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let step = drive(&mut engine, &mut legs, &rising_weak(), 1.0, 1, 0.0);
        assert_eq!(step.action, AdvisoryAction::YesLegForming);
        assert_eq!(cue_for(step.action).2, "YES FORMING");
        assert_eq!(theme_for(step.action, Some(OutcomeSide::Yes)), "theme-yes");
        assert_ne!(step.action, AdvisoryAction::YesEntryFavorable);
        assert_ne!(step.action, AdvisoryAction::RideYes);
        assert_eq!(step.stance, Stance::Flat);
    }

    #[test]
    fn weak_fall_while_flat_is_forming_wait_never_buy_or_ride() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let step = drive(&mut engine, &mut legs, &falling_weak(), 1.0, 1, 0.0);
        assert_eq!(step.action, AdvisoryAction::NoLegForming);
        assert_eq!(cue_for(step.action).3, "NO FORMING");
        assert_ne!(step.action, AdvisoryAction::NoEntryFavorable);
        assert_ne!(step.action, AdvisoryAction::RideNo);
    }

    #[test]
    fn yes_entry_ride_exhaust_sell_without_second_buy_or_repeat_sell() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let entry = drive(&mut engine, &mut legs, &rising_strong(), 1.0, 1_000, 0.0);
        assert_eq!(entry.action, AdvisoryAction::YesEntryFavorable);
        assert_eq!(entry.stance, Stance::Yes);
        let ride = drive(&mut engine, &mut legs, &rising_strong(), 1.0, 2_000, 0.0);
        assert_eq!(ride.action, AdvisoryAction::RideYes);
        assert_ne!(ride.action, AdvisoryAction::YesEntryFavorable);
        let sell = drive(&mut engine, &mut legs, &rise_exhaust(), 1.0, 3_000, 0.8);
        assert_eq!(sell.action, AdvisoryAction::TakeYesProfit);
        assert_eq!(sell.stance, Stance::Flat);
        let again = drive(&mut engine, &mut legs, &rise_exhaust(), 1.0, 4_000, 0.8);
        assert_ne!(again.action, AdvisoryAction::TakeYesProfit);
    }

    #[test]
    fn no_entry_ride_exhaust_sell_is_symmetric() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let entry = drive(&mut engine, &mut legs, &falling_strong(), 1.0, 1_000, 0.0);
        assert_eq!(entry.action, AdvisoryAction::NoEntryFavorable);
        let ride = drive(&mut engine, &mut legs, &falling_strong(), 1.0, 2_000, 0.0);
        assert_eq!(ride.action, AdvisoryAction::RideNo);
        let sell = drive(&mut engine, &mut legs, &fall_exhaust(), 1.0, 3_000, 0.8);
        assert_eq!(sell.action, AdvisoryAction::TakeNoProfit);
        let again = drive(&mut engine, &mut legs, &fall_exhaust(), 1.0, 4_000, 0.8);
        assert_ne!(again.action, AdvisoryAction::TakeNoProfit);
    }

    #[test]
    fn take_profit_while_flat_or_opposite_is_not_a_sell_cue() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let flat = drive(&mut engine, &mut legs, &rise_exhaust(), 1.0, 1, 0.8);
        assert_ne!(flat.action, AdvisoryAction::TakeYesProfit);
        assert_ne!(flat.action, AdvisoryAction::TakeNoProfit);
        let _ = drive(&mut engine, &mut legs, &falling_strong(), 1.0, 2, 0.0);
        let opposite = drive(&mut engine, &mut legs, &rise_exhaust(), 1.0, 3, 0.8);
        assert_ne!(opposite.action, AdvisoryAction::TakeYesProfit);
    }

    #[test]
    fn prepare_flip_from_flat_is_not_dual_sell_buy() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let step = drive(&mut engine, &mut legs, &turn_down(), 1.0, 1, 0.8);
        assert_eq!(step.action, AdvisoryAction::ReversalDeveloping);
        let cues = cue_for(step.action);
        assert_ne!((cues.0, cues.1), ("sell", "buy"));
    }

    #[test]
    fn established_yes_flips_to_no_without_repeat() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let _ = drive(&mut engine, &mut legs, &rising_strong(), 1.0, 1, 0.0);
        let flip = drive(&mut engine, &mut legs, &turn_down(), 1.0, 2, 0.8);
        assert_eq!(flip.action, AdvisoryAction::PrepareFlipToNo);
        assert_eq!(flip.stance, Stance::No);
        let ride = drive(&mut engine, &mut legs, &falling_strong(), 1.0, 3, 0.0);
        assert_eq!(ride.action, AdvisoryAction::RideNo);
        assert_ne!(ride.action, AdvisoryAction::PrepareFlipToNo);
    }

    #[test]
    fn established_no_flips_to_yes_without_repeat() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let _ = drive(&mut engine, &mut legs, &falling_strong(), 1.0, 1, 0.0);
        let flip = drive(&mut engine, &mut legs, &turn_up(), 1.0, 2, 0.8);
        assert_eq!(flip.action, AdvisoryAction::PrepareFlipToYes);
        assert_eq!(flip.stance, Stance::Yes);
        let ride = drive(&mut engine, &mut legs, &rising_strong(), 1.0, 3, 0.0);
        assert_eq!(ride.action, AdvisoryAction::RideYes);
    }

    #[test]
    fn ordinary_continuation_is_never_named_resumed() {
        let mut legs = LegStateMachine::default();
        let first = legs.update(&rising_strong(), 0.0, 1.0);
        assert_ne!(first.state, LegState::ResumedRise);
        let again = legs.update(&rising_strong(), 0.0, 1.0);
        assert_ne!(again.state, LegState::ResumedRise);
        assert_ne!(again.state, LegState::ResumedFall);
    }

    #[test]
    fn failed_reversal_is_consumed_once_as_resumed() {
        let mut legs = LegStateMachine::default();
        let _ = legs.update(&rising_strong(), 0.0, 1.0);
        let _ = legs.update(&turn_down(), 0.8, 1.0);
        let resumed = legs.update(&rising_strong(), 0.0, 1.0);
        assert_eq!(resumed.state, LegState::ResumedRise);
        let later = legs.update(&rising_strong(), 0.0, 1.0);
        assert_ne!(later.state, LegState::ResumedRise);
    }

    #[test]
    fn successful_reversal_cannot_leave_stale_resume_memory() {
        let mut legs = LegStateMachine::default();
        let _ = legs.update(&rising_strong(), 0.0, 1.0);
        let _ = legs.update(&turn_down(), 0.8, 1.0);
        let fall = legs.update(&falling_strong(), 0.0, 1.0);
        assert_eq!(fall.state, LegState::FallingImpulse);
        let rise = legs.update(&rising_strong(), 0.0, 1.0);
        assert_ne!(rise.state, LegState::ResumedRise);
    }

    #[test]
    fn source_quality_threshold_becomes_recovery() {
        let mut engine = AdvisoryEngine::default();
        let mut legs = LegStateMachine::default();
        let below = drive(&mut engine, &mut legs, &rising_strong(), 0.19, 1, 0.0);
        assert_eq!(below.action, AdvisoryAction::SourceRecovery);
        assert_eq!(theme_for(below.action, None), "theme-recovery");
        let at = drive(&mut engine, &mut legs, &rising_strong(), 0.20, 2, 0.0);
        assert_ne!(at.action, AdvisoryAction::SourceRecovery);
        let above = drive(&mut engine, &mut legs, &rising_strong(), 0.21, 3, 0.0);
        assert_ne!(above.action, AdvisoryAction::SourceRecovery);
    }

    #[test]
    fn last_minute_hysteresis_reduces_forming_hold_churn() {
        let with = SignalThresholds {
            hysteresis_ms: 800,
            ..SignalThresholds::default()
        };
        let without = SignalThresholds {
            hysteresis_ms: 0,
            ..SignalThresholds::default()
        };
        let count = |thresholds: SignalThresholds| {
            let mut engine = AdvisoryEngine::with_thresholds(thresholds);
            let mut legs = LegStateMachine::default();
            let mut last = None;
            let mut changes = 0u32;
            for i in 0..40 {
                let scales = if i % 2 == 0 {
                    rising_weak()
                } else {
                    vec![
                        scale(DirectionalState::Rotational, 0.1, 0.1, 0.0, 0.0),
                        scale(DirectionalState::Rotational, 0.1, 0.1, 0.0, 0.0),
                        scale(DirectionalState::Rotational, 0.1, 0.1, 0.0, 0.0),
                        scale(DirectionalState::Rising, 0.2, 0.1, 0.0, 0.0),
                    ]
                };
                let step = drive(&mut engine, &mut legs, &scales, 1.0, i * 50_000_000, 0.1);
                if last != Some(step.action) {
                    changes += 1;
                    last = Some(step.action);
                }
            }
            changes
        };
        let before = count(without);
        let after = count(with);
        assert!(
            after <= before,
            "hysteresis increased churn {before} -> {after}"
        );
    }

    #[test]
    fn every_action_has_one_theme_and_text_cues() {
        for action in [
            AdvisoryAction::YesLegForming,
            AdvisoryAction::YesEntryFavorable,
            AdvisoryAction::RideYes,
            AdvisoryAction::TakeYesProfit,
            AdvisoryAction::PrepareFlipToNo,
            AdvisoryAction::NoLegForming,
            AdvisoryAction::NoEntryFavorable,
            AdvisoryAction::RideNo,
            AdvisoryAction::TakeNoProfit,
            AdvisoryAction::PrepareFlipToYes,
            AdvisoryAction::ReversalDeveloping,
            AdvisoryAction::HoldCurrentThesis,
            AdvisoryAction::SourceRecovery,
            AdvisoryAction::InsufficientEvidence,
        ] {
            let theme = theme_for(action, None);
            assert!(!theme.is_empty());
            let cues = cue_for(action);
            assert!(!cues.2.is_empty());
            assert!(!cues.3.is_empty());
        }
    }
}
