use observer_domain::{
    AdvisoryAction, AdvisorySnapshot, ExecutableSurface, LegState, OutcomeSide, SettlementState,
};
use rust_decimal::Decimal;

use crate::{LegDecision, MicroThesisTracker, SignalThresholds};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Stance {
    #[default]
    Flat,
    Yes,
    No,
}

pub struct AdvisoryEngine {
    thesis: MicroThesisTracker,
    last_action: Option<(AdvisoryAction, u64)>,
    stance: Stance,
    thresholds: SignalThresholds,
    pending: Option<(AdvisoryAction, Option<OutcomeSide>, u64)>,
    published: Option<(AdvisoryAction, Option<OutcomeSide>)>,
}

impl Default for AdvisoryEngine {
    fn default() -> Self {
        Self {
            thesis: MicroThesisTracker::default(),
            last_action: None,
            stance: Stance::Flat,
            thresholds: SignalThresholds::default(),
            pending: None,
            published: None,
        }
    }
}

impl AdvisoryEngine {
    pub fn with_thresholds(thresholds: SignalThresholds) -> Self {
        Self {
            thresholds,
            ..Self::default()
        }
    }

    pub fn set_thresholds(&mut self, thresholds: SignalThresholds) {
        self.thresholds = thresholds;
    }

    pub fn thresholds(&self) -> SignalThresholds {
        self.thresholds
    }

    pub fn thesis_tracker(&self) -> &MicroThesisTracker {
        &self.thesis
    }

    pub fn thesis_tracker_mut(&mut self) -> &mut MicroThesisTracker {
        &mut self.thesis
    }

    pub fn stance(&self) -> Stance {
        self.stance
    }

    #[allow(clippy::too_many_arguments)]
    pub fn build(
        &mut self,
        generation: u64,
        ticker: &str,
        now_ns: u64,
        decision: LegDecision,
        scales: Vec<observer_domain::ScaleContribution>,
        executable: ExecutableSurface,
        settlement: SettlementState,
        source_quality: f64,
        expected_move_cents: Option<Decimal>,
    ) -> AdvisorySnapshot {
        let (mut action, side) = action_for(
            self.stance,
            decision.state,
            decision.strength,
            source_quality,
            self.thresholds,
        );
        if let Some((previous, changed_at)) = self.last_action {
            let age_ms = now_ns.saturating_sub(changed_at) / 1_000_000;
            if should_hold_hysteresis(previous, action, decision.strength, age_ms, self.thresholds)
            {
                action = previous;
            }
        }
        let (action, side) = self.stabilize(action, side, now_ns);
        self.stance = next_stance(self.stance, action);
        let reason = decision
            .reasons
            .first()
            .cloned()
            .unwrap_or_else(|| format!("Advisory {action:?}"));
        let thesis = self.thesis.update(
            side,
            decision.state,
            action,
            now_ns,
            &executable,
            expected_move_cents,
            reason,
        );
        let changed_at = match self.last_action {
            Some((old, at)) if old == action => at,
            _ => now_ns,
        };
        self.last_action = Some((action, changed_at));
        let mut reasons = decision.reasons;
        reasons.extend(primary_reasons(
            decision.state,
            &executable,
            &settlement,
            action,
        ));
        let reason_codes = reasons.iter().map(|x| code_for(x)).collect();
        AdvisorySnapshot {
            market_generation: generation,
            market_ticker: ticker.into(),
            issued_at_monotonic_ns: now_ns,
            action,
            favorable_side: side,
            leg_state: decision.state,
            broad_window_bias: decision.broad_bias,
            local_micro_thesis: thesis,
            strength: decision.strength,
            urgency: decision.urgency,
            signal_age_ms: now_ns.saturating_sub(changed_at) / 1_000_000,
            scale_contributions: scales,
            executable,
            settlement,
            source_quality,
            reason_codes,
            plain_language_reasons: reasons.into_iter().take(5).collect(),
        }
    }
}

fn action_for(
    stance: Stance,
    leg: LegState,
    strength: f64,
    source_quality: f64,
    thresholds: SignalThresholds,
) -> (AdvisoryAction, Option<OutcomeSide>) {
    if source_quality < thresholds.min_quality {
        return (AdvisoryAction::SourceRecovery, None);
    }
    match stance {
        Stance::Flat => match leg {
            LegState::RisingImpulse | LegState::ResumedRise
                if strength >= thresholds.strong_entry =>
            {
                (AdvisoryAction::YesEntryFavorable, Some(OutcomeSide::Yes))
            }
            LegState::RisingImpulse | LegState::MatureRise | LegState::ResumedRise => {
                (AdvisoryAction::YesLegForming, Some(OutcomeSide::Yes))
            }
            LegState::FallingImpulse | LegState::ResumedFall
                if strength >= thresholds.strong_entry =>
            {
                (AdvisoryAction::NoEntryFavorable, Some(OutcomeSide::No))
            }
            LegState::FallingImpulse | LegState::MatureFall | LegState::ResumedFall => {
                (AdvisoryAction::NoLegForming, Some(OutcomeSide::No))
            }
            LegState::TurnUpForming | LegState::TurnDownForming | LegState::Overshoot => {
                (AdvisoryAction::ReversalDeveloping, None)
            }
            LegState::InsufficientEvidence => (AdvisoryAction::InsufficientEvidence, None),
            _ => (AdvisoryAction::HoldCurrentThesis, None),
        },
        Stance::Yes => match leg {
            LegState::RiseExhaustion => (AdvisoryAction::TakeYesProfit, Some(OutcomeSide::Yes)),
            LegState::TurnDownForming => (AdvisoryAction::PrepareFlipToNo, Some(OutcomeSide::No)),
            LegState::FallingImpulse | LegState::ResumedFall | LegState::MatureFall
                if strength >= thresholds.strong_entry =>
            {
                (AdvisoryAction::PrepareFlipToNo, Some(OutcomeSide::No))
            }
            LegState::FallingImpulse | LegState::MatureFall | LegState::FallExhaustion => {
                (AdvisoryAction::TakeYesProfit, Some(OutcomeSide::Yes))
            }
            LegState::InsufficientEvidence => {
                (AdvisoryAction::SourceRecovery, Some(OutcomeSide::Yes))
            }
            _ => (AdvisoryAction::RideYes, Some(OutcomeSide::Yes)),
        },
        Stance::No => match leg {
            LegState::FallExhaustion => (AdvisoryAction::TakeNoProfit, Some(OutcomeSide::No)),
            LegState::TurnUpForming => (AdvisoryAction::PrepareFlipToYes, Some(OutcomeSide::Yes)),
            LegState::RisingImpulse | LegState::ResumedRise | LegState::MatureRise
                if strength >= thresholds.strong_entry =>
            {
                (AdvisoryAction::PrepareFlipToYes, Some(OutcomeSide::Yes))
            }
            LegState::RisingImpulse | LegState::MatureRise | LegState::RiseExhaustion => {
                (AdvisoryAction::TakeNoProfit, Some(OutcomeSide::No))
            }
            LegState::InsufficientEvidence => {
                (AdvisoryAction::SourceRecovery, Some(OutcomeSide::No))
            }
            _ => (AdvisoryAction::RideNo, Some(OutcomeSide::No)),
        },
    }
}

fn next_stance(current: Stance, action: AdvisoryAction) -> Stance {
    match action {
        AdvisoryAction::YesEntryFavorable | AdvisoryAction::RideYes => Stance::Yes,
        AdvisoryAction::NoEntryFavorable | AdvisoryAction::RideNo => Stance::No,
        AdvisoryAction::TakeYesProfit => Stance::Flat,
        AdvisoryAction::TakeNoProfit => Stance::Flat,
        AdvisoryAction::PrepareFlipToNo => Stance::No,
        AdvisoryAction::PrepareFlipToYes => Stance::Yes,
        _ => current,
    }
}

fn primary_reasons(
    leg: LegState,
    executable: &ExecutableSurface,
    settlement: &SettlementState,
    action: AdvisoryAction,
) -> Vec<String> {
    let mut result = Vec::new();
    match action {
        AdvisoryAction::YesEntryFavorable => {
            result.push("YES buy is favored at the current executable ask.".into())
        }
        AdvisoryAction::TakeYesProfit => {
            result.push("A prior YES idea is exhausting; a local YES sale is now favored.".into())
        }
        AdvisoryAction::NoEntryFavorable => {
            result.push("NO buy is favored at the current executable ask.".into())
        }
        AdvisoryAction::TakeNoProfit => {
            result.push("A prior NO idea is exhausting; a local NO sale is now favored.".into())
        }
        AdvisoryAction::PrepareFlipToNo => {
            result.push("Close YES and prepare a NO buy as one manual transition.".into())
        }
        AdvisoryAction::PrepareFlipToYes => {
            result.push("Close NO and prepare a YES buy as one manual transition.".into())
        }
        AdvisoryAction::RideYes => result.push("Stay with the active YES leg.".into()),
        AdvisoryAction::RideNo => result.push("Stay with the active NO leg.".into()),
        AdvisoryAction::YesLegForming => {
            result.push("A YES leg is forming. Wait for a clearer executable entry.".into())
        }
        AdvisoryAction::NoLegForming => {
            result.push("A NO leg is forming. Wait for a clearer executable entry.".into())
        }
        _ => {}
    }
    match leg {
        LegState::RisingImpulse | LegState::ResumedRise => {
            result.push("Executable YES path is entering or resuming a rising local leg.".into())
        }
        LegState::FallingImpulse | LegState::ResumedFall => {
            result.push("Executable NO path is entering or resuming a rising local leg.".into())
        }
        _ => {}
    }
    if let (Some(bid), Some(ask)) = (executable.yes_best_bid, executable.yes_best_ask) {
        if ask - bid > Decimal::new(3, 2) {
            result.push("The current YES spread is wide enough to change the manual fill.".into());
        }
    }
    if settlement.time_remaining_ms < 60_000 && settlement.time_remaining_ms > 0 {
        result.push("Final minute is active; each new print changes the closing average.".into());
    }
    if let (Some(now), Some(open)) = (
        settlement
            .official_instantaneous
            .or(settlement.public_replica),
        settlement.opening_reference,
    ) {
        if now >= open {
            result.push("Instantaneous value is above the opening target.".into());
        } else {
            result.push("Instantaneous value is below the opening target.".into());
        }
    }
    result
}

impl AdvisoryEngine {
    fn stabilize(
        &mut self,
        action: AdvisoryAction,
        side: Option<OutcomeSide>,
        now_ns: u64,
    ) -> (AdvisoryAction, Option<OutcomeSide>) {
        if let Some((published, published_side)) = self.published {
            if published == action {
                self.pending = None;
                return (published, published_side);
            }
            let dwell = dwell_for(action, self.thresholds);
            if dwell == 0 {
                self.published = Some((action, side));
                self.pending = None;
                return (action, side);
            }
            match self.pending {
                Some((pending, pending_side, since)) if pending == action => {
                    let age_ms = now_ns.saturating_sub(since) / 1_000_000;
                    if age_ms >= dwell {
                        self.published = Some((action, pending_side.or(side)));
                        self.pending = None;
                        return (action, side);
                    }
                    return (published, published_side);
                }
                _ => {
                    self.pending = Some((action, side, now_ns));
                    return (published, published_side);
                }
            }
        }
        self.published = Some((action, side));
        self.pending = None;
        (action, side)
    }
}

fn dwell_for(action: AdvisoryAction, thresholds: SignalThresholds) -> u64 {
    match action {
        AdvisoryAction::YesEntryFavorable | AdvisoryAction::NoEntryFavorable => {
            thresholds.entry_dwell_ms
        }
        AdvisoryAction::TakeYesProfit
        | AdvisoryAction::TakeNoProfit
        | AdvisoryAction::PrepareFlipToNo
        | AdvisoryAction::PrepareFlipToYes => thresholds.exit_dwell_ms,
        AdvisoryAction::SourceRecovery | AdvisoryAction::InsufficientEvidence => {
            thresholds.display_dwell_ms.min(400)
        }
        _ => thresholds.display_dwell_ms,
    }
}

fn should_hold_hysteresis(
    previous: AdvisoryAction,
    next: AdvisoryAction,
    strength: f64,
    age_ms: u64,
    thresholds: SignalThresholds,
) -> bool {
    if age_ms >= thresholds.hysteresis_ms {
        return false;
    }
    if previous == next {
        return false;
    }
    let flicker = matches!(
        (previous, next),
        (
            AdvisoryAction::YesLegForming | AdvisoryAction::HoldCurrentThesis,
            AdvisoryAction::YesLegForming | AdvisoryAction::HoldCurrentThesis
        ) | (
            AdvisoryAction::NoLegForming | AdvisoryAction::HoldCurrentThesis,
            AdvisoryAction::NoLegForming | AdvisoryAction::HoldCurrentThesis
        )
    );
    flicker && strength < thresholds.strong_entry
}

fn code_for(reason: &str) -> String {
    reason
        .to_ascii_uppercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect::<String>()
        .split('_')
        .filter(|s| !s.is_empty())
        .take(5)
        .collect::<Vec<_>>()
        .join("_")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SignalThresholds;
    use observer_domain::DirectionalState;

    fn decide(
        stance: Stance,
        leg: LegState,
        strength: f64,
        quality: f64,
    ) -> (AdvisoryAction, Option<OutcomeSide>) {
        action_for(stance, leg, strength, quality, SignalThresholds::default())
    }

    #[test]
    fn low_quality_does_not_choose_direction() {
        let (action, side) = decide(Stance::Flat, LegState::RisingImpulse, 1.0, 0.1);
        assert_eq!(action, AdvisoryAction::SourceRecovery);
        assert_eq!(side, None);
    }

    #[test]
    fn configured_quality_threshold_is_authoritative() {
        let tight = SignalThresholds {
            min_quality: 0.50,
            ..SignalThresholds::default()
        };
        let (action, _) = action_for(Stance::Flat, LegState::RisingImpulse, 1.0, 0.40, tight);
        assert_eq!(action, AdvisoryAction::SourceRecovery);
        let (action, _) = action_for(Stance::Flat, LegState::RisingImpulse, 1.0, 0.51, tight);
        assert_eq!(action, AdvisoryAction::YesEntryFavorable);
    }

    #[test]
    fn configured_entry_threshold_is_authoritative() {
        let high_bar = SignalThresholds {
            strong_entry: 0.90,
            ..SignalThresholds::default()
        };
        let (action, _) = action_for(Stance::Flat, LegState::RisingImpulse, 0.50, 1.0, high_bar);
        assert_eq!(action, AdvisoryAction::YesLegForming);
        let low_bar = SignalThresholds {
            strong_entry: 0.30,
            ..SignalThresholds::default()
        };
        let (action, _) = action_for(Stance::Flat, LegState::RisingImpulse, 0.50, 1.0, low_bar);
        assert_eq!(action, AdvisoryAction::YesEntryFavorable);
    }

    #[test]
    fn flat_exhaustion_is_not_a_sell() {
        let (action, _) = decide(Stance::Flat, LegState::RiseExhaustion, 0.8, 1.0);
        assert_ne!(action, AdvisoryAction::TakeYesProfit);
        assert_ne!(action, AdvisoryAction::TakeNoProfit);
        let (action, _) = decide(Stance::Flat, LegState::FallExhaustion, 0.8, 1.0);
        assert_ne!(action, AdvisoryAction::TakeNoProfit);
    }

    #[test]
    fn take_yes_profit_requires_prior_yes_stance() {
        let (before, _) = decide(Stance::Flat, LegState::RiseExhaustion, 0.9, 1.0);
        assert_ne!(before, AdvisoryAction::TakeYesProfit);
        let (after, side) = decide(Stance::Yes, LegState::RiseExhaustion, 0.9, 1.0);
        assert_eq!(after, AdvisoryAction::TakeYesProfit);
        assert_eq!(side, Some(OutcomeSide::Yes));
    }

    #[test]
    fn take_no_profit_requires_prior_no_stance() {
        let (before, _) = decide(Stance::Flat, LegState::FallExhaustion, 0.9, 1.0);
        assert_ne!(before, AdvisoryAction::TakeNoProfit);
        let (after, side) = decide(Stance::No, LegState::FallExhaustion, 0.9, 1.0);
        assert_eq!(after, AdvisoryAction::TakeNoProfit);
        assert_eq!(side, Some(OutcomeSide::No));
    }

    #[test]
    fn entry_then_exhaustion_is_the_only_sell_path() {
        let mut engine = AdvisoryEngine::default();
        let (entry, _) = decide(engine.stance, LegState::RisingImpulse, 0.8, 1.0);
        assert_eq!(entry, AdvisoryAction::YesEntryFavorable);
        engine.stance = next_stance(engine.stance, entry);
        assert_eq!(engine.stance, Stance::Yes);
        let (sell, _) = decide(engine.stance, LegState::RiseExhaustion, 0.8, 1.0);
        assert_eq!(sell, AdvisoryAction::TakeYesProfit);
        engine.stance = next_stance(engine.stance, sell);
        assert_eq!(engine.stance, Stance::Flat);
        let (again, _) = decide(engine.stance, LegState::RiseExhaustion, 0.8, 1.0);
        assert_ne!(again, AdvisoryAction::TakeYesProfit);
    }

    #[test]
    fn weak_rise_while_flat_is_forming_not_ride() {
        let (action, _) = decide(Stance::Flat, LegState::MatureRise, 0.2, 1.0);
        assert_eq!(action, AdvisoryAction::YesLegForming);
        assert_ne!(action, AdvisoryAction::RideYes);
    }

    #[test]
    fn weak_fall_while_flat_is_forming_not_ride() {
        let (action, _) = decide(Stance::Flat, LegState::MatureFall, 0.2, 1.0);
        assert_eq!(action, AdvisoryAction::NoLegForming);
        assert_ne!(action, AdvisoryAction::RideNo);
    }

    #[test]
    fn ride_is_not_a_second_entry() {
        let (yes, _) = decide(Stance::Yes, LegState::RisingImpulse, 0.9, 1.0);
        assert_eq!(yes, AdvisoryAction::RideYes);
        assert_ne!(yes, AdvisoryAction::YesEntryFavorable);
        let (no, _) = decide(Stance::No, LegState::FallingImpulse, 0.9, 1.0);
        assert_eq!(no, AdvisoryAction::RideNo);
        assert_ne!(no, AdvisoryAction::NoEntryFavorable);
    }

    #[test]
    fn prepare_flip_requires_established_opposite_stance() {
        let (from_flat, _) = decide(Stance::Flat, LegState::TurnDownForming, 0.9, 1.0);
        assert_eq!(from_flat, AdvisoryAction::ReversalDeveloping);
        assert_ne!(from_flat, AdvisoryAction::PrepareFlipToNo);
        let (from_yes, _) = decide(Stance::Yes, LegState::TurnDownForming, 0.9, 1.0);
        assert_eq!(from_yes, AdvisoryAction::PrepareFlipToNo);
        let (from_no, _) = decide(Stance::No, LegState::TurnUpForming, 0.9, 1.0);
        assert_eq!(from_no, AdvisoryAction::PrepareFlipToYes);
    }

    #[test]
    fn dwell_holds_forming_hold_flicker_without_blocking_a_persisted_entry() {
        let thresholds = SignalThresholds {
            display_dwell_ms: 2000,
            entry_dwell_ms: 800,
            exit_dwell_ms: 400,
            ..SignalThresholds::default()
        };
        let mut engine = AdvisoryEngine::with_thresholds(thresholds);
        let surface = crate::tapes::empty_surface();
        let settlement = crate::tapes::empty_settlement();
        let forming = crate::LegDecision {
            state: LegState::MatureRise,
            broad_bias: DirectionalState::Rising,
            strength: 0.2,
            urgency: 0.2,
            reversal_attempt_active: false,
            reasons: vec!["forming".into()],
        };
        let first = engine.build(
            1,
            "TAPE",
            1_000_000_000,
            forming.clone(),
            Vec::new(),
            surface.clone(),
            settlement.clone(),
            1.0,
            None,
        );
        assert_eq!(first.action, AdvisoryAction::YesLegForming);
        let hold = crate::LegDecision {
            state: LegState::Pause,
            broad_bias: DirectionalState::Rotational,
            strength: 0.0,
            urgency: 0.0,
            reversal_attempt_active: false,
            reasons: vec!["pause".into()],
        };
        let flicker = engine.build(
            1,
            "TAPE",
            1_200_000_000,
            hold,
            Vec::new(),
            surface.clone(),
            settlement.clone(),
            1.0,
            None,
        );
        assert_eq!(flicker.action, AdvisoryAction::YesLegForming);
        let entry = crate::LegDecision {
            state: LegState::RisingImpulse,
            broad_bias: DirectionalState::Rising,
            strength: 0.8,
            urgency: 0.8,
            reversal_attempt_active: false,
            reasons: vec!["entry".into()],
        };
        let too_soon = engine.build(
            1,
            "TAPE",
            1_400_000_000,
            entry.clone(),
            Vec::new(),
            surface.clone(),
            settlement.clone(),
            1.0,
            None,
        );
        assert_eq!(too_soon.action, AdvisoryAction::YesLegForming);
        let persisted = engine.build(
            1,
            "TAPE",
            2_300_000_000,
            entry,
            Vec::new(),
            surface,
            settlement,
            1.0,
            None,
        );
        assert_eq!(persisted.action, AdvisoryAction::YesEntryFavorable);
    }

    #[test]
    fn completed_flip_does_not_repeat_the_exit_and_entry_call() {
        let after_no_flip = next_stance(Stance::Yes, AdvisoryAction::PrepareFlipToNo);
        assert_eq!(after_no_flip, Stance::No);
        assert_eq!(
            decide(after_no_flip, LegState::FallingImpulse, 0.9, 1.0).0,
            AdvisoryAction::RideNo
        );

        let after_yes_flip = next_stance(Stance::No, AdvisoryAction::PrepareFlipToYes);
        assert_eq!(after_yes_flip, Stance::Yes);
        assert_eq!(
            decide(after_yes_flip, LegState::RisingImpulse, 0.9, 1.0).0,
            AdvisoryAction::RideYes
        );
    }
}
