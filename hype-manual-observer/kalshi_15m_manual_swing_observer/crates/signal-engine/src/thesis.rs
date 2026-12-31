use observer_domain::{
    AdvisoryAction, ExecutableSurface, LegState, MicroThesis, OutcomeSide, ThesisEvaluation,
    ThesisResult,
};
use rust_decimal::Decimal;
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct MicroThesisTracker {
    active: Option<MicroThesis>,
    completed: Vec<MicroThesis>,
}

impl MicroThesisTracker {
    #[allow(clippy::too_many_arguments)]
    pub fn update(
        &mut self,
        side: Option<OutcomeSide>,
        leg: LegState,
        action: AdvisoryAction,
        now_ns: u64,
        executable: &ExecutableSurface,
        expected_move_cents: Option<Decimal>,
        reason: String,
    ) -> MicroThesis {
        let state = state_name(leg, action).to_string();
        let yes_buy = executable.yes_buy.average_price.or(executable.yes_best_ask);
        let no_buy = executable.no_buy.average_price.or(executable.no_best_ask);
        let price = match side {
            Some(OutcomeSide::Yes) => yes_buy,
            Some(OutcomeSide::No) => no_buy,
            None => yes_buy.or(no_buy),
        };
        let replace = self
            .active
            .as_ref()
            .map(|x| x.side != side || terminal_change(&x.state, &state, action))
            .unwrap_or(true);
        if replace {
            if let Some(mut previous) = self.active.take() {
                complete_thesis(&mut previous, now_ns, action, price);
                self.completed.push(previous);
            }
            self.active = Some(MicroThesis {
                id: Uuid::new_v4(),
                side,
                state: state.clone(),
                started_monotonic_ns: now_ns,
                last_changed_monotonic_ns: now_ns,
                entry_region_low: price.map(|p| (p - Decimal::new(1, 2)).max(Decimal::ZERO)),
                entry_region_high: price.map(|p| (p + Decimal::new(1, 2)).min(Decimal::ONE)),
                current_yes_buy: yes_buy,
                current_yes_sell: executable
                    .yes_sell
                    .average_price
                    .or(executable.yes_best_bid),
                current_no_buy: no_buy,
                current_no_sell: executable.no_sell.average_price.or(executable.no_best_bid),
                expected_move_cents,
                expected_move_available: expected_move_cents.is_some(),
                reason,
                invalidation_reasons: vec![
                    "Opposing continuation becomes dominant across more than one scale.".into(),
                ],
                exit_evidence: vec![
                    "Current leg matures into exhaustion or a true opposite turn develops.".into(),
                ],
                completion_time_ns: None,
                result: ThesisResult::Open,
                attribution: attribution(side),
                recommended_entry: price,
                operator_action: None,
                max_favorable: None,
                max_adverse: None,
            });
        } else if let Some(active) = &mut self.active {
            if active.state != state {
                active.state = state;
                active.last_changed_monotonic_ns = now_ns;
            }
            active.current_yes_buy = yes_buy;
            active.current_yes_sell = executable
                .yes_sell
                .average_price
                .or(executable.yes_best_bid);
            active.current_no_buy = no_buy;
            active.current_no_sell = executable.no_sell.average_price.or(executable.no_best_bid);
            active.expected_move_cents = expected_move_cents;
            active.expected_move_available = expected_move_cents.is_some();
            if !reason.is_empty() {
                active.reason = reason;
            }
            update_excursion(active, price);
        }
        self.active.clone().unwrap_or_default()
    }

    pub fn completed(&self) -> &[MicroThesis] {
        &self.completed
    }

    pub fn note_operator_action(&mut self, note: impl Into<String>) {
        if let Some(active) = &mut self.active {
            active.operator_action = Some(note.into());
        }
    }

    pub fn evaluations(&self) -> Vec<ThesisEvaluation> {
        self.completed
            .iter()
            .chain(self.active.iter())
            .map(|thesis| ThesisEvaluation {
                thesis_id: thesis.id,
                recommended_side: thesis.side,
                entry_region_low: thesis.entry_region_low,
                entry_region_high: thesis.entry_region_high,
                operator_action: thesis.operator_action.clone(),
                max_favorable: thesis.max_favorable,
                max_adverse: thesis.max_adverse,
                result: thesis.result,
                attribution: thesis.attribution.clone(),
            })
            .collect()
    }
}

fn update_excursion(thesis: &mut MicroThesis, price: Option<Decimal>) {
    let (Some(entry), Some(now)) = (thesis.recommended_entry, price) else {
        return;
    };
    let signed = match thesis.side {
        Some(OutcomeSide::Yes) => now - entry,
        Some(OutcomeSide::No) => now - entry,
        None => return,
    };
    if signed > Decimal::ZERO {
        thesis.max_favorable = Some(
            thesis
                .max_favorable
                .map(|v| v.max(signed))
                .unwrap_or(signed),
        );
    } else {
        let adverse = -signed;
        thesis.max_adverse = Some(
            thesis
                .max_adverse
                .map(|v| v.max(adverse))
                .unwrap_or(adverse),
        );
    }
}

fn complete_thesis(
    thesis: &mut MicroThesis,
    now_ns: u64,
    action: AdvisoryAction,
    price: Option<Decimal>,
) {
    update_excursion(thesis, price);
    thesis.completion_time_ns = Some(now_ns);
    thesis.last_changed_monotonic_ns = now_ns;
    thesis.result = match (thesis.result, action, thesis.side, &thesis.state) {
        (ThesisResult::Ignored, _, _, _) => ThesisResult::Ignored,
        (_, AdvisoryAction::TakeYesProfit | AdvisoryAction::TakeNoProfit, _, _) => {
            ThesisResult::TookProfit
        }
        (_, AdvisoryAction::PrepareFlipToNo | AdvisoryAction::PrepareFlipToYes, _, _) => {
            ThesisResult::Flipped
        }
        (_, _, Some(_), state) if state == "failing" => ThesisResult::Invalidated,
        (_, _, Some(_), state) if state == "forming" || state == "watching" => {
            ThesisResult::FailedToEnter
        }
        _ => ThesisResult::WindowEnded,
    };
}

fn attribution(side: Option<OutcomeSide>) -> String {
    match side {
        Some(OutcomeSide::Yes) => {
            "local YES executable path: independent YES kinematics plus book microstructure".into()
        }
        Some(OutcomeSide::No) => {
            "local NO executable path: independent NO kinematics plus book microstructure".into()
        }
        None => "window observation without an actionable local side".into(),
    }
}

fn state_name(leg: LegState, action: AdvisoryAction) -> &'static str {
    match action {
        AdvisoryAction::YesLegForming | AdvisoryAction::NoLegForming => "forming",
        AdvisoryAction::YesEntryFavorable | AdvisoryAction::NoEntryFavorable => "actionable",
        AdvisoryAction::RideYes | AdvisoryAction::RideNo => "maturing",
        AdvisoryAction::TakeYesProfit | AdvisoryAction::TakeNoProfit => "exhausting",
        AdvisoryAction::PrepareFlipToNo | AdvisoryAction::PrepareFlipToYes => "failing",
        AdvisoryAction::ReversalDeveloping => "forming",
        _ => match leg {
            LegState::RisingImpulse | LegState::FallingImpulse => "actionable",
            LegState::MatureRise | LegState::MatureFall => "maturing",
            LegState::RiseExhaustion | LegState::FallExhaustion => "exhausting",
            LegState::TurnUpForming | LegState::TurnDownForming => "forming",
            LegState::ResumedRise | LegState::ResumedFall => "resuming",
            LegState::FalseTurn => "failing",
            _ => "watching",
        },
    }
}

fn terminal_change(old: &str, new: &str, action: AdvisoryAction) -> bool {
    matches!(
        (old, new),
        ("exhausting", "actionable")
            | ("exhausting", "forming")
            | ("failing", "resuming")
            | ("failing", "actionable")
            | ("maturing", "forming")
    ) || matches!(
        action,
        AdvisoryAction::YesEntryFavorable
            | AdvisoryAction::NoEntryFavorable
            | AdvisoryAction::PrepareFlipToNo
            | AdvisoryAction::PrepareFlipToYes
    ) && old != new
}
