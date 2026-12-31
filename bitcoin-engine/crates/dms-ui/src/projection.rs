//! Authoritative core-to-presentation projection.
//!
//! This module formats immutable core/domain facts. It performs no strategy arithmetic and
//! does not infer operational readiness when the execution owner has not supplied it.

use std::collections::BTreeSet;

use dms_core::coordinator::PositionSnapshot;
use dms_core::execution::{DurableOrder, OrderLifecycle, OrderVerb};
use dms_core::lifecycle::{Capability, LifecycleSnapshot};
use dms_core::recorder::CriticalGap;
use dms_domain::{
    ActionKind, DecisionRecord, EngineMode, GatewayState, LaneHealth, Side, UncertaintyBudget,
};

use crate::artifact::ArtifactReadinessPane;
use crate::mode_controls::mode_controls;
use crate::snapshot::{
    CausalEvidencePane, DecisionReconstructionPane, DeclineFactPane, DualMomentumPane,
    EntitlementPane, HeaderPane, LaneHealthPane, LifecyclePane, ManifestPane, OpenOrderRow,
    OperatorEventPane, OrderLifecyclePane, PositionPane, ProposalComparisonPane, ProposalRow,
    RecorderGapPane, RecorderPane, UiSnapshot, UncertaintyPane, action_label, decline_from_reason,
    gateway_label, health_label, lane_label,
};
use crate::theme::Theme;
use crate::{BOUNDED_COMMANDS, PRODUCT_TITLE, STRATEGY_IDENTITY, UI_CONTRACT_VERSION};

#[derive(Debug, Clone, PartialEq, Default)]
pub struct MathProjectionFacts {
    pub benchmark_fidelity: Option<f64>,
    pub prediction_residual: Option<f64>,
    pub uncertainty: Option<UncertaintyBudget>,
    pub settlement_log_odds: Option<f64>,
    pub residual_log_odds: Option<f64>,
    pub fisher_gap: Option<f64>,
    pub dual_valid: bool,
    pub momentum_label: Option<String>,
    pub phase_label: Option<String>,
    pub response_kernel_label: Option<String>,
    pub extremum_label: Option<String>,
    pub signed_area_label: Option<String>,
}

#[allow(clippy::struct_excessive_bools)]
pub struct CoreProjectionInput<'a> {
    pub mode: EngineMode,
    pub market_ticker: Option<&'a str>,
    pub window_remaining_ns: Option<i64>,
    pub snapshot_sequence: u64,
    pub receive_clock_ns: Option<i64>,
    pub lifecycle: &'a LifecycleSnapshot,
    pub prerequisites_checked: bool,
    pub prerequisites_ready: bool,
    pub kill_engaged: bool,
    pub gateway_attached: bool,
    pub coordinator_attached: bool,
    pub credentials_loaded: bool,
    pub lease_held: bool,
    pub reconciliation_state: &'a str,
    pub position: &'a PositionSnapshot,
    pub orders: &'a [DurableOrder],
    pub lane_health: &'a [LaneHealth],
    pub decision: Option<&'a DecisionRecord>,
    pub critical_gaps: &'a [CriticalGap],
    pub last_critical_append_ns: Option<i64>,
    pub math: &'a MathProjectionFacts,
    pub operator_events: &'a [OperatorEventPane],
    pub artifact: &'a ArtifactReadinessPane,
}

impl UiSnapshot {
    #[must_use]
    #[allow(clippy::too_many_lines)]
    pub fn from_core(input: &CoreProjectionInput<'_>) -> Self {
        let theme = Theme::default_instrument();
        let lifecycle = input.lifecycle;
        let decision = input.decision;
        let selected_action = decision.map(|value| value.selected.action);
        let hard_fault = lifecycle
            .hard_faults
            .iter()
            .next()
            .map(|fault| format!("{fault:?}"));
        let live_write_entitled = lifecycle.entitlements.contains(&Capability::SubmitNewRisk);
        let prerequisites_state = match (input.prerequisites_checked, input.prerequisites_ready) {
            (false, _) => "NOT_CHECKED",
            (true, true) => "READY",
            (true, false) => "CHECKED_FAILED",
        };
        let declines = collect_declines(decision, input.lane_health);
        let proposals = decision.map_or_else(empty_proposals, proposal_rows);
        let model_version = decision.map(|value| value.model_version.clone());
        let source_manifest_id = decision.map(|value| value.source_manifest_id.clone());
        let config_fingerprint = decision.map(|value| value.config_fingerprint.clone());
        let can_arm = lifecycle.state == GatewayState::PrerequisitesReady;
        let can_start = lifecycle.state == GatewayState::Armed;
        let can_stop = matches!(
            lifecycle.state,
            GatewayState::Armed
                | GatewayState::Starting
                | GatewayState::Live
                | GatewayState::Faulted
        );
        let can_kill = !input.kill_engaged;
        let live_session_active = matches!(
            lifecycle.state,
            GatewayState::PrerequisitesReady
                | GatewayState::Armed
                | GatewayState::Starting
                | GatewayState::Live
                | GatewayState::Stopping
                | GatewayState::Faulted
        ) && input.mode == EngineMode::Live;
        Self {
            contract_version: UI_CONTRACT_VERSION.to_owned(),
            product_title: PRODUCT_TITLE.to_owned(),
            truth_note: "Authoritative immutable projection from the Rust coordinator, lifecycle, order ledger, recorder, and mathematical evidence. The webview performs presentation only.".to_owned(),
            theme: theme.to_css(),
            header: HeaderPane {
                strategy_id: decision.map_or_else(
                    || STRATEGY_IDENTITY.to_owned(),
                    |value| value.strategy_id.clone(),
                ),
                mode: input.mode,
                mode_label: format!("{:?}", input.mode).to_ascii_uppercase(),
                market_ticker: input.market_ticker.map(ToOwned::to_owned),
                window_remaining_label: input.window_remaining_ns.map_or_else(
                    || "UNAVAILABLE".to_owned(),
                    |value| format!("{value} ns"),
                ),
                snapshot_sequence: input.snapshot_sequence,
                receive_clock_ns: input.receive_clock_ns,
            },
            lifecycle: LifecyclePane {
                state: lifecycle.state,
                state_label: gateway_label(lifecycle.state).to_owned(),
                prerequisites_state: prerequisites_state.to_owned(),
                kill_state: if input.kill_engaged { "ENGAGED" } else { "CLEAR" }.to_owned(),
                fault_reason: hard_fault,
                can_arm,
                can_start,
                can_stop,
                can_kill,
                arm_acknowledgement_hint: "Use the exact operator-configured ARM acknowledgement after every prerequisite is READY.".to_owned(),
                start_acknowledgement_hint: "Use the separate operator-configured START acknowledgement only from ARMED.".to_owned(),
            },
            mode_controls: mode_controls(
                input.mode,
                true,
                live_session_active,
                false,
                can_arm,
                can_start,
                can_stop,
                can_kill,
                input.kill_engaged,
            ),
            entitlement: EntitlementPane {
                live_write_entitled,
                live_write_label: if live_write_entitled { "ENTITLED" } else { "DENIED" }.to_owned(),
                gateway_attached: input.gateway_attached,
                coordinator_attached: input.coordinator_attached,
                credentials_loaded: input.credentials_loaded,
                lease_state: if input.lease_held { "HELD" } else { "IDLE" }.to_owned(),
                reconciliation_state: input.reconciliation_state.to_owned(),
            },
            position: position_pane(input.position),
            orders: order_pane(input.orders, input.reconciliation_state),
            lanes: input.lane_health.iter().map(lane_pane).collect(),
            uncertainty: uncertainty_pane(input.math),
            dual_momentum: dual_momentum_pane(input.math),
            causal: causal_pane(input.math, decision),
            proposals: ProposalComparisonPane {
                selected_label: selected_action.map_or_else(
                    || "NO_DECISION".to_owned(),
                    |action| action_label(action).to_owned(),
                ),
                rows: proposals,
                note: "Rows are coordinator-authored proposals after exact fees, exposure, and evidence-family selection.".to_owned(),
            },
            declines,
            recorder: recorder_pane(input.critical_gaps, input.last_critical_append_ns),
            manifests: ManifestPane {
                source_manifest_id,
                config_fingerprint,
                model_version,
                ui_contract_version: UI_CONTRACT_VERSION.to_owned(),
                domain_types_present: true,
                note: "Identifiers are copied from the immutable decision record; absent means no decision has been published.".to_owned(),
            },
            artifact: input.artifact.clone(),
            decision: decision_pane(decision),
            events: input.operator_events.to_vec(),
            commands: BOUNDED_COMMANDS.iter().map(|value| (*value).to_owned()).collect(),
        }
    }
}

fn position_pane(position: &PositionSnapshot) -> PositionPane {
    let pending = position
        .pending_yes
        .raw()
        .saturating_add(position.pending_no.raw());
    let net = position.yes.raw().saturating_sub(position.no.raw());
    PositionPane {
        yes_count_micros: position.yes.raw(),
        no_count_micros: position.no.raw(),
        yes_display: format_count(position.yes.raw()),
        no_display: format_count(position.no.raw()),
        pessimistic_pending_micros: pending,
        pessimistic_pending_display: format_count(pending),
        net_exposure_display: format_count(net),
        capital_allocation_micros: None,
        capital_allocation_display: "UNAVAILABLE".to_owned(),
        pessimistic_capital_committed_micros: None,
        pessimistic_capital_committed_display: "UNAVAILABLE".to_owned(),
        remaining_capital_micros: Some(position.remaining_capital_micros),
        remaining_capital_display: format_money(position.remaining_capital_micros),
        preferred_full_scale_funds_micros: None,
        preferred_full_scale_funds_display: "UNAVAILABLE".to_owned(),
        conservative_pnl_micros: None,
        conservative_pnl_display: "UNAVAILABLE".to_owned(),
        ownership_state: "COORDINATOR_OWNED".to_owned(),
        note: format!(
            "Pessimistic pending exposure is included; configured aggregate ceiling is {}.",
            format_count(position.maximum_aggregate.raw())
        ),
    }
}

fn order_pane(orders: &[DurableOrder], reconciliation_state: &str) -> OrderLifecyclePane {
    let open_orders = orders
        .iter()
        .filter(|order| !order.lifecycle.is_terminal())
        .map(|order| OpenOrderRow {
            client_order_id: order.intent.client_order_id.clone(),
            side: side_label(order.intent.side).to_owned(),
            action: match order.intent.verb {
                OrderVerb::Buy => "BUY",
                OrderVerb::Sell => "SELL",
            }
            .to_owned(),
            quantity_display: format_count(order.intent.quantity.raw()),
            limit_price_display: format_price(order.intent.limit_price.raw()),
            state: format!("{:?}", order.lifecycle).to_ascii_uppercase(),
            age_label: format!("last transition {} ns", order.last_transition_at.raw()),
        })
        .collect::<Vec<_>>();
    let unknown_ownership = orders.iter().any(|order| {
        matches!(
            order.lifecycle,
            OrderLifecycle::BootstrapUnknown | OrderLifecycle::RecoveryRequired
        )
    });
    let last_transition = orders
        .iter()
        .max_by_key(|order| order.last_transition_at)
        .map(|order| {
            format!(
                "{} {:?} @ {}",
                order.intent.client_order_id,
                order.lifecycle,
                order.last_transition_at.raw()
            )
        });
    OrderLifecyclePane {
        reconciliation_state: reconciliation_state.to_owned(),
        open_orders,
        recent_fills: Vec::new(),
        last_transition,
        unknown_ownership,
        note: "Order rows are projected from durable ledger state; terminal orders remain in the journal for reconstruction.".to_owned(),
    }
}

fn lane_pane(health: &LaneHealth) -> LaneHealthPane {
    LaneHealthPane {
        lane: health.lane,
        lane_label: lane_label(health.lane).to_owned(),
        source_id: health.source_id.clone(),
        status: health.status,
        status_label: health_label(health.status).to_owned(),
        age_ns: health.age_ns,
        age_label: health
            .age_ns
            .map_or_else(|| "UNAVAILABLE".to_owned(), |value| format!("{value} ns")),
        uncertainty: health.uncertainty.is_finite().then_some(health.uncertainty),
        uncertainty_label: if health.uncertainty.is_finite() {
            format!("{}", health.uncertainty)
        } else {
            "UNBOUNDED".to_owned()
        },
        reason_summary: health.reasons.first().map_or_else(
            || "No active decline reason.".to_owned(),
            |reason| format!("{} — {}", reason.code, reason.recovery_condition),
        ),
    }
}

fn uncertainty_pane(math: &MathProjectionFacts) -> UncertaintyPane {
    let budget = math.uncertainty;
    UncertaintyPane {
        benchmark_fidelity: math.benchmark_fidelity,
        benchmark_fidelity_label: option_number(math.benchmark_fidelity),
        prediction_residual: math.prediction_residual,
        prediction_residual_label: option_number(math.prediction_residual),
        feed_variance: budget.map(|value| value.feed),
        retrieval_variance: budget.map(|value| value.retrieval),
        pair_variance: budget.map(|value| value.pair),
        spacing_variance: budget.map(|value| value.spacing),
        active_set_variance: budget.map(|value| value.active_set),
        forecast_variance: budget.map(|value| value.forecast),
        total_variance_label: budget.map_or_else(
            || "UNAVAILABLE".to_owned(),
            |value| format!("{}", value.total_variance()),
        ),
        note: "Benchmark-fidelity error and forward-prediction residual remain separate; variance components are math-owned.".to_owned(),
    }
}

fn dual_momentum_pane(math: &MathProjectionFacts) -> DualMomentumPane {
    DualMomentumPane {
        settlement_log_odds: math.settlement_log_odds,
        settlement_log_odds_label: option_number(math.settlement_log_odds),
        residual_log_odds: math.residual_log_odds,
        residual_log_odds_label: option_number(math.residual_log_odds),
        fisher_gap: math.fisher_gap,
        fisher_gap_label: option_number(math.fisher_gap),
        dual_valid: math.dual_valid,
        validity_label: if math.dual_valid { "VALID" } else { "INVALID" }.to_owned(),
        note: "Values are published by the causal mathematical engine; the UI never derives odds, momentum, or Fisher geometry.".to_owned(),
    }
}

fn causal_pane(
    math: &MathProjectionFacts,
    decision: Option<&DecisionRecord>,
) -> CausalEvidencePane {
    let impulses = decision.map_or_else(Vec::new, |value| {
        value
            .evidence
            .iter()
            .map(|evidence| evidence.information_impulse_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    });
    CausalEvidencePane {
        momentum_label: math.momentum_label.clone().unwrap_or_else(unavailable),
        phase_label: math.phase_label.clone().unwrap_or_else(unavailable),
        response_kernel_label: math
            .response_kernel_label
            .clone()
            .unwrap_or_else(unavailable),
        extremum_label: math.extremum_label.clone().unwrap_or_else(unavailable),
        signed_area_label: math
            .signed_area_label
            .clone()
            .unwrap_or_else(unavailable),
        impulse_ids: impulses,
        note: "Labels and impulse identities are copied from causal, receive-time evidence; no centered feature is computed here.".to_owned(),
    }
}

fn proposal_rows(decision: &DecisionRecord) -> Vec<ProposalRow> {
    decision
        .proposals
        .iter()
        .map(|proposal| ProposalRow {
            action: proposal.action,
            action_label: action_label(proposal.action).to_owned(),
            side: proposal.side.map(|side| side_label(side).to_owned()),
            quantity_display: format_count(proposal.quantity.raw()),
            limit_price_display: proposal
                .limit_price
                .map_or_else(|| "—".to_owned(), |price| format_price(price.raw())),
            expected_net_value_label: format!("{} µ$", proposal.expected_net_value_micros),
            expected_shortfall_label: format!("{} µ$", proposal.expected_shortfall_micros),
            reason_codes: proposal.reason_codes.clone(),
            selected: proposal == &decision.selected,
        })
        .collect()
}

fn empty_proposals() -> Vec<ProposalRow> {
    vec![ProposalRow {
        action: ActionKind::NoAction,
        action_label: action_label(ActionKind::NoAction).to_owned(),
        side: None,
        quantity_display: "0".to_owned(),
        limit_price_display: "—".to_owned(),
        expected_net_value_label: "UNAVAILABLE".to_owned(),
        expected_shortfall_label: "UNAVAILABLE".to_owned(),
        reason_codes: vec!["NO_DECISION".to_owned()],
        selected: true,
    }]
}

fn collect_declines(
    decision: Option<&DecisionRecord>,
    lanes: &[LaneHealth],
) -> Vec<DeclineFactPane> {
    let mut facts = decision.map_or_else(Vec::new, |value| value.declines.clone());
    facts.extend(lanes.iter().flat_map(|lane| lane.reasons.iter().cloned()));
    facts.iter().map(decline_from_reason).collect()
}

fn recorder_pane(gaps: &[CriticalGap], last_append_ns: Option<i64>) -> RecorderPane {
    RecorderPane {
        critical_path_state: if gaps.is_empty() { "USABLE" } else { "GAPPED" }.to_owned(),
        gaps: gaps
            .iter()
            .enumerate()
            .map(|(index, gap)| RecorderGapPane {
                gap_id: format!("{}-{}-{index}", gap.start_sequence, gap.end_sequence),
                start_ns: Some(gap.started_at.raw()),
                end_ns: Some(gap.ended_at.raw()),
                interval_label: format!(
                    "{}..={} @ {}..={}",
                    gap.start_sequence,
                    gap.end_sequence,
                    gap.started_at.raw(),
                    gap.ended_at.raw()
                ),
                reason: gap.reason.clone(),
                disables_new_entries: true,
            })
            .collect(),
        last_append_label: last_append_ns
            .map_or_else(|| "NONE".to_owned(), |value| format!("{value} ns")),
        note: "Any exact critical persistence gap disables new entries for the unusable interval; telemetry loss is tracked separately.".to_owned(),
    }
}

fn decision_pane(decision: Option<&DecisionRecord>) -> DecisionReconstructionPane {
    decision.map_or_else(
        || DecisionReconstructionPane {
            decision_id: None,
            decided_at_ns: None,
            input_sequence: None,
            config_fingerprint: None,
            source_manifest_id: None,
            model_version: None,
            selected_action: None,
            evidence_count: 0,
            proposal_count: 0,
            decline_count: 0,
            reconstructable: false,
            note: "No immutable decision has been published.".to_owned(),
        },
        |value| DecisionReconstructionPane {
            decision_id: Some(value.decision_id.clone()),
            decided_at_ns: Some(value.decided_at.raw()),
            input_sequence: Some(value.input_sequence),
            config_fingerprint: Some(value.config_fingerprint.clone()),
            source_manifest_id: Some(value.source_manifest_id.clone()),
            model_version: Some(value.model_version.clone()),
            selected_action: Some(action_label(value.selected.action).to_owned()),
            evidence_count: value.evidence.len() as u64,
            proposal_count: value.proposals.len() as u64,
            decline_count: value.declines.len() as u64,
            reconstructable: true,
            note: "Decision, evidence, proposals, declines, and version identifiers are available for journal reconstruction.".to_owned(),
        },
    )
}

fn format_count(micros: i64) -> String {
    format_fixed(micros, 6)
}

fn format_price(micros: i64) -> String {
    format_money(micros)
}

fn format_money(micros: i64) -> String {
    format!("${}", format_fixed(micros, 6))
}

fn format_fixed(value: i64, digits: usize) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let absolute = value.unsigned_abs();
    let scale = 10_u64.pow(u32::try_from(digits).expect("display digit count fits u32"));
    format!("{sign}{}.{:0digits$}", absolute / scale, absolute % scale)
}

fn side_label(side: Side) -> &'static str {
    match side {
        Side::Yes => "YES",
        Side::No => "NO",
    }
}

fn option_number(value: Option<f64>) -> String {
    value.map_or_else(unavailable, |number| format!("{number}"))
}

fn unavailable() -> String {
    "UNAVAILABLE".to_owned()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use dms_core::lifecycle::LifecycleSnapshot;
    use dms_domain::{CountMicros, GatewayState, HealthStatus, LaneKind, TimestampNs};

    use super::*;

    #[test]
    fn core_projection_never_invents_live_entitlement() {
        let lifecycle = LifecycleSnapshot {
            state: GatewayState::Dormant,
            entitlements: BTreeSet::from([
                Capability::Observe,
                Capability::Record,
                Capability::Evaluate,
            ]),
            hard_faults: BTreeSet::new(),
            transition_sequence: 0,
            changed_at: TimestampNs::new(1).unwrap(),
        };
        let position = PositionSnapshot {
            yes: CountMicros::ZERO,
            no: CountMicros::ZERO,
            pending_yes: CountMicros::ZERO,
            pending_no: CountMicros::ZERO,
            pending_yes_reduction: CountMicros::ZERO,
            pending_no_reduction: CountMicros::ZERO,
            maximum_yes: CountMicros::new(1_000_000).unwrap(),
            maximum_no: CountMicros::new(1_000_000).unwrap(),
            maximum_aggregate: CountMicros::new(1_000_000).unwrap(),
            remaining_capital_micros: 1_000_000,
        };
        let lane = LaneHealth {
            lane: LaneKind::OptionalDirectCf,
            source_id: Some("direct-cf".to_owned()),
            status: HealthStatus::Excluded,
            age_ns: None,
            uncertainty: f64::INFINITY,
            reasons: Vec::new(),
        };
        let artifact = ArtifactReadinessPane::not_loaded(None);
        let snapshot = UiSnapshot::from_core(&CoreProjectionInput {
            mode: EngineMode::Shadow,
            market_ticker: None,
            window_remaining_ns: None,
            snapshot_sequence: 1,
            receive_clock_ns: Some(2),
            lifecycle: &lifecycle,
            prerequisites_checked: false,
            prerequisites_ready: false,
            kill_engaged: false,
            gateway_attached: false,
            coordinator_attached: true,
            credentials_loaded: false,
            lease_held: false,
            reconciliation_state: "NOT_STARTED",
            position: &position,
            orders: &[],
            lane_health: &[lane],
            decision: None,
            critical_gaps: &[],
            last_critical_append_ns: None,
            math: &MathProjectionFacts::default(),
            operator_events: &[],
            artifact: &artifact,
        });
        assert_eq!(snapshot.lifecycle.state, GatewayState::Dormant);
        assert!(!snapshot.entitlement.live_write_entitled);
        assert!(snapshot.entitlement.coordinator_attached);
        assert_eq!(snapshot.lanes[0].uncertainty_label, "UNBOUNDED");
        assert!(!snapshot.decision.reconstructable);
        assert!(!snapshot.mode_controls.exchange_authority);
        assert_eq!(
            snapshot.mode_controls.primary_command,
            "validate_session_io"
        );
        assert!(!snapshot.artifact.ready);
    }
}
