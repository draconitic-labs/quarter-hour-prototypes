//! Immutable operator-observability snapshot. Values are presentation facts only.

use dms_domain::{
    ActionKind, EngineMode, GatewayState, HealthStatus, LaneKind, ProbabilityPpm, ReasonFact,
    ReasonScope, TimestampNs,
};
use serde::{Deserialize, Serialize};

use crate::artifact::ArtifactReadinessPane;
use crate::mode_controls::{ModeControlPane, dormant_mode_label, mode_controls};
use crate::theme::{Theme, ThemeCss};
use crate::{BOUNDED_COMMANDS, PRODUCT_TITLE, STRATEGY_IDENTITY, UI_CONTRACT_VERSION};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UiSnapshot {
    pub contract_version: String,
    pub product_title: String,
    pub truth_note: String,
    pub theme: ThemeCss,
    pub header: HeaderPane,
    pub lifecycle: LifecyclePane,
    pub mode_controls: ModeControlPane,
    pub entitlement: EntitlementPane,
    pub position: PositionPane,
    pub orders: OrderLifecyclePane,
    pub lanes: Vec<LaneHealthPane>,
    pub uncertainty: UncertaintyPane,
    pub dual_momentum: DualMomentumPane,
    pub causal: CausalEvidencePane,
    pub proposals: ProposalComparisonPane,
    pub declines: Vec<DeclineFactPane>,
    pub recorder: RecorderPane,
    pub manifests: ManifestPane,
    pub artifact: ArtifactReadinessPane,
    pub decision: DecisionReconstructionPane,
    pub events: Vec<OperatorEventPane>,
    pub commands: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderPane {
    pub strategy_id: String,
    pub mode: EngineMode,
    pub mode_label: String,
    pub market_ticker: Option<String>,
    pub window_remaining_label: String,
    pub snapshot_sequence: u64,
    pub receive_clock_ns: Option<i64>,
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecyclePane {
    pub state: GatewayState,
    pub state_label: String,
    pub prerequisites_state: String,
    pub kill_state: String,
    pub fault_reason: Option<String>,
    pub can_arm: bool,
    pub can_start: bool,
    pub can_stop: bool,
    pub can_kill: bool,
    pub arm_acknowledgement_hint: String,
    pub start_acknowledgement_hint: String,
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntitlementPane {
    pub live_write_entitled: bool,
    pub live_write_label: String,
    pub gateway_attached: bool,
    pub coordinator_attached: bool,
    pub credentials_loaded: bool,
    pub lease_state: String,
    pub reconciliation_state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionPane {
    pub yes_count_micros: i64,
    pub no_count_micros: i64,
    pub yes_display: String,
    pub no_display: String,
    pub pessimistic_pending_micros: i64,
    pub pessimistic_pending_display: String,
    pub net_exposure_display: String,
    pub capital_allocation_micros: Option<i64>,
    pub capital_allocation_display: String,
    pub pessimistic_capital_committed_micros: Option<i64>,
    pub pessimistic_capital_committed_display: String,
    pub remaining_capital_micros: Option<i64>,
    pub remaining_capital_display: String,
    pub preferred_full_scale_funds_micros: Option<i64>,
    pub preferred_full_scale_funds_display: String,
    pub conservative_pnl_micros: Option<i64>,
    pub conservative_pnl_display: String,
    pub ownership_state: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenOrderRow {
    pub client_order_id: String,
    pub side: String,
    pub action: String,
    pub quantity_display: String,
    pub limit_price_display: String,
    pub state: String,
    pub age_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderLifecyclePane {
    pub reconciliation_state: String,
    pub open_orders: Vec<OpenOrderRow>,
    #[serde(default)]
    pub recent_fills: Vec<OpenOrderRow>,
    pub last_transition: Option<String>,
    pub unknown_ownership: bool,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LaneHealthPane {
    pub lane: LaneKind,
    pub lane_label: String,
    pub source_id: Option<String>,
    pub status: HealthStatus,
    pub status_label: String,
    pub age_ns: Option<i64>,
    pub age_label: String,
    pub uncertainty: Option<f64>,
    pub uncertainty_label: String,
    pub reason_summary: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UncertaintyPane {
    pub benchmark_fidelity: Option<f64>,
    pub benchmark_fidelity_label: String,
    pub prediction_residual: Option<f64>,
    pub prediction_residual_label: String,
    pub feed_variance: Option<f64>,
    pub retrieval_variance: Option<f64>,
    pub pair_variance: Option<f64>,
    pub spacing_variance: Option<f64>,
    pub active_set_variance: Option<f64>,
    pub forecast_variance: Option<f64>,
    pub total_variance_label: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DualMomentumPane {
    pub settlement_log_odds: Option<f64>,
    pub settlement_log_odds_label: String,
    pub residual_log_odds: Option<f64>,
    pub residual_log_odds_label: String,
    pub fisher_gap: Option<f64>,
    pub fisher_gap_label: String,
    pub dual_valid: bool,
    pub validity_label: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CausalEvidencePane {
    pub momentum_label: String,
    pub phase_label: String,
    pub response_kernel_label: String,
    pub extremum_label: String,
    pub signed_area_label: String,
    pub impulse_ids: Vec<String>,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalRow {
    pub action: ActionKind,
    pub action_label: String,
    pub side: Option<String>,
    pub quantity_display: String,
    pub limit_price_display: String,
    pub expected_net_value_label: String,
    pub expected_shortfall_label: String,
    pub reason_codes: Vec<String>,
    pub selected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProposalComparisonPane {
    pub rows: Vec<ProposalRow>,
    pub selected_label: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeclineFactPane {
    pub code: String,
    pub scope_label: String,
    pub observed_at_ns: Option<i64>,
    pub measured_value: Option<f64>,
    pub measured_label: String,
    pub threshold_or_margin: Option<f64>,
    pub threshold_label: String,
    pub recovery_condition: String,
    pub pass_count: u64,
    pub fail_count: u64,
    pub recent_pass_rate_ppm: Option<u32>,
    pub recent_pass_rate_label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecorderGapPane {
    pub gap_id: String,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub interval_label: String,
    pub reason: String,
    pub disables_new_entries: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecorderPane {
    pub critical_path_state: String,
    pub gaps: Vec<RecorderGapPane>,
    pub last_append_label: String,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestPane {
    pub source_manifest_id: Option<String>,
    pub config_fingerprint: Option<String>,
    pub model_version: Option<String>,
    pub ui_contract_version: String,
    pub domain_types_present: bool,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DecisionReconstructionPane {
    pub decision_id: Option<String>,
    pub decided_at_ns: Option<i64>,
    pub input_sequence: Option<u64>,
    pub config_fingerprint: Option<String>,
    pub source_manifest_id: Option<String>,
    pub model_version: Option<String>,
    pub selected_action: Option<String>,
    pub evidence_count: u64,
    pub proposal_count: u64,
    pub decline_count: u64,
    pub reconstructable: bool,
    pub note: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorEventPane {
    pub sequence: u64,
    pub command: String,
    pub accepted: bool,
    pub code: String,
    pub message: String,
    pub at_label: String,
}

impl UiSnapshot {
    /// Honest Dormant shell snapshot with no fabricated operational values.
    #[allow(clippy::too_many_lines)]
    pub fn dormant(theme: &Theme, events: &[OperatorEventPane], kill_engaged: bool) -> Self {
        let kill_state = if kill_engaged { "ENGAGED" } else { "CLEAR" };
        Self {
            contract_version: UI_CONTRACT_VERSION.to_owned(),
            product_title: PRODUCT_TITLE.to_owned(),
            truth_note: "Dormant presentation shell. No live feeds, fills, PnL, readiness claims, or performance numbers are fabricated. Coordinator, gateway, and journals attach only after the service integration.".to_owned(),
            theme: theme.to_css(),
            header: HeaderPane {
                strategy_id: STRATEGY_IDENTITY.to_owned(),
                mode: EngineMode::Shadow,
                mode_label: dormant_mode_label().to_owned(),
                market_ticker: None,
                window_remaining_label: "UNAVAILABLE".to_owned(),
                snapshot_sequence: events.len() as u64,
                receive_clock_ns: None,
            },
            lifecycle: LifecyclePane {
                state: GatewayState::Dormant,
                state_label: gateway_label(GatewayState::Dormant).to_owned(),
                prerequisites_state: "NOT_CHECKED".to_owned(),
                kill_state: kill_state.to_owned(),
                fault_reason: None,
                can_arm: false,
                can_start: false,
                can_stop: true,
                can_kill: !kill_engaged,
                arm_acknowledgement_hint:
                    "ARM requires coordinator-attached prerequisites; shell stays Dormant until then."
                        .to_owned(),
                start_acknowledgement_hint:
                    "START requires Armed lifecycle and an attached live gateway (not present here)."
                        .to_owned(),
            },
            mode_controls: mode_controls(
                EngineMode::Shadow,
                false,
                false,
                false,
                false,
                false,
                true,
                !kill_engaged,
                kill_engaged,
            ),
            entitlement: EntitlementPane {
                live_write_entitled: false,
                live_write_label: "DENIED".to_owned(),
                gateway_attached: false,
                coordinator_attached: false,
                credentials_loaded: false,
                lease_state: "IDLE".to_owned(),
                reconciliation_state: "NOT_STARTED".to_owned(),
            },
            position: PositionPane {
                yes_count_micros: 0,
                no_count_micros: 0,
                yes_display: "0".to_owned(),
                no_display: "0".to_owned(),
                pessimistic_pending_micros: 0,
                pessimistic_pending_display: "0".to_owned(),
                net_exposure_display: "0".to_owned(),
                capital_allocation_micros: None,
                capital_allocation_display: "UNAVAILABLE".to_owned(),
                pessimistic_capital_committed_micros: None,
                pessimistic_capital_committed_display: "UNAVAILABLE".to_owned(),
                remaining_capital_micros: None,
                remaining_capital_display: "UNAVAILABLE".to_owned(),
                preferred_full_scale_funds_micros: None,
                preferred_full_scale_funds_display: "UNAVAILABLE".to_owned(),
                conservative_pnl_micros: None,
                conservative_pnl_display: "UNAVAILABLE".to_owned(),
                ownership_state: "UNATTACHED".to_owned(),
                note: "Position and pessimistic pending exposure are zero until inventory ownership attaches."
                    .to_owned(),
            },
            orders: OrderLifecyclePane {
                reconciliation_state: "NOT_STARTED".to_owned(),
                open_orders: Vec::new(),
                recent_fills: Vec::new(),
                last_transition: None,
                unknown_ownership: false,
                note: "No order gateway is attached in this shell.".to_owned(),
            },
            lanes: dormant_lanes(),
            uncertainty: UncertaintyPane {
                benchmark_fidelity: None,
                benchmark_fidelity_label: "UNAVAILABLE".to_owned(),
                prediction_residual: None,
                prediction_residual_label: "UNAVAILABLE".to_owned(),
                feed_variance: None,
                retrieval_variance: None,
                pair_variance: None,
                spacing_variance: None,
                active_set_variance: None,
                forecast_variance: None,
                total_variance_label: "UNAVAILABLE".to_owned(),
                note: "Benchmark-fidelity and prediction-residual uncertainty require live/replay math attachment."
                    .to_owned(),
            },
            dual_momentum: DualMomentumPane {
                settlement_log_odds: None,
                settlement_log_odds_label: "UNAVAILABLE".to_owned(),
                residual_log_odds: None,
                residual_log_odds_label: "UNAVAILABLE".to_owned(),
                fisher_gap: None,
                fisher_gap_label: "UNAVAILABLE".to_owned(),
                dual_valid: false,
                validity_label: "INVALID_UNATTACHED".to_owned(),
                note: "Dual log-odds and Fisher gap are math-owned; UI never computes them.".to_owned(),
            },
            causal: CausalEvidencePane {
                momentum_label: "UNAVAILABLE".to_owned(),
                phase_label: "UNAVAILABLE".to_owned(),
                response_kernel_label: "UNAVAILABLE".to_owned(),
                extremum_label: "UNAVAILABLE".to_owned(),
                signed_area_label: "UNAVAILABLE".to_owned(),
                impulse_ids: Vec::new(),
                note: "Causal momentum, phase, response, and extremum evidence are absent in Dormant."
                    .to_owned(),
            },
            proposals: ProposalComparisonPane {
                rows: empty_proposal_matrix(),
                selected_label: "NO_ACTION".to_owned(),
                note: "Proposal comparison rows are structural placeholders with no fabricated values."
                    .to_owned(),
            },
            declines: vec![DeclineFactPane {
                code: "SHELL_DORMANT".to_owned(),
                scope_label: "global".to_owned(),
                observed_at_ns: None,
                measured_value: None,
                measured_label: "—".to_owned(),
                threshold_or_margin: None,
                threshold_label: "—".to_owned(),
                recovery_condition: "Attach coordinator prerequisites and clear kill; do not invent readiness."
                    .to_owned(),
                pass_count: 0,
                fail_count: 0,
                recent_pass_rate_ppm: None,
                recent_pass_rate_label: "UNAVAILABLE".to_owned(),
            }],
            recorder: RecorderPane {
                critical_path_state: "UNATTACHED".to_owned(),
                gaps: Vec::new(),
                last_append_label: "NONE".to_owned(),
                note: "Recorder gaps appear only from exact unusable intervals; none are invented.".to_owned(),
            },
            manifests: ManifestPane {
                source_manifest_id: None,
                config_fingerprint: None,
                model_version: None,
                ui_contract_version: UI_CONTRACT_VERSION.to_owned(),
                domain_types_present: true,
                note: "Source/config/model manifests surface when the coordinator publishes them.".to_owned(),
            },
            artifact: ArtifactReadinessPane::not_loaded(None),
            decision: DecisionReconstructionPane {
                decision_id: None,
                decided_at_ns: None,
                input_sequence: None,
                config_fingerprint: None,
                source_manifest_id: None,
                model_version: None,
                selected_action: None,
                evidence_count: 0,
                proposal_count: 0,
                decline_count: 1,
                reconstructable: false,
                note: "Immutable decision reconstruction requires an append-only DecisionRecord.".to_owned(),
            },
            events: events.to_vec(),
            commands: BOUNDED_COMMANDS.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    /// Serialization fixture with richer pane content for contract tests (not live claims).
    pub fn presentation_fixture_armed_declined() -> Self {
        let theme = Theme::default_instrument();
        let mut snap = Self::dormant(&theme, &[], false);
        "CHECKED_FAILED".clone_into(&mut snap.lifecycle.prerequisites_state);
        snap.declines = vec![
            decline_from_reason(&ReasonFact {
                code: "PREREQUISITES_NOT_READY".to_owned(),
                scope: ReasonScope::Global,
                observed_at: TimestampNs::new(0).expect("zero ts"),
                measured_value: Some(0.0),
                threshold_or_margin: Some(1.0),
                recovery_condition: "Coordinator must mark prerequisites ready.".to_owned(),
                pass_count: 0,
                fail_count: 3,
                recent_pass_rate: ProbabilityPpm::new(0).expect("ppm"),
            }),
            decline_from_reason(&ReasonFact {
                code: "OPTIONAL_SOURCE_ABSENT".to_owned(),
                scope: ReasonScope::Lane(LaneKind::OptionalDirectCf),
                observed_at: TimestampNs::new(0).expect("zero ts"),
                measured_value: None,
                threshold_or_margin: None,
                recovery_condition: "Optional; weight to zero, do not global-block.".to_owned(),
                pass_count: 0,
                fail_count: 1,
                recent_pass_rate: ProbabilityPpm::new(0).expect("ppm"),
            }),
        ];
        snap.lanes = full_lane_matrix_unattached();
        snap.proposals.rows = empty_proposal_matrix();
        snap.recorder.gaps = vec![RecorderGapPane {
            gap_id: "fixture-gap-not-live".to_owned(),
            start_ns: None,
            end_ns: None,
            interval_label: "UNAVAILABLE".to_owned(),
            reason: "Fixture only; not a real recorder gap.".to_owned(),
            disables_new_entries: false,
        }];
        snap.manifests.source_manifest_id = Some("fixture-source-manifest".to_owned());
        snap.manifests.config_fingerprint = Some("fixture-config".to_owned());
        snap.manifests.model_version = Some("fixture-model".to_owned());
        snap.decision.decline_count = 2;
        "Presentation fixture for serialization tests. Not live operational truth."
            .clone_into(&mut snap.truth_note);
        snap
    }
}

pub(crate) fn gateway_label(state: GatewayState) -> &'static str {
    match state {
        GatewayState::Dormant => "DORMANT",
        GatewayState::PrerequisitesReady => "PREREQUISITES_READY",
        GatewayState::Armed => "ARMED",
        GatewayState::Starting => "STARTING",
        GatewayState::Live => "LIVE",
        GatewayState::Stopping => "STOPPING",
        GatewayState::Faulted => "FAULTED",
    }
}

pub(crate) fn lane_label(lane: LaneKind) -> &'static str {
    match lane {
        LaneKind::KalshiBook => "KALSHI_BOOK",
        LaneKind::OfficialRelay => "OFFICIAL_RELAY",
        LaneKind::ConstituentMesh => "PUBLIC_MESH",
        LaneKind::ConstituentVenue => "CONSTITUENT_VENUE",
        LaneKind::Leader => "LEADER",
        LaneKind::PredictedOfficial => "PREDICTED_OFFICIAL",
        LaneKind::PredictionMarket => "PREDICTION_MARKET",
        LaneKind::PublicTrade => "PUBLIC_TRADE",
        LaneKind::OptionalDirectCf => "OPTIONAL_DIRECT_CF",
        LaneKind::OptionalContext => "OPTIONAL_CONTEXT",
        LaneKind::BaselineExtremum => "BASELINE_EXTREMUM",
        LaneKind::ResponseKernel => "RESPONSE_KERNEL",
        LaneKind::Phase => "PHASE",
        LaneKind::Signature => "SIGNATURE",
        LaneKind::Execution => "EXECUTION",
        LaneKind::Recorder => "RECORDER",
    }
}

pub(crate) fn health_label(status: HealthStatus) -> &'static str {
    match status {
        HealthStatus::Healthy => "HEALTHY",
        HealthStatus::Degraded => "DEGRADED",
        HealthStatus::Excluded => "EXCLUDED",
        HealthStatus::Recovering => "RECOVERING",
        HealthStatus::HardFault => "HARD_FAULT",
    }
}

pub(crate) fn action_label(action: ActionKind) -> &'static str {
    match action {
        ActionKind::BuyYesTaker => "BUY_YES_TAKER",
        ActionKind::BuyNoTaker => "BUY_NO_TAKER",
        ActionKind::PostYesMaker => "POST_YES_MAKER",
        ActionKind::PostNoMaker => "POST_NO_MAKER",
        ActionKind::Hold => "HOLD",
        ActionKind::ReduceYes => "REDUCE_YES",
        ActionKind::ReduceNo => "REDUCE_NO",
        ActionKind::ExitYes => "EXIT_YES",
        ActionKind::ExitNo => "EXIT_NO",
        ActionKind::FlipYesToNo => "FLIP_YES_TO_NO",
        ActionKind::FlipNoToYes => "FLIP_NO_TO_YES",
        ActionKind::NoAction => "NO_ACTION",
    }
}

fn dormant_lanes() -> Vec<LaneHealthPane> {
    [
        LaneKind::OfficialRelay,
        LaneKind::ConstituentMesh,
        LaneKind::ConstituentVenue,
        LaneKind::Leader,
        LaneKind::PredictedOfficial,
        LaneKind::PredictionMarket,
        LaneKind::PublicTrade,
        LaneKind::OptionalDirectCf,
        LaneKind::OptionalContext,
        LaneKind::KalshiBook,
        LaneKind::Execution,
        LaneKind::Recorder,
    ]
    .into_iter()
    .map(|lane| LaneHealthPane {
        lane,
        lane_label: lane_label(lane).to_owned(),
        source_id: None,
        status: HealthStatus::Excluded,
        status_label: health_label(HealthStatus::Excluded).to_owned(),
        age_ns: None,
        age_label: "UNAVAILABLE".to_owned(),
        uncertainty: None,
        uncertainty_label: "UNAVAILABLE".to_owned(),
        reason_summary: "Lane unattached in Dormant shell.".to_owned(),
    })
    .collect()
}

fn full_lane_matrix_unattached() -> Vec<LaneHealthPane> {
    dormant_lanes()
}

fn empty_proposal_matrix() -> Vec<ProposalRow> {
    [
        ActionKind::PostYesMaker,
        ActionKind::PostNoMaker,
        ActionKind::BuyYesTaker,
        ActionKind::BuyNoTaker,
        ActionKind::Hold,
        ActionKind::ReduceYes,
        ActionKind::ReduceNo,
        ActionKind::ExitYes,
        ActionKind::ExitNo,
        ActionKind::FlipYesToNo,
        ActionKind::FlipNoToYes,
        ActionKind::NoAction,
    ]
    .into_iter()
    .map(|action| ProposalRow {
        action,
        action_label: action_label(action).to_owned(),
        side: None,
        quantity_display: "—".to_owned(),
        limit_price_display: "—".to_owned(),
        expected_net_value_label: "UNAVAILABLE".to_owned(),
        expected_shortfall_label: "UNAVAILABLE".to_owned(),
        reason_codes: vec!["UNATTACHED".to_owned()],
        selected: action == ActionKind::NoAction,
    })
    .collect()
}

pub(crate) fn decline_from_reason(fact: &ReasonFact) -> DeclineFactPane {
    let scope_label = match &fact.scope {
        ReasonScope::Global => "global".to_owned(),
        ReasonScope::Lane(lane) => format!("lane:{}", lane_label(*lane)),
        ReasonScope::Source(id) => format!("source:{id}"),
        ReasonScope::Model(id) => format!("model:{id}"),
        ReasonScope::Action => "action".to_owned(),
    };
    let measured_label = fact
        .measured_value
        .map_or_else(|| "—".to_owned(), |v| format!("{v}"));
    let threshold_label = fact
        .threshold_or_margin
        .map_or_else(|| "—".to_owned(), |v| format!("{v}"));
    let rate_ppm = fact.recent_pass_rate.raw();
    DeclineFactPane {
        code: fact.code.clone(),
        scope_label,
        observed_at_ns: Some(fact.observed_at.raw()),
        measured_value: fact.measured_value,
        measured_label,
        threshold_or_margin: fact.threshold_or_margin,
        threshold_label,
        recovery_condition: fact.recovery_condition.clone(),
        pass_count: fact.pass_count,
        fail_count: fact.fail_count,
        recent_pass_rate_ppm: Some(rate_ppm),
        recent_pass_rate_label: format!("{rate_ppm} ppm"),
    }
}
