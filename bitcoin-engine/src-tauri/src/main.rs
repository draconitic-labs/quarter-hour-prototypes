//! Dual-Momentum Scalper Tauri v2 shell.
//!
//! Launches Dormant, then lets the operator bind a non-secret profile and
//! explicitly connect the same supervised live service used by the CLI.

#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
#![allow(clippy::needless_pass_by_value)]

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use dms_domain::{ActionKind, ActionProposal, EngineMode, LaneHealth};
use dms_service::desktop_session::{
    DesktopSessionHandle, DesktopSessionMode, DesktopSessionPhase, DesktopSessionRequest,
    DesktopSessionStatus, StopAcknowledgement, spawn_desktop_session,
};
use dms_service::live_mode::{
    LiveConnectionPhase, LiveControlCommand, LiveRunRequest, LiveSessionHandle, LiveSessionStatus,
    spawn_live,
};
use dms_service::preflight::{inspect_replay, validate_math_config_at};
use dms_service::replay_mode::ReplayMarketContract;
use dms_ui::{
    ArtifactReadinessPane, BOUNDED_COMMANDS, BoundOperatorProfile, BoundedCommand, DeclineFactPane,
    DesktopShell, LaneHealthPane, OpenOrderRow, OperatorProfile, OperatorProfileStatus,
    ProposalRow, SessionIoRequest, SessionIoValidation, UiSnapshot, artifact_pane_from_result,
    bind_profile_from_file, bind_profile_seed_from_file,
    inspect_math_artifact as load_math_artifact_status, load_bound_profile, mode_controls,
    prepare_session_request as prepare_session_io_request, project_math_config, save_bound_profile,
    validate_session_io as validate_session_io_request,
};
use serde::Serialize;
use tauri::{AppHandle, Manager, State};

struct AppState {
    shell: Mutex<DesktopShell>,
    profile: Mutex<ProfileSession>,
    live: Mutex<Option<LiveSessionHandle>>,
    desktop_session: Mutex<Option<DesktopSessionHandle>>,
    artifact: Mutex<ArtifactReadinessPane>,
    session_io: Mutex<Option<SessionIoValidation>>,
    desktop_stop: Mutex<Option<StopAcknowledgement>>,
}

struct ProfileSession {
    storage_path: PathBuf,
    bound: Option<BoundOperatorProfile>,
    validation_error: Option<String>,
}

impl ProfileSession {
    fn status(&self) -> OperatorProfileStatus {
        OperatorProfileStatus::new(
            &self.storage_path,
            self.bound.as_ref(),
            self.validation_error.clone(),
        )
    }
}

#[derive(Debug, Clone, Serialize)]
struct DesktopPayload {
    snapshot: UiSnapshot,
    commands: &'static [&'static str],
    operator_profile: OperatorProfileStatus,
    live_session: Option<LiveSessionStatus>,
    desktop_session: Option<DesktopSessionStatus>,
    desktop_stop: Option<StopAcknowledgement>,
    session_io: Option<SessionIoValidation>,
}

fn refresh_artifact_for_profile(bound: &BoundOperatorProfile) -> ArtifactReadinessPane {
    let path = &bound.stored.profile.math_config_path;
    artifact_pane_from_result(Some(path), load_math_artifact_status(path, None))
}

fn live_receive_clock_now() -> Option<i64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_nanos()).ok())
}

fn prototype_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("src-tauri must be inside the prototype root")
        .to_path_buf()
}

fn seed_prototype_profile(
    storage_path: &std::path::Path,
) -> Result<Option<BoundOperatorProfile>, String> {
    let prototype_profile_path = prototype_root().join("config/operator-profile.prototype.json");
    let bound = bind_profile_seed_from_file(&prototype_profile_path).map_err(map_err)?;
    save_bound_profile(storage_path, &bound).map_err(map_err)?;
    Ok(Some(bound))
}

fn live_lane_pane(health: &LaneHealth, origin: &str) -> LaneHealthPane {
    LaneHealthPane {
        lane: health.lane,
        lane_label: format!("{origin} · {:?}", health.lane).to_ascii_uppercase(),
        source_id: health.source_id.clone(),
        status: health.status,
        status_label: format!("{:?}", health.status).to_ascii_uppercase(),
        age_ns: health.age_ns,
        age_label: health
            .age_ns
            .map_or_else(|| "UNAVAILABLE".to_owned(), |value| format!("{value} ns")),
        uncertainty: health.uncertainty.is_finite().then_some(health.uncertainty),
        uncertainty_label: if health.uncertainty.is_finite() {
            format!("{:.6}", health.uncertainty)
        } else {
            "UNBOUNDED".to_owned()
        },
        reason_summary: health.reasons.first().map_or_else(
            || "Active with no decline reason.".to_owned(),
            |reason| format!("{}: {}", reason.code, reason.recovery_condition),
        ),
    }
}

const fn live_action_label(action: ActionKind) -> &'static str {
    match action {
        ActionKind::BuyYesTaker => "BUY YES TAKER",
        ActionKind::BuyNoTaker => "BUY NO TAKER",
        ActionKind::PostYesMaker => "POST YES MAKER",
        ActionKind::PostNoMaker => "POST NO MAKER",
        ActionKind::Hold => "HOLD TARGET",
        ActionKind::ReduceYes => "REDUCE YES",
        ActionKind::ReduceNo => "REDUCE NO",
        ActionKind::ExitYes => "EXIT YES",
        ActionKind::ExitNo => "EXIT NO",
        ActionKind::FlipYesToNo => "FLIP YES TO NO",
        ActionKind::FlipNoToYes => "FLIP NO TO YES",
        ActionKind::NoAction => "NO ACTION",
    }
}

fn live_proposal_row(proposal: &ActionProposal, selected: bool) -> ProposalRow {
    ProposalRow {
        action: proposal.action,
        action_label: live_action_label(proposal.action).to_owned(),
        side: proposal
            .side
            .map(|side| format!("{side:?}").to_ascii_uppercase()),
        quantity_display: format_fixed_micros(proposal.quantity.raw(), ""),
        limit_price_display: proposal.limit_price.map_or_else(
            || "MARKET/RETAINED".to_owned(),
            |price| format_fixed_micros(price.raw(), "$"),
        ),
        expected_net_value_label: format_fixed_micros(proposal.expected_net_value_micros, "$"),
        expected_shortfall_label: format_fixed_micros(proposal.expected_shortfall_micros, "$"),
        reason_codes: proposal.reason_codes.clone(),
        selected,
    }
}

fn payload(
    shell: &DesktopShell,
    profile: &ProfileSession,
    live: Option<&LiveSessionHandle>,
    desktop: Option<&DesktopSessionHandle>,
    artifact: &ArtifactReadinessPane,
    session_io: Option<&SessionIoValidation>,
    desktop_stop: Option<StopAcknowledgement>,
) -> DesktopPayload {
    let live_session = live.map(LiveSessionHandle::status);
    let desktop_session = desktop.map(DesktopSessionHandle::status);
    let mut snapshot = shell.snapshot();
    snapshot.artifact = artifact.clone();
    let profile_configured = profile.bound.is_some() && profile.validation_error.is_none();
    let session_start_ready =
        session_io.is_some_and(|validation| validation.accepted && !validation.service_attached);
    let kill_engaged = snapshot.lifecycle.kill_state == "ENGAGED";
    if let Some(status) = live_session.as_ref() {
        project_live_status(&mut snapshot, profile.bound.as_ref(), status);
        let mode = profile
            .bound
            .as_ref()
            .map_or(EngineMode::Live, |bound| bound.stored.profile.mode);
        snapshot.mode_controls = mode_controls(
            mode,
            profile_configured,
            !status.finished,
            false,
            snapshot.lifecycle.can_arm,
            snapshot.lifecycle.can_start,
            snapshot.lifecycle.can_stop,
            snapshot.lifecycle.can_kill,
            kill_engaged,
        );
    } else if let Some(bound) = profile.bound.as_ref() {
        let mode = bound.stored.profile.mode;
        snapshot.header.mode = mode;
        snapshot.header.mode_label = format!("{mode:?}").to_ascii_uppercase();
        snapshot.header.market_ticker = Some(bound.stored.profile.selected_market_ticker.clone());
        snapshot.manifests.config_fingerprint =
            Some(bound.stored.active_config_fingerprint.clone());
        if let Some(model) = artifact.model_version.as_ref() {
            snapshot.manifests.model_version = Some(model.clone());
        }
        let desktop_active = desktop_session
            .as_ref()
            .is_some_and(|status| !status.finished);
        if mode != EngineMode::Live
            && let Some(status) = desktop_session.as_ref()
        {
            project_desktop_status(&mut snapshot, status);
        }
        snapshot.mode_controls = mode_controls(
            mode,
            profile_configured,
            mode != EngineMode::Live && desktop_active,
            mode != EngineMode::Live && session_start_ready,
            false,
            false,
            mode != EngineMode::Live && desktop_active,
            snapshot.lifecycle.can_kill,
            kill_engaged,
        );
        // Lifecycle can_* must stay truthful: no live ARM/START without live supervisor.
        if mode != EngineMode::Live {
            snapshot.lifecycle.can_arm = false;
            snapshot.lifecycle.can_start = snapshot.mode_controls.start_available;
            snapshot.lifecycle.can_stop = snapshot.mode_controls.stop_available;
            snapshot.lifecycle.arm_acknowledgement_hint = match mode {
                EngineMode::Replay => {
                    "Replay does not use live ARM. Validate the three distinct I/O paths before RUN REPLAY."
                        .to_owned()
                }
                EngineMode::Shadow => {
                    "Shadow does not use live ARM. Validate the three distinct I/O paths before RUN SHADOW."
                        .to_owned()
                }
                EngineMode::Live => snapshot.lifecycle.arm_acknowledgement_hint.clone(),
            };
            snapshot.lifecycle.start_acknowledgement_hint = match mode {
                EngineMode::Replay => {
                    "RUN REPLAY starts the production coordinator with NoWriteSink and no exchange authority."
                        .to_owned()
                }
                EngineMode::Shadow => {
                    "RUN SHADOW starts the production coordinator with NoWriteSink and no exchange authority."
                        .to_owned()
                }
                EngineMode::Live => snapshot.lifecycle.start_acknowledgement_hint.clone(),
            };
        }
    }
    DesktopPayload {
        snapshot,
        commands: BOUNDED_COMMANDS,
        operator_profile: profile.status(),
        live_session,
        desktop_session,
        desktop_stop,
        session_io: session_io.cloned(),
    }
}

fn current_payload(state: &AppState) -> Result<DesktopPayload, String> {
    let shell = state.shell.lock().map_err(map_err)?;
    let profile = state.profile.lock().map_err(map_err)?;
    let live = state.live.lock().map_err(map_err)?;
    let desktop = state.desktop_session.lock().map_err(map_err)?;
    let artifact = state.artifact.lock().map_err(map_err)?;
    let session_io = state.session_io.lock().map_err(map_err)?;
    let desktop_stop = *state.desktop_stop.lock().map_err(map_err)?;
    Ok(payload(
        &shell,
        &profile,
        live.as_ref(),
        desktop.as_ref(),
        &artifact,
        session_io.as_ref(),
        desktop_stop,
    ))
}

#[allow(clippy::too_many_lines)]
fn project_live_status(
    snapshot: &mut UiSnapshot,
    bound: Option<&BoundOperatorProfile>,
    status: &LiveSessionStatus,
) {
    if let Some(bound) = bound {
        snapshot.header.mode = bound.stored.profile.mode;
        snapshot.header.mode_label =
            format!("{:?}", bound.stored.profile.mode).to_ascii_uppercase();
    }
    snapshot.header.market_ticker = Some(status.market_ticker.clone());
    snapshot.header.snapshot_sequence = status.decisions;
    if let Some(contract) = status.resolved_contract.as_ref() {
        snapshot.header.window_remaining_label = live_receive_clock_now().map_or_else(
            || "UNAVAILABLE".to_owned(),
            |now| format!("{} ns", contract.market_close_ns.saturating_sub(now)),
        );
    }
    snapshot.lifecycle.state = status.lifecycle_state;
    snapshot.lifecycle.state_label = format!("{:?}", status.lifecycle_state).to_ascii_uppercase();
    snapshot.lifecycle.prerequisites_state = status.prerequisites.as_ref().map_or_else(
        || "CHECKING".to_owned(),
        |prerequisites| {
            if prerequisites.ready_for_arm() {
                "READY".to_owned()
            } else {
                "FAILED".to_owned()
            }
        },
    );
    snapshot
        .lifecycle
        .fault_reason
        .clone_from(&status.last_error);
    snapshot.lifecycle.can_arm = status.phase == LiveConnectionPhase::PrerequisitesReady;
    snapshot.lifecycle.can_start = status.phase == LiveConnectionPhase::Armed;
    snapshot.lifecycle.can_stop = !status.finished;
    snapshot.lifecycle.can_kill = !status.finished;
    "ARM is accepted only after every concrete prerequisite is READY."
        .clone_into(&mut snapshot.lifecycle.arm_acknowledgement_hint);
    "START is accepted only from ARMED and before configured time boundaries."
        .clone_into(&mut snapshot.lifecycle.start_acknowledgement_hint);
    snapshot.entitlement.live_write_entitled = status.new_risk_allowed;
    snapshot.entitlement.live_write_label = if status.new_risk_allowed {
        "NEW_RISK_ALLOWED".to_owned()
    } else {
        "NEW_RISK_DENIED".to_owned()
    };
    snapshot.entitlement.gateway_attached = status.gateway_attached;
    snapshot.entitlement.coordinator_attached = status.coordinator_attached;
    snapshot.entitlement.credentials_loaded = status.credentials_loaded;
    snapshot.entitlement.lease_state = if status.writes_attached {
        "OWNED".to_owned()
    } else {
        "IDLE".to_owned()
    };
    snapshot.entitlement.reconciliation_state = status.prerequisites.as_ref().map_or_else(
        || "CHECKING".to_owned(),
        |prerequisites| {
            if prerequisites.orders_reconciled && prerequisites.position_reconciled {
                "RECONCILED".to_owned()
            } else {
                "INCOMPLETE".to_owned()
            }
        },
    );
    snapshot
        .manifests
        .config_fingerprint
        .clone_from(&status.config_fingerprint);
    let decision_health = status
        .last_decision
        .as_ref()
        .map_or(&[][..], |decision| decision.lane_health.as_slice());
    let transport_health = status
        .transport_health
        .iter()
        .map(|health| live_lane_pane(health, "transport"));
    let model_health = decision_health
        .iter()
        .map(|health| live_lane_pane(health, "model"));
    snapshot.lanes = transport_health.chain(model_health).collect();
    if let Some(operational) = status.operational.as_ref() {
        let pending = operational
            .pending_yes_count_micros
            .saturating_add(operational.pending_no_count_micros);
        snapshot.position.yes_count_micros = operational.yes_count_micros;
        snapshot.position.no_count_micros = operational.no_count_micros;
        snapshot.position.yes_display = format_fixed_micros(operational.yes_count_micros, "");
        snapshot.position.no_display = format_fixed_micros(operational.no_count_micros, "");
        snapshot.position.pessimistic_pending_micros = pending;
        snapshot.position.pessimistic_pending_display = format_fixed_micros(pending, "");
        snapshot.position.net_exposure_display = format_fixed_micros(
            operational
                .yes_count_micros
                .saturating_sub(operational.no_count_micros),
            "",
        );
        snapshot.position.capital_allocation_micros = Some(operational.capital_allocation_micros);
        snapshot.position.capital_allocation_display =
            format_fixed_micros(operational.capital_allocation_micros, "$");
        snapshot.position.pessimistic_capital_committed_micros =
            Some(operational.pessimistic_capital_committed_micros);
        snapshot.position.pessimistic_capital_committed_display =
            format_fixed_micros(operational.pessimistic_capital_committed_micros, "$");
        snapshot.position.remaining_capital_micros = Some(operational.remaining_capital_micros);
        snapshot.position.remaining_capital_display =
            format_fixed_micros(operational.remaining_capital_micros, "$");
        snapshot.position.preferred_full_scale_funds_micros =
            Some(operational.preferred_full_scale_funds_micros);
        snapshot.position.preferred_full_scale_funds_display =
            format_fixed_micros(operational.preferred_full_scale_funds_micros, "$");
        snapshot.position.conservative_pnl_micros = Some(operational.conservative_pnl_micros);
        snapshot.position.conservative_pnl_display =
            format_fixed_micros(operational.conservative_pnl_micros, "$");
        "LIVE_SUPERVISOR".clone_into(&mut snapshot.position.ownership_state);
        snapshot.position.note = if operational.risk_stop_required {
            "Conservative mark-to-executable P&L has reached a configured risk-stop boundary."
                .to_owned()
        } else {
            "Authoritative reconciled position, pessimistic pending exposure, and conservative mark-to-executable P&L."
                .to_owned()
        };

        snapshot.orders.reconciliation_state = if operational.orders_reconciled {
            "RECONCILED".to_owned()
        } else {
            "RECOVERY_REQUIRED".to_owned()
        };
        snapshot.orders.open_orders = operational
            .open_orders
            .iter()
            .map(|order| OpenOrderRow {
                client_order_id: order.client_order_id.clone(),
                side: order.side.clone(),
                action: order.action.clone(),
                quantity_display: format_fixed_micros(order.quantity_micros, ""),
                limit_price_display: format_fixed_micros(order.limit_price_micros, "$"),
                state: order.state.clone(),
                age_label: format!("last transition {} ns", order.last_transition_at_ns),
            })
            .collect();
        snapshot.orders.recent_fills = operational
            .recent_fills
            .iter()
            .map(|fill| OpenOrderRow {
                client_order_id: format!("{} / {}", fill.client_order_id, fill.trade_id),
                side: fill.side.clone(),
                action: fill.action.clone(),
                quantity_display: format_fixed_micros(fill.quantity_micros, ""),
                limit_price_display: format_fixed_micros(fill.price_micros, "$"),
                state: match fill.fee_micros {
                    Some(fee) => format!("FILLED · fee {}", format_fixed_micros(fee, "$")),
                    None => "FILLED · fee not reported on fill frame".to_owned(),
                },
                age_label: format!("matched {} ns", fill.matched_at_ns),
            })
            .collect();
        snapshot.orders.last_transition = operational
            .open_orders
            .iter()
            .max_by_key(|order| order.last_transition_at_ns)
            .map(|order| {
                format!(
                    "{} {} @ {}",
                    order.client_order_id, order.state, order.last_transition_at_ns
                )
            });
        snapshot.orders.unknown_ownership = !operational.orders_reconciled;
        "Open rows and the 64 most recent private fills come from live durable execution state."
            .clone_into(&mut snapshot.orders.note);
    }
    status
        .prerequisites
        .as_ref()
        .map_or("CHECKING", |prerequisites| {
            if prerequisites.critical_recorder_usable {
                "USABLE"
            } else {
                "UNUSABLE"
            }
        })
        .clone_into(&mut snapshot.recorder.critical_path_state);
    if let Some(decision) = status.last_decision.as_ref() {
        snapshot.header.receive_clock_ns = Some(decision.decided_at.raw());
        snapshot.manifests.source_manifest_id = Some(decision.source_manifest_id.clone());
        snapshot.manifests.model_version = Some(decision.model_version.clone());
        snapshot.proposals.rows = decision
            .proposals
            .iter()
            .map(|proposal| live_proposal_row(proposal, proposal == &decision.selected))
            .collect();
        live_action_label(decision.selected.action)
            .clone_into(&mut snapshot.proposals.selected_label);
        "The selector continuously reconciles the actual signed position toward the latest strategic target."
            .clone_into(&mut snapshot.proposals.note);
        snapshot.decision.decision_id = Some(decision.decision_id.clone());
        snapshot.decision.decided_at_ns = Some(decision.decided_at.raw());
        snapshot.decision.input_sequence = Some(decision.input_sequence);
        snapshot.decision.config_fingerprint = Some(decision.config_fingerprint.clone());
        snapshot.decision.source_manifest_id = Some(decision.source_manifest_id.clone());
        snapshot.decision.model_version = Some(decision.model_version.clone());
        snapshot.decision.selected_action =
            Some(live_action_label(decision.selected.action).to_owned());
        snapshot.decision.evidence_count = decision.evidence.len() as u64;
        snapshot.decision.proposal_count = decision.proposals.len() as u64;
        snapshot.decision.decline_count = decision.declines.len() as u64;
        snapshot.decision.reconstructable = true;
        "The exact normalized event and decision are appended to prototype-local journals."
            .clone_into(&mut snapshot.decision.note);
        if let Some(target) = decision.strategic_target.as_ref() {
            snapshot.dual_momentum.settlement_log_odds = Some(target.signed_scale);
            snapshot.dual_momentum.settlement_log_odds_label =
                format!("{:+.6} × Q_op", target.signed_scale);
            snapshot.dual_momentum.residual_log_odds =
                Some(target.residual_signed_count_micros as f64 / 1_000_000.0);
            snapshot.dual_momentum.residual_log_odds_label =
                format_fixed_micros(target.residual_signed_count_micros, "");
            snapshot.dual_momentum.fisher_gap = Some(target.turn_probability);
            snapshot.dual_momentum.fisher_gap_label = format!("{:.6}", target.turn_probability);
            snapshot.dual_momentum.dual_valid = true;
            "ACTIVE SIGNED TARGET".clone_into(&mut snapshot.dual_momentum.validity_label);
            snapshot.dual_momentum.note = format!(
                "{} active source voices; uncertainty {:.6}; every configured voice retains a positive weight.",
                target.active_source_count, target.uncertainty
            );
            snapshot.causal.momentum_label =
                format!("{:?} {:+.6}", target.side, target.signed_scale).to_ascii_uppercase();
            snapshot.causal.phase_label = target.contract_clock.as_ref().map_or_else(
                || format!("{:?}", target.expression).to_ascii_uppercase(),
                |clock| format!("{:?} / {:?}", clock.phase, target.expression).to_ascii_uppercase(),
            );
            "10 ms active pass + multi-horizon bank"
                .clone_into(&mut snapshot.causal.response_kernel_label);
            snapshot.causal.extremum_label =
                format_fixed_micros(target.desired_signed_count_micros, "");
            snapshot.causal.signed_area_label =
                format_fixed_micros(target.residual_signed_count_micros, "");
            snapshot.causal.impulse_ids = target
                .source_voices
                .iter()
                .map(|voice| voice.source_id.clone())
                .collect();
            snapshot.causal.note = target.contract_clock.as_ref().map_or_else(
                || "Stale, sparse, inverse, and temporarily disconnected observations change reliability and uncertainty; they do not erase the target.".to_owned(),
                |clock| format!(
                    "Stale, sparse, inverse, one-sided, and disconnected observations stay active. Contract close runway: {} ns; closing average began at {}.",
                    clock.remaining_to_close_ns, clock.closing_average_start_ns
                ),
            );
            snapshot.uncertainty.feed_variance = Some(target.uncertainty);
            snapshot.uncertainty.total_variance_label = format!("{:.6}", target.uncertainty);
            "Live target uncertainty includes age, disagreement, gaps, missingness, and contract-coordinate quality."
                .clone_into(&mut snapshot.uncertainty.note);
        }
    }
    snapshot.declines = live_declines(status);
    snapshot.truth_note = format!(
        "Live service phase {:?}. Connected={}, preflight_ready={}, armed={}, running={}, new_risk_allowed={}, reduction_allowed={}, writes_attached={}.",
        status.phase,
        status.gateway_attached,
        status.phase == LiveConnectionPhase::PrerequisitesReady,
        status.phase == LiveConnectionPhase::Armed,
        status.phase == LiveConnectionPhase::Live,
        status.new_risk_allowed,
        status.reduction_allowed,
        status.writes_attached,
    );
}

fn project_desktop_status(snapshot: &mut UiSnapshot, status: &DesktopSessionStatus) {
    let mode = status.mode.engine_mode();
    snapshot.header.mode = mode;
    snapshot.header.mode_label = format!("{mode:?}").to_ascii_uppercase();
    snapshot.lifecycle.state = dms_domain::GatewayState::Dormant;
    snapshot.lifecycle.state_label = format!("{:?}", status.phase)
        .replace('_', " ")
        .to_ascii_uppercase();
    match status.phase {
        DesktopSessionPhase::Queued => "QUEUED",
        DesktopSessionPhase::Validating => "VALIDATING",
        DesktopSessionPhase::Evaluating => "EVALUATING",
        DesktopSessionPhase::Completed => "COMPLETED",
        DesktopSessionPhase::Failed => "FAILED",
        DesktopSessionPhase::StoppedBeforeEvaluation => "STOPPED_BEFORE_EVALUATION",
    }
    .clone_into(&mut snapshot.lifecycle.prerequisites_state);
    snapshot.lifecycle.fault_reason.clone_from(&status.error);
    snapshot.lifecycle.can_arm = false;
    snapshot.lifecycle.can_start = false;
    snapshot.lifecycle.can_stop = !status.finished;
    snapshot.entitlement.live_write_entitled = false;
    "NEW_RISK_DENIED".clone_into(&mut snapshot.entitlement.live_write_label);
    snapshot.entitlement.gateway_attached = false;
    snapshot.entitlement.coordinator_attached =
        matches!(status.phase, DesktopSessionPhase::Evaluating);
    snapshot.entitlement.credentials_loaded = status.authority.credentials_loaded;
    "IDLE".clone_into(&mut snapshot.entitlement.lease_state);
    "NOT_APPLICABLE".clone_into(&mut snapshot.entitlement.reconciliation_state);
    "Replay/shadow carries no live inventory, pending exposure, or exchange authority."
        .clone_into(&mut snapshot.position.note);
    if let Some(summary) = status.summary.as_ref() {
        snapshot.header.snapshot_sequence = summary.decision_count as u64;
        if let Some(contract) = summary.verified_market_contract.as_ref() {
            snapshot.header.market_ticker = Some(contract.market_ticker.clone());
        }
        snapshot
            .manifests
            .source_manifest_id
            .clone_from(&summary.last_decision_source_manifest_id);
        snapshot
            .manifests
            .config_fingerprint
            .clone_from(&Some(summary.config_fingerprint.clone()));
        snapshot.manifests.model_version = Some(summary.math_config.model_version.clone());
        snapshot
            .decision
            .decision_id
            .clone_from(&summary.last_decision_id);
        snapshot.decision.config_fingerprint = Some(summary.config_fingerprint.clone());
        snapshot
            .decision
            .source_manifest_id
            .clone_from(&summary.last_decision_source_manifest_id);
        snapshot.decision.model_version = Some(summary.math_config.model_version.clone());
        snapshot.decision.reconstructable = false;
        snapshot.decision.note = format!(
            "Terminal summary only. Reconstruct {} decisions from {} with SHA-256 {}.",
            summary.decision_count,
            summary.decisions_path.display(),
            summary.decisions_sha256
        );
        "COMPLETE".clone_into(&mut snapshot.recorder.critical_path_state);
        snapshot.recorder.note = format!(
            "Replay journal {} and decision artifact {} completed atomically under deployment manifest {}.",
            summary.journal_path.display(),
            summary.decisions_path.display(),
            summary.deployment_manifest_id,
        );
    }
    snapshot.declines = status.error.as_ref().map_or_else(Vec::new, |error| {
        vec![decline("DESKTOP_SESSION_ERROR", error)]
    });
    snapshot.truth_note = format!(
        "{mode:?} service phase {:?}. finished={}, stop_requested={}, credentials_loaded={}, feed_connected={}, writer_lease_acquired={}, exchange_write_authority={}, order_writes={}.",
        status.phase,
        status.finished,
        status.stop_requested,
        status.authority.credentials_loaded,
        status.authority.feed_connected,
        status.authority.writer_lease_acquired,
        status.authority.exchange_write_authority,
        status.authority.order_writes,
    );
}

fn format_fixed_micros(value: i64, prefix: &str) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let absolute = value.unsigned_abs();
    format!(
        "{sign}{prefix}{}.{:06}",
        absolute / 1_000_000,
        absolute % 1_000_000
    )
}

fn live_declines(status: &LiveSessionStatus) -> Vec<DeclineFactPane> {
    let mut rows = Vec::new();
    if let Some(error) = status.last_error.as_ref() {
        rows.push(decline("LIVE_SESSION_ERROR", error));
    }
    let Some(prerequisites) = status.prerequisites.as_ref() else {
        rows.push(decline(
            "PREFLIGHT_IN_PROGRESS",
            "Wait for the connection and concrete prerequisite checks to finish.",
        ));
        return rows;
    };
    for (passed, code, recovery) in [
        (
            prerequisites.market_selected,
            "MARKET_SELECTED",
            "Select an exact reviewed market ticker.",
        ),
        (
            prerequisites.clock_valid,
            "CLOCK_VALID",
            "Restore exchange/local clock discipline.",
        ),
        (
            prerequisites.market_rules_valid,
            "MARKET_RULES_VALID",
            "Resolve the current exchange market descriptor.",
        ),
        (
            prerequisites.fee_schedule_resolved,
            "FEE_SCHEDULE_RESOLVED",
            "Review and resolve the active fee schedule.",
        ),
        (
            prerequisites.kalshi_book_synchronized,
            "KALSHI_BOOK_SYNCHRONIZED",
            "Wait for a fresh synchronized Kalshi book.",
        ),
        (
            prerequisites.orders_reconciled,
            "ORDERS_RECONCILED",
            "Complete selected-market order reconciliation.",
        ),
        (
            prerequisites.position_reconciled,
            "POSITION_RECONCILED",
            "Complete selected-market position reconciliation.",
        ),
        (
            prerequisites.unknown_creates_resolved,
            "UNKNOWN_CREATES_RESOLVED",
            "Resolve every unknown create disposition.",
        ),
        (
            prerequisites.cancel_capacity_reserved,
            "CANCEL_CAPACITY_RESERVED",
            "Increase or restore reserved cancellation capacity.",
        ),
        (
            prerequisites.gateway_can_manage_exposure,
            "GATEWAY_CAN_MANAGE_EXPOSURE",
            "Restore the authenticated gateway before ARM.",
        ),
        (
            prerequisites.critical_recorder_usable,
            "CRITICAL_RECORDER_USABLE",
            "Restore the critical recorder.",
        ),
        (
            prerequisites.write_credentials_available,
            "WRITE_CREDENTIALS_AVAILABLE",
            "Repair the configured credential reference.",
        ),
    ] {
        if !passed {
            rows.push(decline(code, recovery));
        }
    }
    rows
}

fn decline(code: &str, recovery: &str) -> DeclineFactPane {
    DeclineFactPane {
        code: code.to_owned(),
        scope_label: "global".to_owned(),
        observed_at_ns: None,
        measured_value: Some(0.0),
        measured_label: "FAIL".to_owned(),
        threshold_or_margin: Some(1.0),
        threshold_label: "REQUIRED".to_owned(),
        recovery_condition: recovery.to_owned(),
        pass_count: 0,
        fail_count: 1,
        recent_pass_rate_ppm: Some(0),
        recent_pass_rate_label: "0%".to_owned(),
    }
}

fn map_err(error: impl ToString) -> String {
    error.to_string()
}

#[tauri::command]
fn get_snapshot(state: State<'_, AppState>) -> Result<DesktopPayload, String> {
    current_payload(&state)
}

#[tauri::command]
fn save_operator_profile(
    state: State<'_, AppState>,
    profile: OperatorProfile,
) -> Result<DesktopPayload, String> {
    if state
        .live
        .lock()
        .map_err(map_err)?
        .as_ref()
        .is_some_and(|live| !live.status().finished)
    {
        return Err("LIVE_SESSION_ACTIVE: stop the current session before changing profile".into());
    }
    if state
        .desktop_session
        .lock()
        .map_err(map_err)?
        .as_ref()
        .is_some_and(|session| !session.status().finished)
    {
        return Err(
            "DESKTOP_SESSION_ACTIVE: stop or await replay/shadow before changing profile".into(),
        );
    }
    let bound = bind_profile_from_file(&profile).map_err(map_err)?;
    let artifact = refresh_artifact_for_profile(&bound);
    {
        let mut profile_session = state.profile.lock().map_err(map_err)?;
        save_bound_profile(&profile_session.storage_path, &bound).map_err(map_err)?;
        profile_session.bound = Some(bound);
        profile_session.validation_error = None;
    }
    {
        let mut artifact_state = state.artifact.lock().map_err(map_err)?;
        *artifact_state = artifact;
    }
    {
        let mut session_io = state.session_io.lock().map_err(map_err)?;
        *session_io = None;
    }
    current_payload(&state)
}

#[tauri::command]
fn inspect_math_artifact(state: State<'_, AppState>) -> Result<DesktopPayload, String> {
    let bound = {
        let profile = state.profile.lock().map_err(map_err)?;
        profile
            .bound
            .clone()
            .ok_or_else(|| {
                "PROFILE_REQUIRED: validate and save an operator profile before inspecting the math artifact"
                    .to_owned()
            })?
    };
    let pane = refresh_artifact_for_profile(&bound);
    {
        let mut artifact = state.artifact.lock().map_err(map_err)?;
        *artifact = pane;
    }
    current_payload(&state)
}

#[tauri::command]
fn validate_session_io(
    state: State<'_, AppState>,
    request: SessionIoRequest,
) -> Result<DesktopPayload, String> {
    let artifact = state.artifact.lock().map_err(map_err)?.clone();
    let validation = validate_session_io_request(&request, Some(&artifact));
    {
        let mut session_io = state.session_io.lock().map_err(map_err)?;
        *session_io = Some(validation);
    }
    current_payload(&state)
}

#[tauri::command]
fn prepare_session_request(
    state: State<'_, AppState>,
    request: SessionIoRequest,
) -> Result<DesktopPayload, String> {
    let artifact = state.artifact.lock().map_err(map_err)?.clone();
    let validation = prepare_session_io_request(&request, Some(&artifact));
    {
        let mut session_io = state.session_io.lock().map_err(map_err)?;
        *session_io = Some(validation);
    }
    current_payload(&state)
}

#[allow(clippy::too_many_lines)]
fn start_desktop_service_session(
    state: &AppState,
    request: SessionIoRequest,
    expected_mode: EngineMode,
) -> Result<DesktopPayload, String> {
    if request.mode != expected_mode {
        return Err(format!(
            "SESSION_MODE_MISMATCH: command requires {expected_mode:?}, request supplied {:?}",
            request.mode
        ));
    }
    if state
        .shell
        .lock()
        .map_err(map_err)?
        .snapshot()
        .lifecycle
        .kill_state
        == "ENGAGED"
    {
        return Err("KILL_ENGAGED: clear the local kill state before starting new work".to_owned());
    }

    let bound = state
        .profile
        .lock()
        .map_err(map_err)?
        .bound
        .clone()
        .ok_or_else(|| {
            "PROFILE_REQUIRED: validate and save an operator profile first".to_owned()
        })?;
    let profile = &bound.stored.profile;
    if profile.mode != expected_mode
        || request.runtime_config_path != profile.runtime_config_path
        || request.math_config_path != profile.math_config_path
        || request.market_ticker != profile.selected_market_ticker
        || request.series_ticker != profile.selected_series_ticker
        || request.market_end_epoch_ms != profile.market_end_epoch_ms
    {
        return Err(
            "SESSION_PROFILE_MISMATCH: request identity and config paths must exactly match the active bound operator profile"
                .to_owned(),
        );
    }
    if state
        .live
        .lock()
        .map_err(map_err)?
        .as_ref()
        .is_some_and(|session| !session.status().finished)
    {
        return Err("LIVE_SESSION_ACTIVE: stop live mode before replay or shadow".to_owned());
    }

    {
        let desktop = state.desktop_session.lock().map_err(map_err)?;
        if desktop
            .as_ref()
            .is_some_and(|session| !session.status().finished)
        {
            return Err("DESKTOP_SESSION_ACTIVE: stop or await the current session".to_owned());
        }
    }

    // Start authority uses a fresh, parsed-and-hashed math binding. The worker
    // receives that binding rather than rereading a mutable file after start.
    let replay_inspection = inspect_replay(&request.input_path, true).map_err(map_err)?;
    let replay_clock = replay_inspection
        .manifest
        .last_receive_time
        .map(dms_domain::TimestampNs::raw);
    let math_binding =
        validate_math_config_at(&request.math_config_path, replay_clock).map_err(map_err)?;
    let mut artifact = project_math_config(&request.math_config_path, math_binding.config(), None);
    artifact.math_config_sha256 = Some(math_binding.report().sha256.clone());
    {
        let mut current_artifact = state.artifact.lock().map_err(map_err)?;
        *current_artifact = artifact.clone();
    }
    let mut validation = validate_session_io_request(&request, Some(&artifact));
    {
        let mut session_io = state.session_io.lock().map_err(map_err)?;
        *session_io = Some(validation.clone());
    }
    if !validation.accepted {
        return Err(format!("{}: {}", validation.code, validation.message));
    }

    let market_contract = ReplayMarketContract {
        market_ticker: profile.selected_market_ticker.clone(),
        series_ticker: profile.selected_series_ticker.clone(),
        end_ns: profile.market_end_ns().map_err(map_err)?,
        averaging_ns: profile.final_averaging_window_ns,
        target_micros: profile.target_micros,
        final_observation_count: profile.final_observation_count,
        comparison: profile.settlement_comparison,
    };
    let mut desktop = state.desktop_session.lock().map_err(map_err)?;
    if desktop
        .as_ref()
        .is_some_and(|session| !session.status().finished)
    {
        return Err("DESKTOP_SESSION_ACTIVE: stop or await the current session".to_owned());
    }
    let mode = DesktopSessionMode::try_from(expected_mode).map_err(map_err)?;
    *desktop = Some(spawn_desktop_session(DesktopSessionRequest {
        mode,
        runtime_config_path: request.runtime_config_path.clone(),
        bound_runtime_config: Some(bound.runtime_config),
        bound_math_config: Some(math_binding),
        market_contract: Some(market_contract),
        math_config_path: request.math_config_path.clone(),
        events_path: request.input_path.clone(),
        journal_path: request.journal_path.clone(),
        decisions_path: request.decisions_path.clone(),
        fail_on_sequence_gap: true,
    }));
    validation.mark_service_attached();
    {
        let mut session_io = state.session_io.lock().map_err(map_err)?;
        *session_io = Some(validation);
    }
    *state.desktop_stop.lock().map_err(map_err)? = None;
    drop(desktop);
    current_payload(state)
}

#[tauri::command]
fn start_replay_session(
    state: State<'_, AppState>,
    request: SessionIoRequest,
) -> Result<DesktopPayload, String> {
    start_desktop_service_session(&state, request, EngineMode::Replay)
}

#[tauri::command]
fn start_shadow_session(
    state: State<'_, AppState>,
    request: SessionIoRequest,
) -> Result<DesktopPayload, String> {
    start_desktop_service_session(&state, request, EngineMode::Shadow)
}

#[tauri::command]
fn connect(state: State<'_, AppState>) -> Result<DesktopPayload, String> {
    if state
        .shell
        .lock()
        .map_err(map_err)?
        .snapshot()
        .lifecycle
        .kill_state
        == "ENGAGED"
    {
        return Err("KILL_ENGAGED: clear the local kill state by runbook before connecting".into());
    }
    if state
        .desktop_session
        .lock()
        .map_err(map_err)?
        .as_ref()
        .is_some_and(|session| !session.status().finished)
    {
        return Err("DESKTOP_SESSION_ACTIVE: await replay/shadow before live connect".to_owned());
    }
    let bound = state
        .profile
        .lock()
        .map_err(map_err)?
        .bound
        .clone()
        .ok_or_else(|| {
            "PROFILE_REQUIRED: validate and save an operator profile first".to_owned()
        })?;
    if bound.stored.profile.mode != EngineMode::Live {
        return Err("LIVE_MODE_REQUIRED: select live mode before connecting live services".into());
    }
    let mut live = state.live.lock().map_err(map_err)?;
    if live
        .as_ref()
        .is_some_and(|session| !session.status().finished)
    {
        return Err("LIVE_SESSION_ACTIVE: a live connection already exists".into());
    }
    let profile = &bound.stored.profile;
    let live_clock_ns = live_receive_clock_now()
        .ok_or_else(|| "LIVE_CLOCK_UNAVAILABLE: cannot classify the math artifact".to_owned())?;
    let math_binding =
        validate_math_config_at(&profile.math_config_path, Some(live_clock_ns)).map_err(map_err)?;
    let mut connected_artifact = project_math_config(
        &profile.math_config_path,
        math_binding.config(),
        Some(live_clock_ns),
    );
    connected_artifact.math_config_sha256 = Some(math_binding.report().sha256.clone());
    {
        let mut current_artifact = state.artifact.lock().map_err(map_err)?;
        *current_artifact = connected_artifact;
    }
    let request = LiveRunRequest {
        runtime_config_path: profile.runtime_config_path.clone(),
        bound_runtime_config: Some(bound.runtime_config.clone()),
        math_config_path: profile.math_config_path.clone(),
        bound_math_config: Some(math_binding),
        market_ticker: profile.selected_market_ticker.clone(),
        series_ticker: profile.selected_series_ticker.clone(),
        market_end_ns: profile.market_end_ns().map_err(map_err)?,
        final_averaging_window_ns: profile.final_averaging_window_ns,
        target_micros: profile.target_micros,
        final_observation_count: profile.final_observation_count,
        settlement_comparison: profile.settlement_comparison,
        arm_acknowledgement: bound.runtime_config.operator_acknowledgements.arm.clone(),
        start_acknowledgement: bound.runtime_config.operator_acknowledgements.start.clone(),
    };
    *live = Some(spawn_live(request));
    drop(live);
    current_payload(&state)
}

#[tauri::command]
fn arm(state: State<'_, AppState>, acknowledgement: String) -> Result<DesktopPayload, String> {
    let sent = {
        let live = state.live.lock().map_err(map_err)?;
        if let Some(live) = live.as_ref() {
            live.command(LiveControlCommand::Arm {
                acknowledgement: acknowledgement.clone(),
            })
            .map_err(map_err)?;
            true
        } else {
            false
        }
    };
    if sent {
        return current_payload(&state);
    }
    let mut shell = state.shell.lock().map_err(map_err)?;
    let result = shell.apply(BoundedCommand::Arm { acknowledgement });
    if !result.accepted {
        return Err(format!("{}: {}", result.code, result.message));
    }
    drop(shell);
    current_payload(&state)
}

#[tauri::command]
fn start(state: State<'_, AppState>, acknowledgement: String) -> Result<DesktopPayload, String> {
    let sent = {
        let live = state.live.lock().map_err(map_err)?;
        if let Some(live) = live.as_ref() {
            live.command(LiveControlCommand::Start {
                acknowledgement: acknowledgement.clone(),
            })
            .map_err(map_err)?;
            true
        } else {
            false
        }
    };
    if sent {
        return current_payload(&state);
    }
    let mut shell = state.shell.lock().map_err(map_err)?;
    let result = shell.apply(BoundedCommand::Start { acknowledgement });
    if !result.accepted {
        return Err(format!("{}: {}", result.code, result.message));
    }
    drop(shell);
    current_payload(&state)
}

#[tauri::command]
fn stop(state: State<'_, AppState>) -> Result<DesktopPayload, String> {
    let sent = {
        let live = state.live.lock().map_err(map_err)?;
        if let Some(live) = live.as_ref()
            && !live.status().finished
        {
            live.command(LiveControlCommand::Stop).map_err(map_err)?;
            true
        } else {
            false
        }
    };
    if sent {
        return current_payload(&state);
    }
    let desktop_acknowledgement = {
        let desktop = state.desktop_session.lock().map_err(map_err)?;
        desktop.as_ref().map(DesktopSessionHandle::request_stop)
    };
    if let Some(acknowledgement) = desktop_acknowledgement {
        *state.desktop_stop.lock().map_err(map_err)? = Some(acknowledgement);
        return current_payload(&state);
    }
    let mut shell = state.shell.lock().map_err(map_err)?;
    let result = shell.apply(BoundedCommand::Stop);
    if !result.accepted {
        return Err(format!("{}: {}", result.code, result.message));
    }
    drop(shell);
    current_payload(&state)
}

#[tauri::command]
fn engage_kill(state: State<'_, AppState>, confirmation: String) -> Result<DesktopPayload, String> {
    let sent = {
        let live = state.live.lock().map_err(map_err)?;
        if let Some(live) = live.as_ref()
            && !live.status().finished
        {
            live.command(LiveControlCommand::EngageKill {
                confirmation: confirmation.clone(),
            })
            .map_err(map_err)?;
            true
        } else {
            false
        }
    };
    if sent {
        return current_payload(&state);
    }
    let mut shell = state.shell.lock().map_err(map_err)?;
    let result = shell.apply(BoundedCommand::EngageKill { confirmation });
    if !result.accepted {
        return Err(format!("{}: {}", result.code, result.message));
    }
    drop(shell);
    current_payload(&state)
}

#[tauri::command]
fn request_recovery(state: State<'_, AppState>, code: String) -> Result<DesktopPayload, String> {
    if code.trim().is_empty() {
        return Err("recovery code must identify the decline or fault".to_owned());
    }
    let sent = {
        let live = state.live.lock().map_err(map_err)?;
        if let Some(live) = live.as_ref()
            && !live.status().finished
        {
            live.command(LiveControlCommand::RequestRecovery { code: code.clone() })
                .map_err(map_err)?;
            true
        } else {
            false
        }
    };
    if sent {
        return current_payload(&state);
    }
    let mut shell = state.shell.lock().map_err(map_err)?;
    let result = shell.apply(BoundedCommand::RequestRecovery { code });
    if !result.accepted {
        return Err(format!("{}: {}", result.code, result.message));
    }
    drop(shell);
    current_payload(&state)
}

#[tauri::command]
fn export_evidence(state: State<'_, AppState>) -> Result<DesktopPayload, String> {
    let mut shell = state.shell.lock().map_err(map_err)?;
    let result = shell.apply(BoundedCommand::ExportEvidence);
    if !result.accepted {
        return Err(format!("{}: {}", result.code, result.message));
    }
    drop(shell);
    current_payload(&state)
}

#[tauri::command]
fn set_accent_color(state: State<'_, AppState>, accent: String) -> Result<DesktopPayload, String> {
    let result = {
        let mut shell = state.shell.lock().map_err(map_err)?;
        shell.apply(BoundedCommand::SetAccentColor { accent })
    };
    if !result.accepted {
        return Err(format!("{}: {}", result.code, result.message));
    }
    current_payload(&state)
}

#[tauri::command]
fn quit_app(app: AppHandle, state: State<'_, AppState>) -> Result<(), String> {
    let stop_submitted = {
        let live = state.live.lock().map_err(map_err)?;
        if let Some(live) = live.as_ref()
            && !live.status().finished
        {
            live.command(LiveControlCommand::Stop).map_err(map_err)?;
            true
        } else {
            false
        }
    };
    if stop_submitted {
        return Err(
            "LIVE_SESSION_ACTIVE: STOP was submitted; quit only after supervised shutdown completes"
                .to_owned(),
        );
    }
    let desktop_stop = {
        let desktop = state.desktop_session.lock().map_err(map_err)?;
        desktop
            .as_ref()
            .and_then(|session| (!session.status().finished).then(|| session.request_stop()))
    };
    if let Some(acknowledgement) = desktop_stop {
        *state.desktop_stop.lock().map_err(map_err)? = Some(acknowledgement);
        return Err(format!(
            "DESKTOP_SESSION_ACTIVE: STOP result {acknowledgement:?}; quit only after the replay/shadow session is terminal"
        ));
    }
    {
        let mut shell = state.shell.lock().map_err(map_err)?;
        let _ = shell.apply(BoundedCommand::QuitApp);
    }
    app.exit(0);
    Ok(())
}

fn main() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![
            get_snapshot,
            save_operator_profile,
            connect,
            inspect_math_artifact,
            validate_session_io,
            prepare_session_request,
            start_replay_session,
            start_shadow_session,
            arm,
            start,
            stop,
            engage_kill,
            request_recovery,
            export_evidence,
            set_accent_color,
            quit_app
        ])
        .setup(|app| {
            let profile_directory = prototype_root().join("state/ui");
            let storage_path = profile_directory.join("operator-profile.json");
            let (bound, validation_error) = match load_bound_profile(&storage_path) {
                Ok(Some(bound)) => (Some(bound), None),
                Ok(None) => match seed_prototype_profile(&storage_path) {
                    Ok(bound) => (bound, None),
                    Err(error) => (None, Some(error)),
                },
                Err(error) => (None, Some(error.to_string())),
            };
            let artifact = bound.as_ref().map_or_else(
                || ArtifactReadinessPane::not_loaded(None),
                refresh_artifact_for_profile,
            );
            let _ = app.manage(AppState {
                shell: Mutex::new(DesktopShell::new_dormant()),
                profile: Mutex::new(ProfileSession {
                    storage_path,
                    bound,
                    validation_error,
                }),
                live: Mutex::new(None),
                desktop_session: Mutex::new(None),
                artifact: Mutex::new(artifact),
                session_io: Mutex::new(None),
                desktop_stop: Mutex::new(None),
            });
            if let Some(window) = app.get_webview_window("main") {
                let _ = window.set_title("DUAL-MOMENTUM SCALPER · DORMANT");
            }
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("error while running Dual-Momentum Scalper desktop");
}

#[cfg(test)]
mod tests {
    use super::*;
    use dms_service::live_sink::{LiveOpenOrderSnapshot, LiveOperationalSnapshot};
    use dms_ui::{KillConfirmation, mode_controls};

    #[test]
    fn shell_starts_dormant_without_live_entitlement() {
        let shell = DesktopShell::new_dormant();
        let snap = shell.snapshot();
        assert!(!snap.entitlement.live_write_entitled);
        assert!(!snap.entitlement.gateway_attached);
        assert!(!snap.entitlement.credentials_loaded);
        assert_eq!(snap.lifecycle.kill_state, "CLEAR");
        assert!(!snap.artifact.ready);
        assert!(!snap.mode_controls.exchange_authority);
    }

    #[test]
    fn bounded_commands_do_not_attach_gateway() {
        let mut shell = DesktopShell::new_dormant();
        let _ = shell.apply(BoundedCommand::Arm {
            acknowledgement: "x".into(),
        });
        let _ = shell.apply(BoundedCommand::Start {
            acknowledgement: "x".into(),
        });
        let _ = shell.apply(BoundedCommand::EngageKill {
            confirmation: KillConfirmation::EXPECTED.into(),
        });
        let snap = shell.snapshot();
        assert!(!snap.entitlement.gateway_attached);
        assert!(!snap.entitlement.live_write_entitled);
        assert_eq!(snap.lifecycle.kill_state, "ENGAGED");
    }

    #[test]
    fn mode_controls_for_replay_are_not_live_labels() {
        let controls = mode_controls(
            EngineMode::Replay,
            true,
            false,
            false,
            false,
            false,
            true,
            true,
            false,
        );
        assert_eq!(controls.primary_label, "VALIDATE REPLAY I/O");
        assert_ne!(controls.arm_label, "ARM");
        assert_ne!(controls.start_label, "START");
        assert!(!controls.exchange_authority);
    }

    #[test]
    fn no_browser_owned_trading_state_in_payload_projection() {
        let shell = DesktopShell::new_dormant();
        let profile = ProfileSession {
            storage_path: PathBuf::from("C:\\tmp\\operator-profile.json"),
            bound: None,
            validation_error: None,
        };
        let artifact = ArtifactReadinessPane::not_loaded(None);
        let payload = payload(&shell, &profile, None, None, &artifact, None, None);
        assert_eq!(payload.snapshot.position.yes_count_micros, 0);
        assert!(payload.snapshot.orders.open_orders.is_empty());
        assert!(!payload.snapshot.entitlement.live_write_entitled);
        assert!(payload.session_io.is_none());
    }

    #[test]
    fn desktop_session_projection_never_invents_live_authority() {
        let mut snapshot = DesktopShell::new_dormant().snapshot();
        let status = DesktopSessionStatus {
            mode: DesktopSessionMode::Replay,
            phase: DesktopSessionPhase::Evaluating,
            finished: false,
            stop_requested: false,
            authority: dms_service::desktop_session::DesktopSessionAuthority::NONE,
            summary: None,
            error: None,
        };
        project_desktop_status(&mut snapshot, &status);
        assert_eq!(snapshot.header.mode, EngineMode::Replay);
        assert!(snapshot.lifecycle.can_stop);
        assert!(!snapshot.entitlement.live_write_entitled);
        assert!(!snapshot.entitlement.gateway_attached);
        assert!(!snapshot.entitlement.credentials_loaded);
        assert_eq!(snapshot.entitlement.lease_state, "IDLE");
        assert!(
            snapshot
                .truth_note
                .contains("exchange_write_authority=false")
        );
    }

    #[test]
    fn live_projection_keeps_authorities_separate() {
        let mut snapshot = DesktopShell::new_dormant().snapshot();
        let status = LiveSessionStatus {
            phase: LiveConnectionPhase::Armed,
            lifecycle_state: dms_domain::GatewayState::Armed,
            prerequisites: None,
            credentials_loaded: true,
            gateway_attached: true,
            coordinator_attached: true,
            writes_attached: true,
            finished: false,
            new_risk_allowed: false,
            reduction_allowed: true,
            decisions: 7,
            operational: None,
            market_telemetry: None,
            resolved_contract: None,
            transport_health: Vec::new(),
            last_decision: None,
            config_fingerprint: Some("active-config".to_owned()),
            market_ticker: "KXBTC-TEST".to_owned(),
            last_error: Some("waiting for a fresh book".to_owned()),
        };
        project_live_status(&mut snapshot, None, &status);
        assert_eq!(snapshot.lifecycle.state, dms_domain::GatewayState::Armed);
        assert!(snapshot.entitlement.gateway_attached);
        assert!(!snapshot.entitlement.live_write_entitled);
        assert_eq!(snapshot.entitlement.live_write_label, "NEW_RISK_DENIED");
        assert!(snapshot.truth_note.contains("reduction_allowed=true"));
        assert!(snapshot.truth_note.contains("writes_attached=true"));
        assert_eq!(snapshot.declines[0].code, "LIVE_SESSION_ERROR");
    }

    #[test]
    fn terminal_live_fault_remains_visible_in_the_authoritative_projection() {
        let status = LiveSessionStatus {
            phase: LiveConnectionPhase::Faulted,
            lifecycle_state: dms_domain::GatewayState::Faulted,
            prerequisites: None,
            credentials_loaded: false,
            gateway_attached: false,
            coordinator_attached: false,
            writes_attached: false,
            finished: true,
            new_risk_allowed: false,
            reduction_allowed: false,
            decisions: 0,
            operational: None,
            market_telemetry: None,
            resolved_contract: None,
            transport_health: Vec::new(),
            last_decision: None,
            config_fingerprint: Some("finished-live".to_owned()),
            market_ticker: "KXBTC-OLD".to_owned(),
            last_error: Some("authenticated gateway failed".to_owned()),
        };
        let mut snapshot = DesktopShell::new_dormant().snapshot();
        project_live_status(&mut snapshot, None, &status);
        assert_eq!(snapshot.lifecycle.state, dms_domain::GatewayState::Faulted);
        assert_eq!(
            snapshot.lifecycle.fault_reason.as_deref(),
            Some("authenticated gateway failed")
        );
        assert_eq!(snapshot.declines[0].code, "LIVE_SESSION_ERROR");
        assert!(!snapshot.lifecycle.can_stop);
    }

    #[test]
    fn live_projection_uses_authoritative_operational_snapshot() {
        let mut snapshot = DesktopShell::new_dormant().snapshot();
        let status = LiveSessionStatus {
            phase: LiveConnectionPhase::Live,
            lifecycle_state: dms_domain::GatewayState::Live,
            prerequisites: None,
            credentials_loaded: true,
            gateway_attached: true,
            coordinator_attached: true,
            writes_attached: true,
            finished: false,
            new_risk_allowed: true,
            reduction_allowed: true,
            decisions: 8,
            operational: Some(LiveOperationalSnapshot {
                yes_count_micros: 1_250_000,
                no_count_micros: 250_000,
                pending_yes_count_micros: 100_000,
                pending_no_count_micros: 0,
                capital_allocation_micros: 10_000_000,
                pessimistic_capital_committed_micros: 750_000,
                remaining_capital_micros: 9_250_000,
                preferred_full_scale_funds_micros: 100_000,
                conservative_pnl_micros: -12_500,
                risk_stop_required: false,
                orders_reconciled: true,
                open_orders: vec![LiveOpenOrderSnapshot {
                    client_order_id: "client-1".to_owned(),
                    side: "YES".to_owned(),
                    action: "BUY".to_owned(),
                    quantity_micros: 100_000,
                    limit_price_micros: 490_000,
                    state: "OPEN".to_owned(),
                    last_transition_at_ns: 42,
                }],
                recent_fills: Vec::new(),
            }),
            market_telemetry: None,
            resolved_contract: None,
            transport_health: Vec::new(),
            last_decision: None,
            config_fingerprint: Some("active-config".to_owned()),
            market_ticker: "KXBTC-TEST".to_owned(),
            last_error: None,
        };

        project_live_status(&mut snapshot, None, &status);
        assert_eq!(snapshot.position.yes_count_micros, 1_250_000);
        assert_eq!(snapshot.position.pessimistic_pending_micros, 100_000);
        assert_eq!(
            snapshot.position.pessimistic_capital_committed_micros,
            Some(750_000)
        );
        assert_eq!(snapshot.position.remaining_capital_micros, Some(9_250_000));
        assert_eq!(
            snapshot.position.preferred_full_scale_funds_micros,
            Some(100_000)
        );
        assert_eq!(snapshot.position.conservative_pnl_micros, Some(-12_500));
        assert_eq!(snapshot.position.conservative_pnl_display, "-$0.012500");
        assert_eq!(snapshot.orders.open_orders.len(), 1);
        assert_eq!(snapshot.orders.open_orders[0].client_order_id, "client-1");
        assert_eq!(snapshot.orders.reconciliation_state, "RECONCILED");
    }
}
