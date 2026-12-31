//! Dormant-first lifecycle and write-capability entitlement.

use std::collections::BTreeSet;

use dms_domain::{GatewayState, OperatorCommand, TimestampNs};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Observe,
    Record,
    Evaluate,
    ExportEvidence,
    SubmitNewRisk,
    AmendRisk,
    DecreaseRisk,
    Cancel,
    Reconcile,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HardFaultKind {
    UnreconciledOrders,
    UnreconciledPosition,
    UnknownOrderDisposition,
    CorruptKalshiBook,
    InvalidMarketRules,
    InvalidClock,
    FeeUnresolved,
    CancelCapacityExhausted,
    GatewayUnavailableForExposure,
    ExposureLimit,
    LossLimit,
    OperatorKill,
    CriticalRecorderGap,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)]
pub struct PrerequisiteSnapshot {
    pub market_selected: bool,
    pub clock_valid: bool,
    pub market_rules_valid: bool,
    pub fee_schedule_resolved: bool,
    pub kalshi_book_synchronized: bool,
    pub orders_reconciled: bool,
    pub position_reconciled: bool,
    pub unknown_creates_resolved: bool,
    pub cancel_capacity_reserved: bool,
    pub gateway_can_manage_exposure: bool,
    pub critical_recorder_usable: bool,
    pub write_credentials_available: bool,
}

impl PrerequisiteSnapshot {
    #[must_use]
    pub fn hard_faults(&self) -> BTreeSet<HardFaultKind> {
        let checks = [
            (!self.clock_valid, HardFaultKind::InvalidClock),
            (!self.market_rules_valid, HardFaultKind::InvalidMarketRules),
            (!self.fee_schedule_resolved, HardFaultKind::FeeUnresolved),
            (
                !self.kalshi_book_synchronized,
                HardFaultKind::CorruptKalshiBook,
            ),
            (!self.orders_reconciled, HardFaultKind::UnreconciledOrders),
            (
                !self.position_reconciled,
                HardFaultKind::UnreconciledPosition,
            ),
            (
                !self.unknown_creates_resolved,
                HardFaultKind::UnknownOrderDisposition,
            ),
            (
                !self.cancel_capacity_reserved,
                HardFaultKind::CancelCapacityExhausted,
            ),
            (
                !self.gateway_can_manage_exposure,
                HardFaultKind::GatewayUnavailableForExposure,
            ),
            (
                !self.critical_recorder_usable,
                HardFaultKind::CriticalRecorderGap,
            ),
        ];
        checks
            .into_iter()
            .filter_map(|(failed, fault)| failed.then_some(fault))
            .collect()
    }

    #[must_use]
    pub fn ready_for_arm(&self) -> bool {
        self.market_selected && self.write_credentials_available && self.hard_faults().is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleSnapshot {
    pub state: GatewayState,
    pub entitlements: BTreeSet<Capability>,
    pub hard_faults: BTreeSet<HardFaultKind>,
    pub transition_sequence: u64,
    pub changed_at: TimestampNs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LifecycleTransition {
    pub sequence: u64,
    pub from: GatewayState,
    pub to: GatewayState,
    pub at: TimestampNs,
    pub reason: String,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum LifecycleError {
    #[error("command is not valid while gateway is {0:?}")]
    InvalidState(GatewayState),
    #[error("operator acknowledgement did not match the required text")]
    AcknowledgementMismatch,
    #[error("gateway prerequisites are incomplete")]
    PrerequisitesIncomplete,
    #[error("recovery is blocked by hard faults")]
    RecoveryBlocked,
    #[error("kill confirmation did not match the required text")]
    KillConfirmationMismatch,
}

#[derive(Debug, Clone)]
pub struct LifecycleController {
    state: GatewayState,
    prerequisites: PrerequisiteSnapshot,
    hard_faults: BTreeSet<HardFaultKind>,
    latched_hard_faults: BTreeSet<HardFaultKind>,
    arm_acknowledgement: String,
    start_acknowledgement: String,
    kill_confirmation: String,
    new_risk_suspended: bool,
    transition_sequence: u64,
    changed_at: TimestampNs,
}

impl LifecycleController {
    #[must_use]
    pub fn new(
        prerequisites: PrerequisiteSnapshot,
        arm_acknowledgement: String,
        start_acknowledgement: String,
        kill_confirmation: String,
        now: TimestampNs,
    ) -> Self {
        let hard_faults = prerequisites.hard_faults();
        Self {
            state: GatewayState::Dormant,
            prerequisites,
            hard_faults,
            latched_hard_faults: BTreeSet::new(),
            arm_acknowledgement,
            start_acknowledgement,
            kill_confirmation,
            new_risk_suspended: false,
            transition_sequence: 0,
            changed_at: now,
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> LifecycleSnapshot {
        LifecycleSnapshot {
            state: self.state,
            entitlements: entitlements(
                self.state,
                !self.hard_faults.is_empty() || self.new_risk_suspended,
            ),
            hard_faults: self.hard_faults.clone(),
            transition_sequence: self.transition_sequence,
            changed_at: self.changed_at,
        }
    }

    pub fn evaluate_prerequisites(
        &mut self,
        prerequisites: PrerequisiteSnapshot,
        now: TimestampNs,
    ) -> Option<LifecycleTransition> {
        let previous_faults = self.hard_faults.clone();
        self.prerequisites = prerequisites;
        self.hard_faults = self.latched_hard_faults.clone();
        self.hard_faults.extend(self.prerequisites.hard_faults());

        if !self.hard_faults.is_empty()
            && matches!(
                self.state,
                GatewayState::Armed
                    | GatewayState::Starting
                    | GatewayState::Live
                    | GatewayState::PrerequisitesReady
            )
        {
            return Some(self.transition(
                GatewayState::Faulted,
                now,
                "hard execution/exposure prerequisite failed",
            ));
        }
        if self.state == GatewayState::Dormant
            && self.prerequisites.ready_for_arm()
            && self.hard_faults.is_empty()
        {
            return Some(self.transition(
                GatewayState::PrerequisitesReady,
                now,
                "all mandatory prerequisites passed",
            ));
        }
        if previous_faults != self.hard_faults {
            self.changed_at = now;
        }
        None
    }

    pub fn command(
        &mut self,
        command: &OperatorCommand,
        now: TimestampNs,
    ) -> Result<Option<LifecycleTransition>, LifecycleError> {
        match command {
            OperatorCommand::Arm { acknowledgement } => {
                if self.state != GatewayState::PrerequisitesReady {
                    return Err(LifecycleError::InvalidState(self.state));
                }
                if acknowledgement != &self.arm_acknowledgement {
                    return Err(LifecycleError::AcknowledgementMismatch);
                }
                if !self.prerequisites.ready_for_arm() || !self.hard_faults.is_empty() {
                    return Err(LifecycleError::PrerequisitesIncomplete);
                }
                Ok(Some(self.transition(
                    GatewayState::Armed,
                    now,
                    "operator armed live writes",
                )))
            }
            OperatorCommand::Start { acknowledgement } => {
                if self.state != GatewayState::Armed {
                    return Err(LifecycleError::InvalidState(self.state));
                }
                if acknowledgement != &self.start_acknowledgement {
                    return Err(LifecycleError::AcknowledgementMismatch);
                }
                Ok(Some(self.transition(
                    GatewayState::Starting,
                    now,
                    "operator requested start",
                )))
            }
            OperatorCommand::Stop => {
                if !matches!(
                    self.state,
                    GatewayState::Armed
                        | GatewayState::Starting
                        | GatewayState::Live
                        | GatewayState::Faulted
                ) {
                    return Err(LifecycleError::InvalidState(self.state));
                }
                Ok(Some(self.transition(
                    GatewayState::Stopping,
                    now,
                    "operator requested stop",
                )))
            }
            OperatorCommand::EngageKill { confirmation } => {
                if confirmation != &self.kill_confirmation {
                    return Err(LifecycleError::KillConfirmationMismatch);
                }
                self.latched_hard_faults.insert(HardFaultKind::OperatorKill);
                self.hard_faults.insert(HardFaultKind::OperatorKill);
                Ok(Some(self.transition(
                    GatewayState::Faulted,
                    now,
                    "operator kill engaged",
                )))
            }
            OperatorCommand::RequestRecovery { .. } => {
                if self.state != GatewayState::Faulted {
                    return Err(LifecycleError::InvalidState(self.state));
                }
                if !self.hard_faults.is_empty() {
                    return Err(LifecycleError::RecoveryBlocked);
                }
                Ok(Some(self.transition(
                    GatewayState::Dormant,
                    now,
                    "operator accepted reconciled recovery",
                )))
            }
            OperatorCommand::ExportEvidence => Ok(None),
        }
    }

    pub fn mark_started(
        &mut self,
        now: TimestampNs,
    ) -> Result<LifecycleTransition, LifecycleError> {
        if self.state != GatewayState::Starting || !self.hard_faults.is_empty() {
            return Err(LifecycleError::InvalidState(self.state));
        }
        Ok(self.transition(GatewayState::Live, now, "gateway start completed"))
    }

    pub fn mark_stopped(
        &mut self,
        now: TimestampNs,
    ) -> Result<LifecycleTransition, LifecycleError> {
        if self.state != GatewayState::Stopping {
            return Err(LifecycleError::InvalidState(self.state));
        }
        Ok(self.transition(GatewayState::Dormant, now, "gateway stop completed"))
    }

    pub fn clear_fault_after_reconciliation(&mut self, fault: HardFaultKind, now: TimestampNs) {
        self.latched_hard_faults.remove(&fault);
        self.hard_faults = self.latched_hard_faults.clone();
        self.hard_faults.extend(self.prerequisites.hard_faults());
        self.changed_at = now;
    }

    pub fn engage_hard_fault(
        &mut self,
        fault: HardFaultKind,
        now: TimestampNs,
        reason: &str,
    ) -> LifecycleTransition {
        self.latched_hard_faults.insert(fault);
        self.hard_faults.insert(fault);
        self.transition(GatewayState::Faulted, now, reason)
    }

    pub fn suspend_new_risk(
        &mut self,
        now: TimestampNs,
        reason: &str,
    ) -> Option<LifecycleTransition> {
        if self.new_risk_suspended {
            return None;
        }
        self.new_risk_suspended = true;
        Some(self.transition(self.state, now, reason))
    }

    fn transition(
        &mut self,
        to: GatewayState,
        at: TimestampNs,
        reason: &str,
    ) -> LifecycleTransition {
        let from = self.state;
        self.transition_sequence = self.transition_sequence.saturating_add(1);
        self.state = to;
        self.changed_at = at;
        LifecycleTransition {
            sequence: self.transition_sequence,
            from,
            to,
            at,
            reason: reason.to_owned(),
        }
    }
}

fn entitlements(state: GatewayState, faulted: bool) -> BTreeSet<Capability> {
    let mut values = BTreeSet::from([
        Capability::Observe,
        Capability::Record,
        Capability::Evaluate,
        Capability::ExportEvidence,
    ]);
    if matches!(
        state,
        GatewayState::Armed
            | GatewayState::Starting
            | GatewayState::Live
            | GatewayState::Stopping
            | GatewayState::Faulted
    ) {
        values.extend([
            Capability::Cancel,
            Capability::DecreaseRisk,
            Capability::Reconcile,
        ]);
    }
    if state == GatewayState::Live && !faulted {
        values.extend([Capability::SubmitNewRisk, Capability::AmendRisk]);
    }
    values
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now(value: i64) -> TimestampNs {
        TimestampNs::new(value).unwrap()
    }

    fn ready() -> PrerequisiteSnapshot {
        PrerequisiteSnapshot {
            market_selected: true,
            clock_valid: true,
            market_rules_valid: true,
            fee_schedule_resolved: true,
            kalshi_book_synchronized: true,
            orders_reconciled: true,
            position_reconciled: true,
            unknown_creates_resolved: true,
            cancel_capacity_reserved: true,
            gateway_can_manage_exposure: true,
            critical_recorder_usable: true,
            write_credentials_available: true,
        }
    }

    #[test]
    fn dormant_requires_two_explicit_operator_transitions() {
        let mut controller = LifecycleController::new(
            ready(),
            "arm".to_owned(),
            "start".to_owned(),
            "kill".to_owned(),
            now(1),
        );
        controller.evaluate_prerequisites(ready(), now(2));
        assert_eq!(
            controller.snapshot().state,
            GatewayState::PrerequisitesReady
        );
        controller
            .command(
                &OperatorCommand::Arm {
                    acknowledgement: "arm".to_owned(),
                },
                now(3),
            )
            .unwrap();
        assert_eq!(controller.snapshot().state, GatewayState::Armed);
        controller
            .command(
                &OperatorCommand::Start {
                    acknowledgement: "start".to_owned(),
                },
                now(4),
            )
            .unwrap();
        assert_eq!(controller.snapshot().state, GatewayState::Starting);
        controller.mark_started(now(5)).unwrap();
        assert!(
            controller
                .snapshot()
                .entitlements
                .contains(&Capability::SubmitNewRisk)
        );
    }

    #[test]
    fn source_alpha_loss_is_not_a_global_prerequisite() {
        let snapshot = ready();
        assert!(snapshot.hard_faults().is_empty());
    }

    #[test]
    fn hard_fault_preserves_risk_reduction_but_removes_new_risk() {
        let mut controller = LifecycleController::new(
            ready(),
            "arm".to_owned(),
            "start".to_owned(),
            "kill".to_owned(),
            now(1),
        );
        controller.evaluate_prerequisites(ready(), now(2));
        controller
            .command(
                &OperatorCommand::Arm {
                    acknowledgement: "arm".to_owned(),
                },
                now(3),
            )
            .unwrap();
        controller
            .command(
                &OperatorCommand::Start {
                    acknowledgement: "start".to_owned(),
                },
                now(4),
            )
            .unwrap();
        controller.mark_started(now(5)).unwrap();
        let mut failed = ready();
        failed.orders_reconciled = false;
        controller.evaluate_prerequisites(failed, now(6));
        let snapshot = controller.snapshot();
        assert_eq!(snapshot.state, GatewayState::Faulted);
        assert!(snapshot.entitlements.contains(&Capability::Cancel));
        assert!(!snapshot.entitlements.contains(&Capability::SubmitNewRisk));
    }

    #[test]
    fn latched_faults_survive_a_later_prerequisite_refresh() {
        let mut invalid_clock = ready();
        invalid_clock.clock_valid = false;
        let mut controller = LifecycleController::new(
            invalid_clock,
            "arm".to_owned(),
            "start".to_owned(),
            "kill".to_owned(),
            now(1),
        );
        controller.engage_hard_fault(HardFaultKind::InvalidClock, now(2), "clock fault");
        controller.evaluate_prerequisites(ready(), now(3));
        assert!(
            controller
                .snapshot()
                .hard_faults
                .contains(&HardFaultKind::InvalidClock)
        );
        controller.clear_fault_after_reconciliation(HardFaultKind::InvalidClock, now(4));
        assert!(
            !controller
                .snapshot()
                .hard_faults
                .contains(&HardFaultKind::InvalidClock)
        );
    }

    #[test]
    fn a_scheduled_boundary_removes_new_risk_without_removing_reduction() {
        let mut controller = LifecycleController::new(
            ready(),
            "arm".to_owned(),
            "start".to_owned(),
            "kill".to_owned(),
            now(1),
        );
        controller.evaluate_prerequisites(ready(), now(2));
        controller
            .command(
                &OperatorCommand::Arm {
                    acknowledgement: "arm".to_owned(),
                },
                now(3),
            )
            .unwrap();
        controller
            .command(
                &OperatorCommand::Start {
                    acknowledgement: "start".to_owned(),
                },
                now(4),
            )
            .unwrap();
        controller.mark_started(now(5)).unwrap();
        controller.suspend_new_risk(now(6), "final window");
        let snapshot = controller.snapshot();
        assert!(!snapshot.entitlements.contains(&Capability::SubmitNewRisk));
        assert!(snapshot.entitlements.contains(&Capability::Cancel));
    }
}
