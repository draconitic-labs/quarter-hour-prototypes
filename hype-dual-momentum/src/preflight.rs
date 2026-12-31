use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimePreflight {
    pub exact_market_identity: bool,
    pub exact_rule_bound: bool,
    pub synchronized_executable_book: bool,
    pub price_convention_verified: bool,
    pub fee_schedule_current: bool,
    pub quantity_grid_verified: bool,
    pub authoritative_account_truth: bool,
    pub rate_state_healthy: bool,
    pub credentials_present: bool,
    pub model_hashes_match: bool,
    pub recorder_writable: bool,
    pub kill_path_clear: bool,
    pub external_operator_inputs_present: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PreflightOutcome {
    Ready,
    Blocked(PreflightFailure),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PreflightFailure {
    MarketIdentityUnresolved,
    RuleUnresolved,
    ExecutableBookUnsynchronized,
    PriceConventionUnverified,
    FeeScheduleStale,
    QuantityGridUnverified,
    AccountTruthUnknown,
    RateStateUnhealthy,
    CredentialsAbsent,
    ModelHashMismatch,
    RecorderUnavailable,
    KillPathAsserted,
    ExternalOperatorInputsAbsent,
}

impl PreflightFailure {
    pub fn reason(self) -> &'static str {
        match self {
            Self::MarketIdentityUnresolved => "exact market identity is unresolved",
            Self::RuleUnresolved => "exact rule binding is unresolved",
            Self::ExecutableBookUnsynchronized => "executable book is not synchronized",
            Self::PriceConventionUnverified => "price convention is unverified",
            Self::FeeScheduleStale => "runtime fee schedule is stale or unverified",
            Self::QuantityGridUnverified => "quantity grid is unverified",
            Self::AccountTruthUnknown => "authoritative account truth is unknown",
            Self::RateStateUnhealthy => "venue rate state is unhealthy",
            Self::CredentialsAbsent => "required credentials are not present",
            Self::ModelHashMismatch => "model or configuration hash mismatch",
            Self::RecorderUnavailable => "evidence recorder is unavailable",
            Self::KillPathAsserted => "operator kill path is asserted",
            Self::ExternalOperatorInputsAbsent => "external operator inputs are absent",
        }
    }
}

impl RuntimePreflight {
    /// Fixed order makes the first blocking reason deterministic and auditable.
    pub fn evaluate(&self) -> PreflightOutcome {
        let checks = [
            (
                self.exact_market_identity,
                PreflightFailure::MarketIdentityUnresolved,
            ),
            (self.exact_rule_bound, PreflightFailure::RuleUnresolved),
            (
                self.synchronized_executable_book,
                PreflightFailure::ExecutableBookUnsynchronized,
            ),
            (
                self.price_convention_verified,
                PreflightFailure::PriceConventionUnverified,
            ),
            (
                self.fee_schedule_current,
                PreflightFailure::FeeScheduleStale,
            ),
            (
                self.quantity_grid_verified,
                PreflightFailure::QuantityGridUnverified,
            ),
            (
                self.authoritative_account_truth,
                PreflightFailure::AccountTruthUnknown,
            ),
            (
                self.rate_state_healthy,
                PreflightFailure::RateStateUnhealthy,
            ),
            (
                self.credentials_present,
                PreflightFailure::CredentialsAbsent,
            ),
            (self.model_hashes_match, PreflightFailure::ModelHashMismatch),
            (
                self.recorder_writable,
                PreflightFailure::RecorderUnavailable,
            ),
            (self.kill_path_clear, PreflightFailure::KillPathAsserted),
            (
                self.external_operator_inputs_present,
                PreflightFailure::ExternalOperatorInputsAbsent,
            ),
        ];
        checks
            .into_iter()
            .find_map(|(passed, failure)| (!passed).then_some(PreflightOutcome::Blocked(failure)))
            .unwrap_or(PreflightOutcome::Ready)
    }
}
