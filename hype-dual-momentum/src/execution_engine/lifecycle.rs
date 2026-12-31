use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderLifecycle {
    Planned,
    Submitted,
    Acknowledged,
    PartiallyFilled,
    Resting,
    CancelRequested,
    CancelAcknowledged,
    ReplaceRequested,
    Replaced,
    Filled,
    Rejected,
    Expired,
    UnknownDisposition,
    Reconciled,
    MarketClosed,
}

impl OrderLifecycle {
    pub const ALL: [Self; 15] = [
        Self::Planned,
        Self::Submitted,
        Self::Acknowledged,
        Self::PartiallyFilled,
        Self::Resting,
        Self::CancelRequested,
        Self::CancelAcknowledged,
        Self::ReplaceRequested,
        Self::Replaced,
        Self::Filled,
        Self::Rejected,
        Self::Expired,
        Self::UnknownDisposition,
        Self::Reconciled,
        Self::MarketClosed,
    ];

    pub fn permits(self, next: Self) -> bool {
        use OrderLifecycle::*;
        matches!(
            (self, next),
            (Planned, Submitted | Rejected | MarketClosed)
                | (
                    Submitted,
                    Acknowledged
                        | PartiallyFilled
                        | Filled
                        | Rejected
                        | UnknownDisposition
                        | MarketClosed
                )
                | (
                    Acknowledged,
                    Resting
                        | PartiallyFilled
                        | Filled
                        | CancelRequested
                        | ReplaceRequested
                        | Rejected
                        | Expired
                        | UnknownDisposition
                        | MarketClosed
                )
                | (
                    Resting,
                    PartiallyFilled
                        | Filled
                        | CancelRequested
                        | ReplaceRequested
                        | Expired
                        | UnknownDisposition
                        | MarketClosed
                )
                | (
                    PartiallyFilled,
                    PartiallyFilled
                        | Resting
                        | Filled
                        | CancelRequested
                        | ReplaceRequested
                        | Expired
                        | UnknownDisposition
                        | MarketClosed
                )
                | (
                    CancelRequested,
                    CancelAcknowledged
                        | PartiallyFilled
                        | Filled
                        | UnknownDisposition
                        | MarketClosed
                )
                | (
                    ReplaceRequested,
                    Replaced
                        | PartiallyFilled
                        | Filled
                        | Rejected
                        | UnknownDisposition
                        | MarketClosed
                )
                | (
                    CancelAcknowledged,
                    PartiallyFilled | Filled | Reconciled | MarketClosed
                )
                | (Replaced, Reconciled | MarketClosed)
                | (Rejected, Reconciled | MarketClosed)
                | (
                    Expired,
                    PartiallyFilled | Filled | Reconciled | MarketClosed
                )
                | (
                    UnknownDisposition,
                    PartiallyFilled
                        | Filled
                        | CancelAcknowledged
                        | Rejected
                        | Expired
                        | Reconciled
                        | MarketClosed
                )
                | (Filled, Reconciled | MarketClosed)
                | (Reconciled, PartiallyFilled | Filled | MarketClosed)
        )
    }

    pub fn advance(&mut self, next: Self) -> Result<(), LifecycleError> {
        if !self.permits(next) {
            return Err(LifecycleError::RejectedOrderEdge {
                from: *self,
                to: next,
            });
        }
        *self = next;
        Ok(())
    }

    pub fn has_unresolved_remainder(self) -> bool {
        matches!(
            self,
            Self::Submitted
                | Self::Acknowledged
                | Self::PartiallyFilled
                | Self::Resting
                | Self::CancelRequested
                | Self::ReplaceRequested
                | Self::UnknownDisposition
        )
    }

    pub fn may_receive_late_fill(self) -> bool {
        matches!(
            self,
            Self::CancelRequested
                | Self::CancelAcknowledged
                | Self::Expired
                | Self::UnknownDisposition
                | Self::Reconciled
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransitionLifecycle {
    Planned,
    Expressing,
    ReconciliationRequired,
    Reconciled,
    Superseded,
    Complete,
    RejectedReplanning,
    Disarmed,
    MarketClosed,
}

impl TransitionLifecycle {
    pub const ALL: [Self; 9] = [
        Self::Planned,
        Self::Expressing,
        Self::ReconciliationRequired,
        Self::Reconciled,
        Self::Superseded,
        Self::Complete,
        Self::RejectedReplanning,
        Self::Disarmed,
        Self::MarketClosed,
    ];

    pub fn permits(self, next: Self) -> bool {
        use TransitionLifecycle::*;
        matches!(
            (self, next),
            (
                Planned,
                Expressing | ReconciliationRequired | Superseded | Disarmed | MarketClosed
            ) | (
                Expressing,
                ReconciliationRequired
                    | Reconciled
                    | Superseded
                    | Complete
                    | RejectedReplanning
                    | Disarmed
                    | MarketClosed
            ) | (
                ReconciliationRequired,
                Reconciled | Superseded | Disarmed | MarketClosed
            ) | (
                Reconciled,
                Expressing | Complete | Superseded | Disarmed | MarketClosed
            ) | (
                RejectedReplanning,
                Expressing | ReconciliationRequired | Superseded | Disarmed | MarketClosed
            ) | (
                Superseded,
                ReconciliationRequired | Reconciled | Complete | MarketClosed
            ) | (Complete, ReconciliationRequired | Superseded | MarketClosed)
                | (
                    Disarmed,
                    ReconciliationRequired | Reconciled | Expressing | Superseded | MarketClosed
                )
        )
    }

    pub fn advance(&mut self, next: Self) -> Result<(), LifecycleError> {
        if !self.permits(next) {
            return Err(LifecycleError::RejectedTransitionEdge {
                from: *self,
                to: next,
            });
        }
        *self = next;
        Ok(())
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum LifecycleError {
    #[error("rejected order lifecycle edge {from:?} -> {to:?}")]
    RejectedOrderEdge {
        from: OrderLifecycle,
        to: OrderLifecycle,
    },
    #[error("rejected transition lifecycle edge {from:?} -> {to:?}")]
    RejectedTransitionEdge {
        from: TransitionLifecycle,
        to: TransitionLifecycle,
    },
    #[error("transition cannot complete while order/cancel/unknown/late-fill truth is unresolved")]
    CrossGrainCompletionBlocked,
}
