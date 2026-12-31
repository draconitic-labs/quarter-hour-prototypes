use bot_domain::{
    Ambiguity, Outcome, OwnedLifecycle, OwnedOrder, QuantityCenticontracts, RuntimeState,
    TargetSide,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PositionState {
    pub yes: QuantityCenticontracts,
    pub no: QuantityCenticontracts,
}

impl PositionState {
    #[must_use]
    pub fn side(&self) -> TargetSide {
        if self.yes.raw() > 0 && self.no.raw() == 0 {
            TargetSide::Yes
        } else if self.no.raw() > 0 && self.yes.raw() == 0 {
            TargetSide::No
        } else {
            TargetSide::Flat
        }
    }
    #[must_use]
    pub fn quantity(&self, outcome: Outcome) -> QuantityCenticontracts {
        match outcome {
            Outcome::Yes => self.yes,
            Outcome::No => self.no,
        }
    }
    #[must_use]
    pub fn is_flat(&self) -> bool {
        self.yes.is_zero() && self.no.is_zero()
    }
}

#[derive(Debug, Clone)]
pub struct OwnerState {
    pub runtime: RuntimeState,
    pub enabled: bool,
    pub position: PositionState,
    pub owned_orders: Vec<OwnedOrder>,
    pub ambiguity: Ambiguity,
    pub pending_client_order_id: Option<String>,
    pub pending_cancel_exchange_order_ids: Vec<String>,
    pub last_fill: Option<String>,
    pub last_decision_version: u64,
    pub fault: Option<String>,
    pub unowned_position_conflict: bool,
    pub owned_lifecycle: Option<OwnedLifecycle>,
    /// Restart continuity is deliberately best-effort for the selected three.
    /// A failure is visible without changing live mutation authority.
    pub continuity_degraded: bool,
    pub continuity_detail: Option<String>,
}

impl Default for OwnerState {
    fn default() -> Self {
        Self {
            runtime: RuntimeState::Booting,
            enabled: false,
            position: PositionState::default(),
            owned_orders: Vec::new(),
            ambiguity: Ambiguity::None,
            pending_client_order_id: None,
            pending_cancel_exchange_order_ids: Vec::new(),
            last_fill: None,
            last_decision_version: 0,
            fault: None,
            unowned_position_conflict: false,
            owned_lifecycle: None,
            continuity_degraded: false,
            continuity_detail: None,
        }
    }
}
