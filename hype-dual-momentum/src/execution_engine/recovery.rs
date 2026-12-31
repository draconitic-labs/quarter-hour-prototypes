use serde::{Deserialize, Serialize};

use super::portfolio::ExecutionPortfolio;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryGate {
    pub orders_authoritative: bool,
    pub fills_authoritative: bool,
    pub both_side_position_authoritative: bool,
    pub market_identity_authoritative: bool,
}

impl RecoveryGate {
    pub fn permits_new_risk(&self, portfolio: &ExecutionPortfolio) -> bool {
        self.orders_authoritative
            && self.fills_authoritative
            && self.both_side_position_authoritative
            && self.market_identity_authoritative
            && portfolio.fully_authoritative()
    }

    pub fn permits_retirement(&self, portfolio: &ExecutionPortfolio) -> bool {
        self.permits_new_risk(portfolio) && portfolio.can_retire()
    }
}
