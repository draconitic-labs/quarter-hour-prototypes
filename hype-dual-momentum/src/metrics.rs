use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EvaluationLedger {
    pub harvested_path_dollars: Decimal,
    pub oracle_path_dollars: Decimal,
    pub captured_oracle_fraction: Decimal,
    pub turn_delay_ms_sum: u64,
    pub turn_delay_cents_sum: Decimal,
    pub false_turn_adverse_excursion_dollars: Decimal,
    pub stop_flip_delay_ms_sum: u64,
    pub resumed_leg_capture_dollars: Decimal,
    pub same_side_reentries: u64,
    pub missed_turn_regret_dollars: Decimal,
    pub maker_fills: u64,
    pub taker_fills: u64,
    pub spread_cost_dollars: Decimal,
    pub fee_cost_dollars: Decimal,
    pub slippage_cost_dollars: Decimal,
    pub latency_loss_dollars: Decimal,
    pub queue_loss_dollars: Decimal,
}

impl EvaluationLedger {
    pub fn refresh_capture_fraction(&mut self) {
        self.captured_oracle_fraction = if self.oracle_path_dollars.is_zero() {
            Decimal::ZERO
        } else {
            self.harvested_path_dollars / self.oracle_path_dollars
        };
    }
}

/// Hindsight labels may inspect the future; live features may not. This trait is
/// kept separate from the live controller so nobody can accidentally call
/// a hindsight labeler from production inference.
pub trait HindsightLabeler {
    fn label_local_extrema(&self, path: &[(u64, Decimal)]) -> Vec<ExtremumLabel>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtremumLabel {
    pub onset_monotonic_ns: u64,
    pub realized_monotonic_ns: u64,
    pub kind: ExtremumKind,
    pub scale_ms: u64,
    pub price: Decimal,
    pub false_turn: bool,
    pub resumed_continuation: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtremumKind {
    LocalLow,
    LocalHigh,
}
