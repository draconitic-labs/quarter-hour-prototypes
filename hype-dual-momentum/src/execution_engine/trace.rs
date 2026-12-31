use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{
    lifecycle::{OrderLifecycle, TransitionLifecycle},
    planner::TargetSnapshot,
    VenueEvent,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionTracePoint {
    pub label: String,
    pub target: Option<TargetSnapshot>,
    pub transition: Option<TransitionLifecycle>,
    pub orders: Vec<(String, OrderLifecycle)>,
    pub message: Option<String>,
    pub event: Option<VenueEvent>,
    pub gross_yes: Decimal,
    pub gross_no: Decimal,
    pub net_directional: Decimal,
    pub realized_cash: Decimal,
    pub exact_fees: Decimal,
    pub incomplete_flip_count: u64,
    pub avoidable_flat_time_ns: u64,
    pub stop_flip_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionTrace {
    pub version: String,
    pub gateway: String,
    pub market_generation: String,
    pub points: Vec<ExecutionTracePoint>,
}

impl ExecutionTrace {
    pub fn canonical_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self).map(|json| format!("{json}\n"))
    }
}
