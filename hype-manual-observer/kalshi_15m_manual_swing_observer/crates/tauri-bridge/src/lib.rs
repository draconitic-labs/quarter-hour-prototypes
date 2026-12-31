use observer_domain::{AdvisorySnapshot, ExactMarketIdentity, ObserverSnapshot, SourceHealth};
use serde::{Deserialize, Serialize};

pub const EVENT_SNAPSHOT: &str = "observer://snapshot";
pub const EVENT_ADVISORY: &str = "observer://advisory";
pub const EVENT_CHART_BATCH: &str = "observer://chart-batch";
pub const EVENT_SOURCE_HEALTH: &str = "observer://source-health";
pub const EVENT_SESSION_CHANGED: &str = "observer://session-changed";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketListResponse {
    pub markets: Vec<ExactMarketIdentity>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SelectMarketRequest {
    pub ticker: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SelectMarketResponse {
    pub generation: u64,
    pub market: ExactMarketIdentity,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UiSnapshot {
    pub observer: ObserverSnapshot,
    pub emitted_wall_time: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdvisoryEvent {
    pub advisory: AdvisorySnapshot,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthEvent {
    pub sources: Vec<SourceHealth>,
}
