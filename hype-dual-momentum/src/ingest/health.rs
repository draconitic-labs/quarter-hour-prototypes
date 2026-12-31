use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HealthClass {
    Healthy,
    Quiet,
    Disconnected,
    StaleUpstream,
    LocalBacklog,
    Recovering,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceHealth {
    pub causal_age_ms: u64,
    pub upstream_age_ms: Option<u64>,
    pub connected: bool,
    pub continuity_severity: u8,
    pub consistency: Option<f64>,
    pub recovery_stability: f64,
    pub backlog_events: usize,
    pub backlog_age_ms: u64,
    pub skipped_versions: u64,
    pub recovering: bool,
}

impl SourceHealth {
    pub fn classify(&self, quiet_after_ms: u64, stale_after_ms: u64) -> HealthClass {
        if self.recovering || self.continuity_severity > 0 {
            HealthClass::Recovering
        } else if !self.connected {
            HealthClass::Disconnected
        } else if self.backlog_events > 0 && self.backlog_age_ms >= stale_after_ms {
            HealthClass::LocalBacklog
        } else if self
            .upstream_age_ms
            .is_some_and(|age| age >= stale_after_ms)
        {
            HealthClass::StaleUpstream
        } else if self.causal_age_ms >= quiet_after_ms {
            HealthClass::Quiet
        } else {
            HealthClass::Healthy
        }
    }
}
