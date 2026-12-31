use observer_domain::{HealthState, SourceHealth, SourceId};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default)]
pub struct SourceHealthRegistry {
    states: BTreeMap<SourceId, SourceHealth>,
}

impl SourceHealthRegistry {
    pub fn mark_event(&mut self, id: SourceId, now_ns: u64, sequence: Option<u64>) {
        let state = self
            .states
            .entry(id.clone())
            .or_insert_with(|| blank_health(id));
        state.state = HealthState::Healthy;
        state.last_event_monotonic_ns = Some(now_ns);
        state.last_sequence = sequence.or(state.last_sequence);
        state.event_age_ms = Some(0);
        apply_source_identity(state);
    }

    pub fn mark(&mut self, id: SourceId, health: HealthState, detail: impl Into<Option<String>>) {
        let state = self
            .states
            .entry(id.clone())
            .or_insert_with(|| blank_health(id));
        state.state = health;
        state.detail = detail.into();
        apply_source_identity(state);
    }

    pub fn age(&mut self, now_ns: u64, stale_after_ms: u64) {
        for state in self.states.values_mut() {
            if let Some(last) = state.last_event_monotonic_ns {
                // Mixed epochs are an integrity failure. Do not present them as healthy.
                if !is_coherent_unix_ns(last)
                    || now_ns < last
                    || now_ns.saturating_sub(last) > 86_400_000_000_000
                {
                    state.state = HealthState::Degraded;
                    state.event_age_ms = None;
                    state.detail = Some("invalid or mixed-epoch event timestamp".into());
                    continue;
                }
                let age = now_ns.saturating_sub(last) / 1_000_000;
                state.event_age_ms = Some(age);
                let limit = if state.source_id.0.starts_with("kalshi.") {
                    stale_after_ms
                } else {
                    stale_after_ms.max(45_000)
                };
                if age > limit && state.state == HealthState::Healthy {
                    state.state = HealthState::Stale;
                }
            }
        }
    }

    pub fn snapshots(&self) -> Vec<SourceHealth> {
        self.states.values().cloned().collect()
    }

    pub fn aggregate_quality(&self) -> f64 {
        if self.states.is_empty() {
            return 0.0;
        }
        let mut numerator = 0.0_f64;
        let mut denominator = 0.0_f64;
        for state in self.states.values() {
            let essential = state.source_id.0.starts_with("kalshi.");
            let weight = if essential { 3.0 } else { 0.35 };
            let score = match state.state {
                HealthState::Healthy => 1.0,
                HealthState::Degraded | HealthState::Recovering => 0.55,
                HealthState::Starting => 0.35,
                HealthState::Stale | HealthState::GapDetected => {
                    if essential {
                        0.25
                    } else {
                        0.7
                    }
                }
                HealthState::EntitlementMissing | HealthState::Disabled => {
                    if essential {
                        0.0
                    } else {
                        0.85
                    }
                }
                HealthState::Failed => {
                    if essential {
                        0.0
                    } else {
                        0.6
                    }
                }
            };
            numerator += weight * score;
            denominator += weight;
        }
        (numerator / denominator.max(1e-9)).clamp(0.0, 1.0)
    }

    pub fn essential_ready(&self) -> bool {
        self.states.values().any(|state| {
            state.source_id.0 == "kalshi.orderbook"
                && matches!(state.state, HealthState::Healthy | HealthState::Degraded)
                && state.last_event_monotonic_ns.is_some()
        })
    }
}

fn blank_health(id: SourceId) -> SourceHealth {
    let mut health = SourceHealth {
        source_id: id,
        state: HealthState::Starting,
        last_event_monotonic_ns: None,
        event_age_ms: None,
        backlog_age_ms: None,
        last_sequence: None,
        reconnect_count: 0,
        detail: None,
        transport: None,
        time_basis: None,
    };
    apply_source_identity(&mut health);
    health
}

fn apply_source_identity(state: &mut SourceHealth) {
    match state.source_id.0.as_str() {
        "kalshi.orderbook" | "kalshi.ticker" => {
            if state.transport.is_none() {
                state.transport = Some("public REST poll ~500ms".into());
            }
            if state.time_basis.is_none() {
                state.time_basis = Some("local receipt (exchange event time not provided)".into());
            }
        }
        "kalshi.trade" => {
            if state.transport.is_none() {
                state.transport = Some("public REST poll ~2s".into());
            }
            if state.time_basis.is_none() {
                state.time_basis = Some("exchange created_time when present, else receipt".into());
            }
        }
        id if id.starts_with("kalshi.") => {
            if state.transport.is_none() {
                state.transport = Some("authenticated websocket when entitled, else unused".into());
            }
        }
        _ => {
            if state.transport.is_none() {
                state.transport = Some("public websocket".into());
            }
            if state.time_basis.is_none() {
                state.time_basis = Some("source event time when present, else receipt".into());
            }
        }
    }
}

pub fn is_coherent_unix_ns(stamp: u64) -> bool {
    // Reject zero, Instant::elapsed-scale values, and pre-2020 / post-2100 stamps.
    stamp > 1_577_836_800_000_000_000 && stamp < 4_102_444_800_000_000_000
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_epoch_stamps_are_not_reported_healthy() {
        let mut registry = SourceHealthRegistry::default();
        registry.mark_event(SourceId::new("coinbase.bnb"), 1_000_000, None);
        registry.age(1_786_590_000_000_000_000, 2_500);
        let snap = registry.snapshots();
        assert_eq!(snap[0].state, HealthState::Degraded);
        assert_eq!(snap[0].event_age_ms, None);
        assert_eq!(
            snap[0].detail.as_deref(),
            Some("invalid or mixed-epoch event timestamp")
        );
    }

    #[test]
    fn optional_stale_does_not_destroy_kalshi_quality() {
        let mut registry = SourceHealthRegistry::default();
        registry.mark_event(
            SourceId::new("kalshi.orderbook"),
            1_786_590_000_000_000_010,
            Some(1),
        );
        registry.mark(SourceId::new("coinbase.bnb"), HealthState::Stale, None);
        assert!(registry.aggregate_quality() > 0.85);
    }

    #[test]
    fn mixed_source_stamps_cannot_remain_immortal_healthy() {
        let mut registry = SourceHealthRegistry::default();
        let now = 1_786_590_000_000_000_000u64;
        registry.mark_event(SourceId::new("zero"), 0, None);
        registry.mark_event(SourceId::new("instant_scale"), 987_437_015, None);
        registry.mark_event(SourceId::new("future"), now + 86_400_000_000_000, None);
        registry.mark_event(SourceId::new("stale_unix"), now - 86_400_000_000_001, None);
        registry.mark_event(
            SourceId::new("kalshi.orderbook"),
            now - 400_000_000,
            Some(4),
        );
        registry.mark_event(SourceId::new("coinbase.hype"), now - 800_000_000, None);
        registry.age(now, 2_500);
        for id in ["zero", "instant_scale", "future", "stale_unix"] {
            let row = registry
                .snapshots()
                .into_iter()
                .find(|s| s.source_id.0 == id)
                .unwrap();
            assert_eq!(row.state, HealthState::Degraded, "{id} stayed healthy");
            assert_eq!(
                row.detail.as_deref(),
                Some("invalid or mixed-epoch event timestamp")
            );
        }
        let book = registry
            .snapshots()
            .into_iter()
            .find(|s| s.source_id.0 == "kalshi.orderbook")
            .unwrap();
        assert_eq!(book.state, HealthState::Healthy);
        assert_eq!(book.transport.as_deref(), Some("public REST poll ~500ms"));
        assert!(registry.essential_ready());
    }
}
