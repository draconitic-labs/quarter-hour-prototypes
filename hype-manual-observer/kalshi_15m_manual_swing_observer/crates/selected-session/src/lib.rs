use anyhow::Result;
use observer_domain::{EventEnvelope, ExactMarketIdentity, MarketGeneration};
use parking_lot::RwLock;
use std::{
    future::Future,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::info;

pub struct ActiveSession {
    pub generation: MarketGeneration,
    pub identity: ExactMarketIdentity,
    pub cancellation: CancellationToken,
    pub tasks: Vec<JoinHandle<()>>,
    pub recording_path: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct ArchivedSession {
    pub generation: MarketGeneration,
    pub ticker: String,
    pub recording_path: Option<PathBuf>,
}

#[derive(Clone, Default)]
pub struct SelectedSessionManager {
    next_generation: Arc<AtomicU64>,
    active: Arc<RwLock<Option<ActiveSession>>>,
    archives: Arc<RwLock<Vec<ArchivedSession>>>,
}

impl SelectedSessionManager {
    pub fn current_generation(&self) -> Option<MarketGeneration> {
        self.active.read().as_ref().map(|x| x.generation)
    }

    pub fn current_identity(&self) -> Option<ExactMarketIdentity> {
        self.active.read().as_ref().map(|x| x.identity.clone())
    }

    pub fn archives(&self) -> Vec<ArchivedSession> {
        self.archives.read().clone()
    }

    pub async fn switch<F, Fut>(
        &self,
        identity: ExactMarketIdentity,
        launch: F,
    ) -> Result<MarketGeneration>
    where
        F: FnOnce(MarketGeneration, CancellationToken) -> Fut,
        Fut: Future<Output = Result<(Vec<JoinHandle<()>>, Option<PathBuf>)>>,
    {
        let generation = self.next_generation.fetch_add(1, Ordering::SeqCst) + 1;
        let cancellation = CancellationToken::new();
        if let Some(previous) = self.active.write().take() {
            previous.cancellation.cancel();
            for task in previous.tasks {
                task.abort();
            }
            self.archives.write().push(ArchivedSession {
                generation: previous.generation,
                ticker: previous.identity.ticker,
                recording_path: previous.recording_path,
            });
        }
        let (tasks, recording_path) = launch(generation, cancellation.clone()).await?;
        info!(generation, ticker=%identity.ticker, "selected-market session replaced");
        *self.active.write() = Some(ActiveSession {
            generation,
            identity,
            cancellation,
            tasks,
            recording_path,
        });
        Ok(generation)
    }

    pub fn stop(&self) {
        if let Some(session) = self.active.write().take() {
            session.cancellation.cancel();
            for task in session.tasks {
                task.abort();
            }
            self.archives.write().push(ArchivedSession {
                generation: session.generation,
                ticker: session.identity.ticker,
                recording_path: session.recording_path,
            });
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateResult {
    Accepted,
    StaleGeneration,
}

pub fn gate_event<T>(current_generation: MarketGeneration, event: &EventEnvelope<T>) -> GateResult {
    if event.market_generation == current_generation {
        GateResult::Accepted
    } else {
        GateResult::StaleGeneration
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use observer_domain::{SequenceState, SourceId};

    #[test]
    fn old_generation_is_rejected() {
        let event = EventEnvelope {
            source_id: SourceId::new("test"),
            market_generation: 4,
            source_event_time: None,
            exchange_time: None,
            local_receive_monotonic_ns: 1,
            normalized_monotonic_ns: 2,
            sequence: SequenceState::Unsequenced,
            payload: (),
        };
        assert_eq!(gate_event(5, &event), GateResult::StaleGeneration);
    }

    #[tokio::test]
    async fn rapid_switch_preserves_prior_recording_and_rejects_stale_generation() {
        let manager = SelectedSessionManager::default();
        let first = sample_identity("OLD");
        let second = sample_identity("NEW");
        manager
            .switch(first, |_, _| async {
                Ok((Vec::new(), Some(std::path::PathBuf::from("old.jsonl"))))
            })
            .await
            .unwrap();
        let generation = manager
            .switch(second, |generation, _| async move {
                Ok((
                    Vec::new(),
                    Some(std::path::PathBuf::from(format!("{generation}.jsonl"))),
                ))
            })
            .await
            .unwrap();
        let stale = EventEnvelope {
            source_id: SourceId::new("late"),
            market_generation: generation - 1,
            source_event_time: None,
            exchange_time: None,
            local_receive_monotonic_ns: 1,
            normalized_monotonic_ns: 2,
            sequence: SequenceState::Unsequenced,
            payload: (),
        };
        assert_eq!(gate_event(generation, &stale), GateResult::StaleGeneration);
        assert_eq!(manager.archives().len(), 1);
        assert_eq!(manager.archives()[0].ticker, "OLD");
        assert_eq!(manager.current_identity().unwrap().ticker, "NEW");
    }

    fn sample_identity(ticker: &str) -> ExactMarketIdentity {
        ExactMarketIdentity {
            ticker: ticker.into(),
            event_ticker: None,
            series_ticker: "KXHYPE15M".into(),
            asset: observer_domain::Asset::Hype,
            title: ticker.into(),
            subtitle: None,
            status: observer_domain::MarketStatus::Open,
            open_time: None,
            close_time: time::OffsetDateTime::from_unix_timestamp(1_776_000_000).unwrap(),
            expected_expiration_time: None,
            settlement_source_id: None,
            benchmark_id: Some("HYPEUSD_RTI".into()),
            opening_reference: None,
            yes_predicate: None,
            rules_primary: None,
            rules_secondary: None,
            fee_type: None,
            fee_multiplier: None,
            price_ranges: Vec::new(),
            raw_rule_hash: None,
            category: Some("Crypto".into()),
            frequency: Some("fifteen_min".into()),
            price_level_structure: None,
        }
    }
}
