use std::{sync::Arc, time::Duration};

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::{
    clock::CausalClock,
    config::SourceConfig,
    domain::{
        ContinuityState, EventMetadata, EventPriority, NormalizedEvent, NormalizedEventKind,
        RecoveryMarker, RecoveryPhase, SourceHealthEvent, SourceHealthState,
    },
    event_bus::{LanePublisher, PublishError},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaneCommand {
    Run,
    Recover,
    Stop,
}

#[async_trait]
pub trait SourceAdapter: Send {
    async fn run_once(&mut self, publisher: &LanePublisher) -> Result<()>;
    async fn recover(&mut self, _publisher: &LanePublisher) -> Result<()> {
        Ok(())
    }
}

pub struct LaneSupervisor<A> {
    config: Arc<SourceConfig>,
    adapter: A,
    publisher: LanePublisher,
    command_rx: watch::Receiver<LaneCommand>,
    reconnect_min: Duration,
    reconnect_max: Duration,
    clock: CausalClock,
}

impl<A: SourceAdapter> LaneSupervisor<A> {
    pub fn new(
        config: Arc<SourceConfig>,
        adapter: A,
        publisher: LanePublisher,
        command_rx: watch::Receiver<LaneCommand>,
        reconnect_min: Duration,
        reconnect_max: Duration,
        clock: CausalClock,
    ) -> Self {
        Self {
            config,
            adapter,
            publisher,
            command_rx,
            reconnect_min,
            reconnect_max,
            clock,
        }
    }

    pub async fn run(mut self) {
        let mut backoff = self.reconnect_min;
        loop {
            let command = *self.command_rx.borrow_and_update();
            match command {
                LaneCommand::Stop => break,
                LaneCommand::Recover => {
                    self.publish_recovery(RecoveryPhase::Entered, "supervisor command");
                    if let Err(error) = self.adapter.recover(&self.publisher).await {
                        warn!(source = %self.config.id, %error, "lane recovery failed");
                    }
                }
                LaneCommand::Run => {}
            }

            info!(source = %self.config.id, "starting source lane");
            match self.adapter.run_once(&self.publisher).await {
                Ok(()) => {
                    backoff = self.reconnect_min;
                    if *self.command_rx.borrow() == LaneCommand::Stop {
                        break;
                    }
                }
                Err(error) => {
                    error!(source = %self.config.id, %error, "source lane stopped");
                    self.publish_health(SourceHealthState::Disconnected, error.to_string());
                    self.publish_recovery(RecoveryPhase::Entered, &error.to_string());
                    if let Err(recovery_error) = self.adapter.recover(&self.publisher).await {
                        self.publish_recovery(
                            RecoveryPhase::Failed,
                            &recovery_error.to_string(),
                        );
                        warn!(source = %self.config.id, %recovery_error, "lane recovery failed");
                    } else if self.config.continuity.snapshot_recovery_supported {
                        self.publish_recovery(
                            RecoveryPhase::SnapshotRequested,
                            "transport reconnect must deliver a fresh snapshot",
                        );
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(self.reconnect_max);
                }
            }
        }
        self.publish_health(SourceHealthState::Disabled, "lane stopped".into());
    }

    fn publish_health(&self, state: SourceHealthState, detail: String) {
        let metadata = synthetic_metadata(&self.config, EventPriority::Critical, &self.clock);
        let event = NormalizedEvent {
            metadata,
            kind: NormalizedEventKind::SourceHealth(SourceHealthEvent {
                source_id: self.config.id.clone(),
                state,
                detail,
                last_good_sequence: None,
                oldest_queued_age_ms: 0,
            }),
        };
        let _ = self.publisher.publish(event);
    }

    fn publish_recovery(&self, phase: RecoveryPhase, reason: &str) {
        let metadata = synthetic_metadata(&self.config, EventPriority::Critical, &self.clock);
        let event = NormalizedEvent {
            metadata,
            kind: NormalizedEventKind::RecoveryMarker(RecoveryMarker {
                source_id: self.config.id.clone(),
                phase,
                reason: reason.to_owned(),
            }),
        };
        let _ = self.publisher.publish(event);
    }
}

pub fn publish_or_recover(publisher: &LanePublisher, event: NormalizedEvent) -> Result<()> {
    match publisher.publish(event) {
        Ok(()) => Ok(()),
        Err(PublishError::BacklogExceeded(source)) => {
            anyhow::bail!("protected queue for {source} exceeded capacity; lane must recover")
        }
        Err(PublishError::Closed(source)) => anyhow::bail!("lane {source} closed"),
    }
}

fn synthetic_metadata(config: &SourceConfig, priority: EventPriority, clock: &CausalClock) -> EventMetadata {
    let stamp = clock.stamp();
    let receive_time = stamp.wall_time;
    EventMetadata {
        event_id: uuid::Uuid::new_v4(),
        source_id: config.id.clone(),
        connection_id: format!("{}-supervisor", config.id),
        priority,
        roles: config.roles.clone(),
        source_time: None,
        exchange_time: None,
        receive_time,
        receive_unix_ns: stamp.wall_time_unix_ns,
        monotonic_ns: stamp.monotonic_ns,
        sequence: None,
        continuity: ContinuityState::Unknown,
        queue_age_ms: 0,
        parents: Vec::new(),
        schema_version: 1,
    }
}
