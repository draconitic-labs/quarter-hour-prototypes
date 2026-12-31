use std::{sync::Arc, time::Duration};

use anyhow::Result;
use tokio::sync::{mpsc, watch};
use tracing::{error, warn};

use crate::{
    config::QueueConfig,
    domain::{EventPriority, NormalizedEvent, SourceId},
};

#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    #[error("lane {0} is closed")]
    Closed(SourceId),
    #[error("lane {0} exceeded its protected queue capacity")]
    BacklogExceeded(SourceId),
}

#[derive(Clone)]
pub enum LanePublisher {
    Ordered {
        source_id: SourceId,
        sender: mpsc::Sender<NormalizedEvent>,
    },
    Replaceable {
        source_id: SourceId,
        sender: watch::Sender<Option<Arc<NormalizedEvent>>>,
    },
}

impl LanePublisher {
    pub fn source_id(&self) -> &str {
        match self {
            Self::Ordered { source_id, .. } | Self::Replaceable { source_id, .. } => source_id,
        }
    }

    /// Publish without silently dropping ordered events. A protected or critical
    /// queue that fills returns an error so the lane supervisor can enter
    /// recovery. Replaceable state overwrites only prior replaceable state.
    pub fn publish(&self, event: NormalizedEvent) -> Result<(), PublishError> {
        match self {
            Self::Ordered { source_id, sender } => {
                sender.try_send(event).map_err(|error| match error {
                    mpsc::error::TrySendError::Full(_) => {
                        PublishError::BacklogExceeded(source_id.clone())
                    }
                    mpsc::error::TrySendError::Closed(_) => PublishError::Closed(source_id.clone()),
                })
            }
            Self::Replaceable { source_id, sender } => sender
                .send(Some(Arc::new(event)))
                .map_err(|_| PublishError::Closed(source_id.clone())),
        }
    }
}

pub struct EventBus {
    event_sender: mpsc::Sender<NormalizedEvent>,
    event_receiver: mpsc::Receiver<NormalizedEvent>,
    account_sender: mpsc::Sender<NormalizedEvent>,
    account_receiver: mpsc::Receiver<NormalizedEvent>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (event_sender, event_receiver) = mpsc::channel(capacity);
        let (account_sender, account_receiver) = mpsc::channel(capacity);
        Self {
            event_sender,
            event_receiver,
            account_sender,
            account_receiver,
        }
    }

    pub fn make_lane(
        &self,
        source_id: SourceId,
        priority: EventPriority,
        protect_account_capacity: bool,
        queue: QueueConfig,
    ) -> LanePublisher {
        let central = if protect_account_capacity {
            self.account_sender.clone()
        } else {
            self.event_sender.clone()
        };
        if priority == EventPriority::Replaceable && queue.coalesce_latest {
            let (sender, receiver) = watch::channel(None);
            spawn_replaceable_forwarder(source_id.clone(), receiver, central, queue);
            LanePublisher::Replaceable { source_id, sender }
        } else {
            let (sender, receiver) = mpsc::channel(queue.max_events);
            spawn_ordered_forwarder(source_id.clone(), receiver, central, queue);
            LanePublisher::Ordered { source_id, sender }
        }
    }

    pub async fn recv(&mut self) -> Option<NormalizedEvent> {
        tokio::select! {
            biased;
            event = self.account_receiver.recv() => event,
            event = self.event_receiver.recv() => event,
        }
    }
}

fn spawn_ordered_forwarder(
    source_id: SourceId,
    mut receiver: mpsc::Receiver<NormalizedEvent>,
    central: mpsc::Sender<NormalizedEvent>,
    queue: QueueConfig,
) {
    tokio::spawn(async move {
        while let Some(mut event) = receiver.recv().await {
            let now_ns = chrono::Utc::now()
                .timestamp_nanos_opt()
                .unwrap_or_default()
                .max(0) as u64;
            event.metadata.queue_age_ms =
                now_ns.saturating_sub(event.metadata.receive_unix_ns) / 1_000_000;
            if event.metadata.queue_age_ms > queue.max_causal_age_ms {
                warn!(source = %source_id, age_ms = event.metadata.queue_age_ms, "ordered lane exceeded causal-age budget; continuity must be recovered");
            }
            if central.send(event).await.is_err() {
                error!(source = %source_id, "central event bus closed");
                break;
            }
        }
    });
}

fn spawn_replaceable_forwarder(
    source_id: SourceId,
    mut receiver: watch::Receiver<Option<Arc<NormalizedEvent>>>,
    central: mpsc::Sender<NormalizedEvent>,
    queue: QueueConfig,
) {
    tokio::spawn(async move {
        loop {
            if receiver.changed().await.is_err() {
                break;
            }
            let Some(event) = receiver.borrow_and_update().clone() else {
                continue;
            };
            let mut event = (*event).clone();
            let now_ns = chrono::Utc::now()
                .timestamp_nanos_opt()
                .unwrap_or_default()
                .max(0) as u64;
            event.metadata.queue_age_ms =
                now_ns.saturating_sub(event.metadata.receive_unix_ns) / 1_000_000;
            if event.metadata.queue_age_ms > queue.max_causal_age_ms {
                warn!(source = %source_id, age_ms = event.metadata.queue_age_ms, "coalesced state is older than its causal-age budget");
            }
            if tokio::time::timeout(
                Duration::from_millis(queue.max_causal_age_ms),
                central.send(event),
            )
            .await
            .is_err()
            {
                warn!(source = %source_id, "central bus could not accept replaceable state inside age budget");
            }
        }
    });
}
