use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::Result;
use chrono::Utc;
use tokio::sync::watch;
use tracing::{info, warn};

use crate::{
    clock::CausalClock,
    config::BotConfig,
    controller::TargetController,
    domain::{
        AccountTargetVersion, ContinuityState, EventMetadata, EventPriority, NormalizedEvent,
        NormalizedEventKind, SignedTarget, SourceRole, TargetIntent, TimerEvent,
    },
    event_bus::EventBus,
    execution::{ExecutionGateway, ExecutionOwner, LiveKalshiGateway, PaperGateway},
    features::FeatureEngine,
    ingest::{runtime::IdentityBinding, IngestPayload},
    recorder::{spawn_recorder, RecordKind, RecorderHandle},
    replay::ReplayReader,
    risk::CapabilityGuard,
    source_manifest::required_phase2_manifests,
    specialists::{
        build_specialists,
        core::{Specialist, SpecialistSignal},
    },
    state::VersionedStateStore,
    streams::{ConfigDrivenAdapter, LaneCommand, LaneSupervisor},
};

pub struct BotApplication {
    config: BotConfig,
    clock: CausalClock,
    state: VersionedStateStore,
    bus: EventBus,
    market_identity: IdentityBinding,
    hyperliquid_spot_identity: IdentityBinding,
    hyperliquid_perpetual_identity: IdentityBinding,
    features: FeatureEngine,
    specialists: Vec<Box<dyn Specialist>>,
    controller: TargetController,
    capability_guard: CapabilityGuard,
    execution: ExecutionOwner,
    recorder: Option<RecorderHandle>,
    lane_commands: Vec<watch::Sender<LaneCommand>>,
    last_decision_monotonic_ns: u64,
    next_target_version: u64,
}

impl BotApplication {
    pub async fn new(config: BotConfig, arm_live: bool) -> Result<Self> {
        let bus = EventBus::new(config.operation.central_event_capacity);
        let clock = CausalClock::default();
        let market_identity = IdentityBinding::default();
        let hyperliquid_spot_identity = IdentityBinding::default();
        let hyperliquid_perpetual_identity = IdentityBinding::default();
        let recorder = if config.recorder.enabled {
            let path = PathBuf::from(&config.recorder.path);
            if let Some(parent) = path.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            Some(
                spawn_recorder(
                    path,
                    config.recorder.channel_capacity,
                    Duration::from_millis(config.recorder.flush_interval_ms),
                )
                .await?,
            )
        } else {
            None
        };

        let gateway: Arc<dyn ExecutionGateway> = if arm_live && !config.execution.paper_mode {
            Arc::new(LiveKalshiGateway)
        } else {
            Arc::new(PaperGateway::default())
        };

        Ok(Self {
            clock,
            state: VersionedStateStore::new(),
            features: FeatureEngine::new(&config.control),
            specialists: build_specialists(),
            controller: TargetController::new(config.control.clone()),
            capability_guard: CapabilityGuard::new(&config),
            execution: ExecutionOwner::new(config.execution.clone(), gateway),
            market_identity,
            hyperliquid_spot_identity,
            hyperliquid_perpetual_identity,
            recorder,
            lane_commands: Vec::new(),
            last_decision_monotonic_ns: 0,
            next_target_version: 0,
            bus,
            config,
        })
    }

    pub async fn run_live(&mut self) -> Result<()> {
        self.spawn_source_lanes().await?;
        let heartbeat_ms = self.config.operation.decision_interval_ms.max(1);
        let coalesce_ms = heartbeat_ms.min(5);
        let mut decision_poll = tokio::time::interval(Duration::from_millis(coalesce_ms));
        let mut decision_scheduler = crate::ingest::scheduler::DecisionScheduler::new(
            coalesce_ms.saturating_mul(1_000_000),
            heartbeat_ms.saturating_mul(1_000_000),
        );
        let mut reconcile_interval = tokio::time::interval(Duration::from_millis(
            self.config.operation.reconcile_interval_ms.max(1),
        ));
        info!(bot = %self.config.identity.bot_id, "bot event loop started");

        loop {
            tokio::select! {
                event = self.bus.recv() => {
                    let Some(event) = event else {
                        anyhow::bail!("central event bus closed")
                    };
                    self.observe_runtime_binding(&event)?;
                    decision_scheduler.material_event(event.metadata.monotonic_ns);
                    self.process_event(event).await?;
                }
                _ = decision_poll.tick() => {
                    let now_ns = self.clock.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    if decision_scheduler.due(now_ns).is_some() {
                        self.refresh_timer_from_wall_clock();
                        self.run_decision_cycle().await?;
                        decision_scheduler.decided(now_ns);
                    }
                }
                _ = reconcile_interval.tick() => {
                    if let Some(snapshot) = self.state.snapshot() {
                        if let Err(error) = self.execution.reconcile(&snapshot.state).await {
                            warn!(%error, "execution reconciliation failed");
                        }
                    }
                }
                _ = tokio::signal::ctrl_c() => {
                    info!("interrupt received; stopping lanes");
                    for sender in &self.lane_commands {
                        let _ = sender.send(LaneCommand::Stop);
                    }
                    break;
                }
            }
        }
        Ok(())
    }

    pub async fn run_replay(&mut self, path: impl AsRef<Path>) -> Result<()> {
        let mut replay = ReplayReader::open(path).await?;
        let decision_interval_ns = self
            .config
            .operation
            .decision_interval_ms
            .saturating_mul(1_000_000);
        while let Some(event) = replay.next_event().await? {
            let event_time = event.metadata.monotonic_ns;
            self.process_event(event).await?;
            if event_time.saturating_sub(self.last_decision_monotonic_ns) >= decision_interval_ns {
                self.refresh_timer_from_replay_clock();
                self.run_decision_cycle().await?;
                self.last_decision_monotonic_ns = event_time;
            }
        }
        Ok(())
    }

    async fn spawn_source_lanes(&mut self) -> Result<()> {
        for source in self.config.sources.iter().filter(|source| source.enabled) {
            let source = Arc::new(source.clone());
            let publisher = self.bus.make_lane(
                source.id.clone(),
                source.priority,
                source.roles.contains(&SourceRole::KalshiAccount),
                source.queue.clone(),
            );
            let identity = self.identity_for_source(&source);
            let adapter = ConfigDrivenAdapter::new(source.clone(), self.clock.clone(), identity)?;
            let (command_tx, command_rx) = watch::channel(LaneCommand::Run);
            self.lane_commands.push(command_tx);
            let supervisor = LaneSupervisor::new(
                source,
                adapter,
                publisher,
                command_rx,
                Duration::from_millis(self.config.operation.reconnect_min_ms),
                Duration::from_millis(self.config.operation.reconnect_max_ms),
                self.clock.clone(),
            );
            tokio::spawn(supervisor.run());
        }
        Ok(())
    }

    async fn process_event(&mut self, event: NormalizedEvent) -> Result<()> {
        if let Some(recorder) = &self.recorder {
            recorder.try_record_required(RecordKind::Event(event.clone()))?;
        }
        if let Some(before) = self.state.snapshot() {
            for specialist in &mut self.specialists {
                specialist.observe(&event, &before.state);
            }
        }
        let order_update = match &event.kind {
            NormalizedEventKind::OwnOrder(update) => {
                Some((update.order_id.clone(), Some(update.status)))
            }
            NormalizedEventKind::CausalIngress(envelope) => match &envelope.payload {
                IngestPayload::OwnOrder { order_id, .. } => Some((order_id.clone(), None)),
                IngestPayload::Fill { order_id, .. } => Some((order_id.clone(), None)),
                _ => None,
            },
            _ => None,
        };
        self.state.apply(&event);
        if let Some((order_id, explicit_status)) = order_update {
            let snapshot = self
                .state
                .snapshot()
                .expect("an applied event publishes a state snapshot");
            let status = explicit_status.or_else(|| {
                snapshot
                    .state
                    .account_truth
                    .orders_by_id
                    .get(&order_id)
                    .map(|order| order.status)
            });
            if let Some(status) = status {
                self.execution
                    .on_order_status(&order_id, status, &snapshot.state)
                    .await?;
            }
        }
        Ok(())
    }

    fn observe_runtime_binding(&self, event: &NormalizedEvent) -> Result<()> {
        let NormalizedEventKind::CausalIngress(envelope) = &event.kind else {
            return Ok(());
        };
        if let IngestPayload::MarketDiscovery { market_ticker, .. } = &envelope.payload {
            self.market_identity.bind_exact(market_ticker.clone())?;
        }
        if let IngestPayload::InstrumentMapping {
            provider,
            market_kind,
            instrument,
            ..
        } = &envelope.payload
        {
            anyhow::ensure!(provider == "hyperliquid", "unsupported identity provider");
            match market_kind.as_str() {
                "spot" => self
                    .hyperliquid_spot_identity
                    .bind_exact(instrument.clone())?,
                "perpetual" => self
                    .hyperliquid_perpetual_identity
                    .bind_exact(instrument.clone())?,
                other => anyhow::bail!("unsupported Hyperliquid market kind {other}"),
            }
        }
        Ok(())
    }

    fn identity_for_source(&self, source: &crate::config::SourceConfig) -> IdentityBinding {
        match source.normalization_profile.as_str() {
            "kalshi_market" => IdentityBinding::bound(self.config.identity.series_ticker.clone()),
            "kalshi_book"
            | "kalshi_ticker"
            | "kalshi_trade"
            | "kalshi_own_order"
            | "kalshi_fill"
            | "kalshi_position"
            | "kalshi_position_reconciliation" => self.market_identity.clone(),
            "kalshi_cfbenchmarks_value" => {
                IdentityBinding::bound(self.config.identity.expected_benchmark_product.clone())
            }
            "bitstamp_depth" => manifest_identity("bitstamp_constituent"),
            "coinbase_depth" => manifest_identity("coinbase_constituent"),
            "kraken_depth" => manifest_identity("kraken_constituent"),
            "hyperliquid_info" => IdentityBinding::bound(self.config.identity.asset.to_string()),
            "hyperliquid_market" if source.id.contains("spot") => {
                self.hyperliquid_spot_identity.clone()
            }
            "hyperliquid_market" if source.id.contains("perpetual") => {
                self.hyperliquid_perpetual_identity.clone()
            }
            // Hyperliquid identities must be bound from metadata. Do not assume
            // a mutable spot index or silently alias spot and perpetual.
            _ => IdentityBinding::default(),
        }
    }

    async fn run_decision_cycle(&mut self) -> Result<()> {
        let Some(snapshot) = self.state.snapshot() else {
            return Ok(());
        };
        let state = &snapshot.state;
        let features = self.features.compute(state);
        let signals: Vec<SpecialistSignal> = self
            .specialists
            .iter_mut()
            .map(|specialist| specialist.evaluate(state, &features))
            .collect();
        let capability = self.capability_guard.evaluate(state);
        let target = self
            .controller
            .decide(state, &features, &signals, capability);

        if let Some(recorder) = &self.recorder {
            recorder.record_replaceable(RecordKind::FeatureFrame(features.clone()));
            recorder
                .record_required(RecordKind::SpecialistSignals(signals.clone()))
                .await?;
            recorder
                .record_required(RecordKind::Target(target.clone()))
                .await?;
        }

        let active_target = match &target {
            TargetIntent::Active(target) => Some(target.clone()),
            _ => None,
        };
        self.execution.accept_target(target, state).await?;
        if let Some(active_target) = active_target {
            self.next_target_version = self.next_target_version.saturating_add(1);
            let transition_id = self
                .execution
                .active_plan()
                .filter(|plan| plan.target.leg_id == active_target.leg_id)
                .map(|plan| plan.transition_id.to_string())
                .unwrap_or_else(|| format!("pending-leg-{}", active_target.leg_id));
            let tracking_event =
                controller_target_event(&active_target, self.next_target_version, transition_id);
            if let Some(recorder) = &self.recorder {
                recorder
                    .record_required(RecordKind::Event(tracking_event.clone()))
                    .await?;
            }
            self.state.apply(&tracking_event);
        }
        if let (Some(recorder), Some(plan)) = (&self.recorder, self.execution.active_plan()) {
            recorder
                .record_required(RecordKind::Transition(plan.clone()))
                .await?;
        }
        self.last_decision_monotonic_ns = state.clock.last_event_monotonic_ns;
        Ok(())
    }

    fn refresh_timer_from_wall_clock(&mut self) {
        let Some(snapshot) = self.state.snapshot() else {
            return;
        };
        let Some(market) = snapshot.state.market_definition() else {
            return;
        };
        let milliseconds = (market.close_time - Utc::now()).num_milliseconds().max(0);
        let monotonic_ns = self.clock.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.state.apply(&timer_event(
            Some(market.market_ticker.clone()),
            Some(rust_decimal::Decimal::from(milliseconds) / rust_decimal::Decimal::from(1000u32)),
            monotonic_ns,
            Utc::now(),
        ));
    }

    fn refresh_timer_from_replay_clock(&mut self) {
        let Some(snapshot) = self.state.snapshot() else {
            return;
        };
        let (Some(market), Some(receive_time)) = (
            snapshot.state.market_definition(),
            snapshot.state.clock.last_event_receive_time,
        ) else {
            return;
        };
        let milliseconds = (market.close_time - receive_time).num_milliseconds().max(0);
        self.state.apply(&timer_event(
            Some(market.market_ticker.clone()),
            Some(rust_decimal::Decimal::from(milliseconds) / rust_decimal::Decimal::from(1000u32)),
            snapshot.state.clock.last_event_monotonic_ns,
            receive_time,
        ));
    }
}

fn controller_target_event(
    target: &SignedTarget,
    target_version: u64,
    transition_id: String,
) -> NormalizedEvent {
    let receive_time = Utc::now();
    NormalizedEvent {
        metadata: local_metadata(
            "controller_target",
            vec![SourceRole::KalshiAccount],
            target.generated_monotonic_ns,
            receive_time,
        ),
        kind: NormalizedEventKind::AccountTarget(AccountTargetVersion {
            market_ticker: target.market_ticker.clone(),
            target_version,
            transition_id,
            signed_contracts: target.signed_contracts,
        }),
    }
}

fn timer_event(
    market_ticker: Option<String>,
    seconds_remaining: Option<rust_decimal::Decimal>,
    monotonic_ns: u64,
    receive_time: chrono::DateTime<Utc>,
) -> NormalizedEvent {
    NormalizedEvent {
        metadata: local_metadata("controller_clock", Vec::new(), monotonic_ns, receive_time),
        kind: NormalizedEventKind::Timer(TimerEvent {
            market_ticker,
            seconds_remaining,
            final_minute: seconds_remaining
                .map(|seconds| seconds <= rust_decimal::Decimal::from(60u32))
                .unwrap_or(false),
        }),
    }
}

fn local_metadata(
    source_id: &str,
    roles: Vec<SourceRole>,
    monotonic_ns: u64,
    receive_time: chrono::DateTime<Utc>,
) -> EventMetadata {
    let receive_unix_ns = receive_time
        .timestamp_nanos_opt()
        .unwrap_or_default()
        .max(0) as u64;
    EventMetadata {
        event_id: uuid::Uuid::new_v4(),
        source_id: source_id.into(),
        connection_id: "local_reducer".into(),
        priority: EventPriority::Critical,
        roles,
        source_time: Some(receive_time),
        exchange_time: None,
        receive_time,
        receive_unix_ns,
        monotonic_ns,
        sequence: None,
        continuity: ContinuityState::Continuous,
        queue_age_ms: 0,
        parents: Vec::new(),
        schema_version: 1,
    }
}

fn manifest_identity(source_id: &str) -> IdentityBinding {
    required_phase2_manifests()
        .into_iter()
        .find(|manifest| manifest.source_id == source_id)
        .map(|manifest| IdentityBinding::bound(manifest.instrument))
        .unwrap_or_default()
}
