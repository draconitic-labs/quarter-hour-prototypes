use crate::{
    benchmark::BenchmarkMesh,
    book::KalshiBook,
    config::Config,
    decision::DecisionEngine,
    execution::{ExecutionOwner, MockTransport, Transport},
    kalshi::KalshiClient,
    probability::ProbabilityModel,
    recorder::Recorder,
    response::ResponseModel,
    settlement::SettlementGeometry,
    source,
    types::{
        ContractMetadata, DecisionRecord, EventKind, FairState, MarketEvent, ReferenceState,
        ResponseForecast, Side, SourceId, Target,
    },
    util::{monotonic_ns, realtime_ms},
};
use anyhow::Result;
use std::{collections::HashMap, time::Duration};
use tokio::{
    sync::mpsc,
    time::{interval, sleep, Instant},
};
use tokio_util::sync::CancellationToken;

enum ContractExit {
    Deadline,
    Interrupted,
    Rollover,
}

pub struct Engine {
    config: Config,
    kalshi: KalshiClient,
    metadata: ContractMetadata,
    settlement: SettlementGeometry,
    mesh: BenchmarkMesh,
    book: KalshiBook,
    reference: ReferenceState,
    fair: FairState,
    forecasts: Vec<ResponseForecast>,
    response: ResponseModel,
    decision: DecisionEngine,
    execution: Option<ExecutionOwner>,
    latest_target: Target,
    recorder: Recorder,
    record_task: Option<tokio::task::JoinHandle<anyhow::Result<()>>>,
    last_provisional_second: usize,
}

impl Engine {
    pub async fn new(config: Config) -> Result<Self> {
        let kalshi = KalshiClient::new(&config)?;
        let (recorder, task) = Recorder::spawn(config.record_path.clone(), 8192);
        Ok(Self {
            metadata: ContractMetadata::default(),
            settlement: SettlementGeometry::new(7, true),
            mesh: BenchmarkMesh::new(),
            book: KalshiBook::default(),
            reference: ReferenceState::default(),
            fair: FairState::default(),
            forecasts: Vec::new(),
            response: ResponseModel::new(),
            decision: DecisionEngine::new(config.clone()),
            execution: None,
            latest_target: Target::default(),
            recorder,
            record_task: Some(task),
            last_provisional_second: usize::MAX,
            config,
            kalshi,
        })
    }

    async fn prepare_contract(&mut self) -> Result<()> {
        if self.config.live_sources {
            self.metadata = if self.config.market_ticker.is_empty() {
                self.kalshi.discover_active_market("KXDOGE15M").await?
            } else {
                let now = realtime_ms();
                ContractMetadata {
                    market_ticker: self.config.market_ticker.clone(),
                    open_unix_ms: now,
                    close_unix_ms: now + 900_000,
                    ..ContractMetadata::default()
                }
            };
            self.book = self.kalshi.fetch_orderbook(&self.metadata.market_ticker).await?;
        } else {
            let now = realtime_ms();
            self.metadata = ContractMetadata {
                market_ticker: "KXDOGE15M-DEMO".into(),
                open_unix_ms: now,
                close_unix_ms: now + 900_000,
                opening_target: 0.2000000,
                ..ContractMetadata::default()
            };
            self.book = KalshiBook { ticker: self.metadata.market_ticker.clone(), ..KalshiBook::default() };
            let arrival = monotonic_ns();
            self.book.yes.update(true, 0.48, 20.0, 0, arrival);
            self.book.yes.update(false, 0.52, 20.0, 0, arrival);
        }

        self.settlement = SettlementGeometry::new(
            self.metadata.settlement_decimals,
            self.metadata.equality_resolves_yes,
        );
        self.settlement.set_opening_target(self.metadata.opening_target);
        self.decision.set_quantity_increment(self.metadata.quantity_increment);
        self.last_provisional_second = usize::MAX;
        self.latest_target = Target::default();
        self.fair = FairState::default();
        self.forecasts.clear();

        let transport = if self.config.live_execution {
            Transport::live(self.kalshi.clone())
        } else {
            Transport::Mock(MockTransport::default())
        };
        self.execution = Some(ExecutionOwner::new(
            transport,
            self.metadata.market_ticker.clone(),
        ));
        Ok(())
    }

    fn spawn_sources(
        &self,
        sender: mpsc::Sender<MarketEvent>,
        cancel: CancellationToken,
    ) {
        if !self.config.live_sources { return; }
        for config in self.config.sources.clone() {
            if !config.enabled { continue; }
            let source_id = config.id;
            if source_id == SourceId::Pyth {
                let tx = sender.clone();
                let token = cancel.clone();
                let url = self.config.pyth_url.clone();
                let auth = self.config.pyth_token.clone();
                tokio::spawn(async move {
                    let _ = source::run_pyth_sse(url, auth, tx, token).await;
                });
                continue;
            }

            let mut headers = HashMap::new();
            if matches!(source_id, SourceId::Kalshi | SourceId::CfOfficial) {
                headers = self.kalshi.websocket_headers();
                if headers.is_empty() { continue; }
            }
            let tx = sender.clone();
            let token = cancel.clone();
            let market = self.metadata.market_ticker.clone();
            tokio::spawn(async move {
                let _ = source::run_websocket(
                    source_id,
                    config.url,
                    market,
                    headers,
                    tx,
                    token,
                )
                .await;
            });
        }
    }

    fn apply(&mut self, event: MarketEvent) {
        if event.source == SourceId::Kalshi {
            match event.kind {
                EventKind::ResetBook => self.book.yes.clear(),
                EventKind::KalshiLevel => {
                    let yes_coordinate_is_bid = event.side == Side::Yes;
                    let yes_coordinate = if yes_coordinate_is_bid {
                        event.price
                    } else {
                        1.0 - event.price
                    };
                    let old = self
                        .book
                        .yes
                        .quantity_at(yes_coordinate_is_bid, yes_coordinate);
                    let quantity = if event.negative_delta {
                        (old - event.quantity).max(0.0)
                    } else if old > 0.0 && event.sequence > 0 {
                        old + event.quantity
                    } else {
                        event.quantity
                    };
                    self.book.yes.update(
                        yes_coordinate_is_bid,
                        yes_coordinate,
                        quantity,
                        event.sequence,
                        event.arrival_ns,
                    );
                    self.book.sequence = event.sequence;
                    self.book.arrival_ns = event.arrival_ns;
                }
                _ => {}
            }
            return;
        }
        if event.kind == EventKind::OfficialSample {
            self.update_sample(event.price, true, event.source_ns);
        }
        self.mesh.apply(&event);
    }

    fn update_sample(&mut self, value: f64, official: bool, source_ns: u64) {
        let source_ms = if source_ns > 0 {
            (source_ns / 1_000_000) as i64
        } else {
            realtime_ms()
        };
        let offset = source_ms - (self.metadata.close_unix_ms - 60_000);
        if offset > 0 && offset <= 60_000 {
            let index = ((offset - 1) / 1000) as usize;
            self.settlement.put_closing(index, value, official, source_ms);
        }
    }

    async fn evaluate(&mut self, now: u64) {
        self.reference = self.mesh.reconstruct(now);
        if self.reference.level <= 0.0 { return; }

        let now_ms = realtime_ms();
        if now_ms >= self.metadata.close_unix_ms - 60_000
            && now_ms <= self.metadata.close_unix_ms
        {
            let second = ((now_ms - (self.metadata.close_unix_ms - 60_000)) / 1000) as usize;
            if second < 60 && second != self.last_provisional_second {
                self.settlement
                    .put_closing(second, self.reference.level, false, now_ms);
                self.last_provisional_second = second;
            }
        }

        self.fair = ProbabilityModel::evaluate(
            &self.reference,
            &self.settlement,
            &self.metadata,
            now_ms,
        );
        if !self.fair.defined
            || self.book.yes.best_bid().is_none()
            || self.book.yes.best_ask().is_none()
        {
            return;
        }

        self.forecasts = self
            .response
            .forecast(&self.fair, &self.reference, &self.book, now);
        let position = self.execution.as_ref().map(|owner| owner.position).unwrap_or_default();
        self.latest_target = self
            .decision
            .choose(&self.fair, &self.forecasts, &self.book, &position);

        let target = self.latest_target.clone();
        let fair = self.fair;
        let forecasts = self.forecasts.clone();
        let book = self.book.clone();
        let decision = &self.decision;
        let result = self
            .execution
            .as_mut()
            .expect("execution owner initialized")
            .apply_target(&target, |position| {
                decision.choose(&fair, &forecasts, &book, position)
            })
            .await;
        let position = self
            .execution
            .as_ref()
            .expect("execution owner initialized")
            .position;
        let first = self.forecasts.first().copied().unwrap_or_default();
        let record = DecisionRecord {
            decision_ns: now,
            ticker: self.metadata.market_ticker.clone(),
            rule_version: self.metadata.rule_version.clone(),
            reference: self.reference.level,
            fair_yes: self.fair.yes_probability,
            yes_bid: self.book.yes_bid(),
            yes_ask: self.book.yes_ask(),
            no_bid: self.book.no_bid(),
            no_ask: self.book.no_ask(),
            predicted_yes_bid: first.yes_bid_mean,
            predicted_no_bid: first.no_bid_mean,
            target: self.latest_target.clone(),
            position,
            order_result: result,
        };
        let _ = self.recorder.try_record(record);
    }

    fn demo_tick(&mut self, tick: u64, now: u64) {
        let time = tick as f64 * 0.02;
        let base = 0.2000
            + 0.00035 * (time * 2.1).sin()
            + 0.00015 * (time * 8.3).sin()
            + 0.000001 * time;
        for (source, mid, spread, imbalance) in [
            (SourceId::Coinbase, base, 0.00001, 0.15 * (time * 5.0).sin()),
            (SourceId::Gemini, base + 0.000002 * time.sin(), 0.000014, 0.12 * (time * 4.7).sin()),
            (SourceId::Kraken, base - 0.000001 * time.cos(), 0.000012, 0.10 * (time * 5.3).sin()),
            (SourceId::BinanceFutures, base + 0.000015 * (time * 7.0 + 0.4).sin(), 0.000008, 0.20 * (time * 7.0).sin()),
            (SourceId::Bybit, base + 0.000013 * (time * 7.0 + 0.5).sin(), 0.000009, 0.18 * (time * 7.0).sin()),
        ] {
            self.apply(MarketEvent::bbo(
                source,
                now,
                tick + 1,
                mid - spread / 2.0,
                1000.0 * (1.0 + imbalance),
                mid + spread / 2.0,
                1000.0 * (1.0 - imbalance),
            ));
        }
        let latent = 1.0
            / (1.0 + (-(base - self.metadata.opening_target) / 0.00012).exp());
        let delayed =
            (0.5 + 0.75 * (latent - 0.5) + 0.03 * (time * 1.4).sin()).clamp(0.02, 0.98);
        self.book.yes.clear();
        self.book
            .yes
            .update(true, (delayed - 0.02).max(0.001), 12.0, tick, now);
        self.book
            .yes
            .update(false, (delayed + 0.02).min(0.999), 12.0, tick, now);
    }

    async fn run_one_contract(
        &mut self,
        receiver: &mut mpsc::Receiver<MarketEvent>,
        deadline: Instant,
    ) -> Result<ContractExit> {
        let mut evaluate_tick = interval(Duration::from_millis(if self.config.live_sources { 2 } else { 20 }));
        let mut print_tick = interval(Duration::from_secs(1));
        let mut tick = 0_u64;
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => return Ok(ContractExit::Interrupted),
                _ = tokio::time::sleep_until(deadline) => return Ok(ContractExit::Deadline),
                _ = evaluate_tick.tick() => {
                    let now = monotonic_ns();
                    if !self.config.live_sources {
                        self.demo_tick(tick, now);
                        tick += 1;
                    }
                    while let Ok(event) = receiver.try_recv() { self.apply(event); }
                    self.evaluate(now).await;
                    if self.config.live_sources && realtime_ms() > self.metadata.close_unix_ms + 1_000 {
                        return Ok(ContractExit::Rollover);
                    }
                }
                _ = print_tick.tick() => {
                    if self.config.console_ui {
                        println!(
                            "ticker={} ref={:.8} fair_yes={:.4} yes={:.3}/{:.3} no={:.3}/{:.3} target={:?} x{:.2} position={:?}",
                            self.metadata.market_ticker,
                            self.reference.level,
                            self.fair.yes_probability,
                            self.book.yes_bid(),
                            self.book.yes_ask(),
                            self.book.no_bid(),
                            self.book.no_ask(),
                            self.latest_target.side,
                            self.latest_target.quantity,
                            self.execution.as_ref().map(|owner| owner.position.side).unwrap_or(Side::Flat),
                        );
                    }
                }
            }
        }
    }

    pub async fn run(mut self, duration: Duration) -> Result<()> {
        let deadline = Instant::now() + duration;
        loop {
            self.prepare_contract().await?;
            let (sender, mut receiver) = mpsc::channel(8192);
            let cancel = CancellationToken::new();
            self.spawn_sources(sender, cancel.clone());
            let reason = self.run_one_contract(&mut receiver, deadline).await?;
            cancel.cancel();

            match reason {
                ContractExit::Deadline | ContractExit::Interrupted => break,
                ContractExit::Rollover => {
                    if !self.config.live_sources
                        || !self.config.market_ticker.is_empty()
                        || Instant::now() >= deadline
                    {
                        break;
                    }
                    sleep(Duration::from_millis(250)).await;
                }
            }
        }

        drop(self.recorder);
        if let Some(task) = self.record_task.take() { task.await??; }
        Ok(())
    }
}
