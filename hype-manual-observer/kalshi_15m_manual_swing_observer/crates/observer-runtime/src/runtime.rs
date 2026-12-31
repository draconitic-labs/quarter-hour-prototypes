use anyhow::{Context, Result};
use market_registry::KalshiRestClient;
use observer_domain::{
    AdvisoryAction, AdvisorySnapshot, EventEnvelope, ExactMarketIdentity, ManualActionKind,
    ManualActionRecord, ObserverSnapshot, SequenceState, SourceId,
};
use parking_lot::{Mutex, RwLock};
use recorder::{JsonlRecorder, RecordingEnvelope, RecordingPayload};
use rust_decimal::Decimal;
use selected_session::{gate_event, GateResult, SelectedSessionManager};
use signal_engine::SignalThresholds;
use source_adapters::{
    hyperliquid, kalshi, resolve_public_bindings, run_venue_stream, NormalizedPayload,
};
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    config::{ObserverConfig, RunMode},
    pipeline::{session_meta_envelope, SessionPipeline},
    snapshot::{placeholder_advisory, to_ui, UiObserverView},
};

#[derive(Clone)]
pub struct ObserverRuntime {
    pub config: ObserverConfig,
    rest: KalshiRestClient,
    session: SelectedSessionManager,
    markets: Arc<RwLock<Vec<ExactMarketIdentity>>>,
    snapshot: Arc<RwLock<Option<ObserverSnapshot>>>,
    last_action: Arc<RwLock<Option<AdvisoryAction>>>,
    engine: Arc<Mutex<Option<SessionPipeline>>>,
    recorder: Arc<Mutex<Option<JsonlRecorder>>>,
    events: mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    recordings_dir: PathBuf,
    /// Generation of an active replay session; 0 when live. Auto-roll must not
    /// tear down a replay of a past window just because its close time passed.
    replay_generation: Arc<AtomicU64>,
}

impl ObserverRuntime {
    pub fn start(config: ObserverConfig) -> (Arc<Self>, JoinHandle<()>) {
        let rest = KalshiRestClient::new(config.kalshi.rest_base_url.clone());
        let recordings_dir = config.application.recordings_directory.clone();
        let (events, receiver) =
            mpsc::channel(config.recording.normalized_event_capacity.max(1024));
        let runtime = Arc::new(Self {
            rest,
            session: SelectedSessionManager::default(),
            markets: Arc::new(RwLock::new(Vec::new())),
            snapshot: Arc::new(RwLock::new(None)),
            last_action: Arc::new(RwLock::new(None)),
            engine: Arc::new(Mutex::new(None)),
            recorder: Arc::new(Mutex::new(None)),
            events,
            recordings_dir,
            replay_generation: Arc::new(AtomicU64::new(0)),
            config,
        });
        let loop_runtime = (*runtime).clone();
        let handle = tokio::spawn(async move { loop_runtime.event_loop(receiver).await });
        (runtime, handle)
    }

    pub fn discovered_markets(&self) -> Vec<ExactMarketIdentity> {
        self.markets.read().clone()
    }

    pub fn current_snapshot(&self) -> Option<ObserverSnapshot> {
        self.snapshot.read().clone()
    }

    pub fn current_view(&self) -> Option<UiObserverView> {
        self.current_snapshot()
            .map(|s| to_ui(&s, OffsetDateTime::now_utc()))
    }

    pub fn set_evaluation_quantity(&self, quantity: Decimal) {
        if let Some(pipeline) = self.engine.lock().as_mut() {
            pipeline.state.evaluation_quantity = quantity;
        }
    }

    pub async fn refresh_markets(&self) -> Result<Vec<ExactMarketIdentity>> {
        let markets = match self.config.application.mode {
            RunMode::Mock => mock_markets(),
            _ => match self.rest.discover_current_fifteen_minute_crypto().await {
                Ok(found) if !found.is_empty() => found,
                Ok(_) => {
                    let previous = self.markets.read().clone();
                    if previous
                        .iter()
                        .any(|market| !market.ticker.contains("MOCK"))
                    {
                        previous
                    } else {
                        anyhow::bail!("live discovery returned no open 15-minute crypto markets")
                    }
                }
                Err(error) => {
                    let previous = self.markets.read().clone();
                    if previous
                        .iter()
                        .any(|market| !market.ticker.contains("MOCK"))
                    {
                        warn!(%error, "live discovery failed; keeping previous live markets");
                        previous
                    } else {
                        return Err(error).context("live discovery failed");
                    }
                }
            },
        };
        self.reconcile_opening_reference(&markets);
        *self.markets.write() = markets.clone();
        Ok(markets)
    }

    fn reconcile_opening_reference(&self, markets: &[ExactMarketIdentity]) {
        let Some((generation, ticker)) = self
            .current_snapshot()
            .map(|snapshot| (snapshot.generation, snapshot.market.ticker))
        else {
            return;
        };
        let Some(reference) = markets
            .iter()
            .find(|market| market.ticker == ticker)
            .and_then(|market| market.opening_reference)
        else {
            return;
        };
        // The pipeline state is the source of truth for every future snapshot.
        // Updating only the published snapshot would be erased on the next tick.
        if let Some(pipeline) = self.engine.lock().as_mut() {
            let state = &mut pipeline.state;
            if state.generation == generation && state.settlement.opening_reference.is_none() {
                state.identity.opening_reference = Some(reference);
                state.settlement.opening_reference = Some(reference);
            }
        }
        if let Some(snapshot) = self.snapshot.write().as_mut() {
            if snapshot.generation == generation
                && snapshot.advisory.settlement.opening_reference.is_none()
            {
                snapshot.market.opening_reference = Some(reference);
                snapshot.advisory.settlement.opening_reference = Some(reference);
            }
        }
    }

    pub async fn roll_if_expired(&self) -> Result<Option<String>> {
        // A replayed past window is expired by definition; rolling away from it
        // would tear the replay down within a second of starting it. The flag
        // is cleared whenever a live market is selected.
        if self.replay_generation.load(Ordering::Relaxed) != 0 {
            return Ok(None);
        }
        let Some(snapshot) = self.current_snapshot() else {
            return Ok(None);
        };
        let expired = snapshot.advisory.settlement.time_remaining_ms == 0
            || snapshot.market.close_time <= OffsetDateTime::now_utc();
        if !expired {
            return Ok(None);
        }
        let _ = self.refresh_markets().await;
        let current = self.session.current_identity();
        let Some(ticker) = self.preferred_ticker_after(current.as_ref()) else {
            if let Some(pipeline) = self.engine.lock().as_mut() {
                pipeline.set_between_windows(true);
            }
            return Ok(None);
        };
        if self.current_identity_ticker().as_deref() == Some(ticker.as_str()) {
            return Ok(None);
        }
        self.select_market(&ticker).await?;
        Ok(Some(ticker))
    }

    fn current_identity_ticker(&self) -> Option<String> {
        self.session.current_identity().map(|m| m.ticker)
    }

    /// Prefer the soonest-closing open market so the assistant is immediately useful.
    pub fn preferred_ticker(&self) -> Option<String> {
        self.preferred_ticker_after(None)
    }

    /// When the current window expires, stay on the same series/asset if a live
    /// successor exists. If none is open yet, wait rather than jumping coins.
    pub fn preferred_ticker_after(
        &self,
        current: Option<&observer_domain::ExactMarketIdentity>,
    ) -> Option<String> {
        let now = OffsetDateTime::now_utc();
        choose_preferred_ticker(&self.markets.read(), now, current)
    }

    pub async fn select_market(&self, ticker: &str) -> Result<u64> {
        let cached = self
            .markets
            .read()
            .iter()
            .find(|m| m.ticker == ticker)
            .cloned();
        let identity = match self.config.application.mode {
            RunMode::Mock => cached.unwrap_or_else(|| crate::snapshot::empty_identity(ticker)),
            _ if ticker.contains("MOCK") => {
                cached.unwrap_or_else(|| crate::snapshot::empty_identity(ticker))
            }
            _ => {
                if let Some(cached) = cached {
                    cached
                } else {
                    match self.rest.get_market(ticker).await {
                        Ok(identity) => identity,
                        Err(error) => {
                            return Err(error).context("unknown market ticker");
                        }
                    }
                }
            }
        };
        if identity.ticker.is_empty() {
            anyhow::bail!("unknown market ticker");
        }
        self.replay_generation.store(0, Ordering::Relaxed);
        let runtime = self.clone();
        let quantity = self.config.evaluation_quantity();
        let recordings_dir = self.recordings_dir.clone();
        let flush_every = self.config.recording.flush_every_records.max(1);
        let mode = self.config.application.mode;
        let credentials = self.config.kalshi_credentials();
        let request_relay = self.config.kalshi.request_cfbenchmarks_relay;
        let generation = self
            .session
            .switch(identity.clone(), move |generation, cancellation| {
                let runtime = runtime.clone();
                let identity = identity.clone();
                let recordings_dir = recordings_dir.clone();
                async move {
                    runtime.init_session_state(generation, &identity, quantity);
                    let recording_path =
                        recordings_dir.join(format!("{generation}-{}.jsonl", identity.ticker));
                    let recorder = JsonlRecorder::start(&recording_path, 8192, flush_every)
                        .await
                        .ok();
                    if let Some(recorder) = recorder.as_ref() {
                        let _ = recorder
                            .append(session_meta_envelope(
                                &identity,
                                generation,
                                quantity,
                                time_ns(),
                            ))
                            .await;
                    }
                    *runtime.recorder.lock() = recorder;
                    let tasks = vec![spawn_named(runtime.clone().bootstrap_and_stream(
                        generation,
                        identity.clone(),
                        cancellation.clone(),
                        mode,
                        credentials.clone(),
                        request_relay,
                    ))];
                    Ok((tasks, Some(recording_path)))
                }
            })
            .await?;
        Ok(generation)
    }

    /// Start a session for a recorded past market without any live source
    /// bundle or a new recorder. Live streams for a closed market would
    /// interleave with the replayed events and corrupt the replayed book.
    async fn select_replay_session(&self, identity: ExactMarketIdentity) -> Result<u64> {
        let runtime = self.clone();
        let quantity = self.config.evaluation_quantity();
        let generation = self
            .session
            .switch(identity.clone(), move |generation, _cancellation| {
                let runtime = runtime.clone();
                let identity = identity.clone();
                async move {
                    // Flag before the placeholder snapshot exists so the
                    // 1-second auto-roll can never observe an "expired"
                    // replay session in the gap.
                    runtime
                        .replay_generation
                        .store(generation, Ordering::Relaxed);
                    runtime.init_session_state(generation, &identity, quantity);
                    *runtime.recorder.lock() = None;
                    Ok((Vec::new(), None))
                }
            })
            .await?;
        Ok(generation)
    }

    fn init_session_state(
        &self,
        generation: u64,
        identity: &ExactMarketIdentity,
        quantity: Decimal,
    ) {
        let thresholds = self.config.signal_thresholds();
        let pipeline = SessionPipeline::new(
            generation,
            identity.clone(),
            quantity,
            thresholds,
            &self.config.signal.scale_horizons_ms,
            &self.config.signal.scale_alphas,
        );
        *self.engine.lock() = Some(pipeline);
        *self.last_action.write() = None;
        *self.snapshot.write() = Some(ObserverSnapshot {
            generation,
            market: identity.clone(),
            advisory: placeholder_advisory(identity),
            source_health: Vec::new(),
            paths: Default::default(),
            window: observer_domain::WindowInterpretation::default(),
            completed_theses: Vec::new(),
            readiness: observer_domain::SessionReadiness {
                ready: false,
                identity_ok: true,
                book_ok: false,
                essential_stream_ok: false,
                between_windows: false,
                label: "waiting for selected book snapshot".into(),
            },
            call_markers: Vec::new(),
        });
    }

    pub async fn record_manual_action(
        &self,
        kind: ManualActionKind,
        price: Option<Decimal>,
        quantity: Option<Decimal>,
        note: Option<String>,
    ) -> Result<ManualActionRecord> {
        let snapshot = self
            .current_snapshot()
            .context("no selected market snapshot")?;
        let record = ManualActionRecord {
            id: Uuid::new_v4(),
            market_generation: snapshot.generation,
            market_ticker: snapshot.market.ticker.clone(),
            recorded_at: OffsetDateTime::now_utc(),
            monotonic_ns: snapshot.advisory.issued_at_monotonic_ns,
            kind,
            price,
            quantity,
            note,
            advisory_at_action: snapshot.advisory,
        };
        tokio::fs::create_dir_all(&self.recordings_dir).await?;
        let path = self
            .recordings_dir
            .join(format!("manual-actions-{}.jsonl", record.market_ticker));
        let mut line = serde_json::to_vec(&record)?;
        line.push(b'\n');
        use tokio::io::AsyncWriteExt;
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        file.write_all(&line).await?;
        if let Some(recorder) = self.recorder.lock().as_ref() {
            recorder.try_append(RecordingEnvelope {
                schema_version: recorder::RECORDING_SCHEMA_VERSION,
                ticker: record.market_ticker.clone(),
                generation: record.market_generation,
                source_id: "journal".into(),
                source_event_time: Some(record.recorded_at.to_string()),
                exchange_time: None,
                receipt_time_ns: record.monotonic_ns,
                sequence: SequenceState::Unsequenced,
                event_kind: "manual_action".into(),
                payload: RecordingPayload::ManualAction {
                    record: record.clone(),
                },
            });
        }
        if let Some(pipeline) = self.engine.lock().as_mut() {
            pipeline.note_operator_action(format!("{:?}", kind));
        }
        Ok(record)
    }

    pub fn list_recordings(&self) -> Vec<String> {
        self.list_recording_items()
            .into_iter()
            .map(|item| item.filename)
            .collect()
    }

    pub fn list_recording_items(&self) -> Vec<replay::RecordingListItem> {
        let mut items = Vec::new();
        let Ok(dir) = std::fs::read_dir(&self.recordings_dir) else {
            return items;
        };
        for entry in dir.flatten() {
            let filename = match entry.file_name().into_string() {
                Ok(name) if name.ends_with(".jsonl") => name,
                _ => continue,
            };
            let path = entry.path();
            let summary = std::fs::read_to_string(&path)
                .ok()
                .and_then(|raw| {
                    let rows: Vec<RecordingEnvelope> = raw
                        .lines()
                        .filter(|l| !l.trim().is_empty())
                        .filter_map(|l| serde_json::from_str(l).ok())
                        .collect();
                    if rows.is_empty() {
                        None
                    } else {
                        Some(replay::summarize_recording(&filename, &rows))
                    }
                })
                .unwrap_or_else(|| replay::RecordingListItem {
                    filename: filename.clone(),
                    ticker: None,
                    started_at: None,
                    duration_ms: None,
                    schema_version: None,
                    complete: false,
                    event_count: 0,
                });
            items.push(summary);
        }
        items.sort_by(|a, b| b.filename.cmp(&a.filename));
        items
    }

    pub async fn start_replay(&self, recording: String, speed: f64) -> Result<String> {
        let speed = replay::validate_speed(speed)?;
        let path = replay::resolve_recording_path(&self.recordings_dir, &recording)?;
        let records = replay::load_recording(&path).await?;
        if records.is_empty() {
            anyhow::bail!("recording {recording} contained no replayable events");
        }
        let identity = records.iter().find_map(|row| match &row.payload {
            RecordingPayload::SessionMeta { identity, .. } => Some(identity.clone()),
            _ => None,
        });
        let Some(identity) = identity else {
            anyhow::bail!(
                "recording {recording} has no session_meta; it cannot be replayed as its own session"
            );
        };
        let generation = self.select_replay_session(identity).await?;
        let (tx, mut rx) = mpsc::channel(256);
        tokio::spawn(async move {
            let _ = replay::pace_envelopes(records, speed, tx).await;
        });
        let events = self.events.clone();
        tokio::spawn(async move {
            while let Some(envelope) = rx.recv().await {
                if let RecordingPayload::Event { payload } = envelope.payload {
                    let event = EventEnvelope {
                        source_id: SourceId::new(envelope.source_id),
                        market_generation: generation,
                        source_event_time: envelope
                            .source_event_time
                            .as_deref()
                            .and_then(|raw| OffsetDateTime::parse(raw, &Rfc3339).ok()),
                        exchange_time: envelope
                            .exchange_time
                            .as_deref()
                            .and_then(|raw| OffsetDateTime::parse(raw, &Rfc3339).ok()),
                        local_receive_monotonic_ns: envelope.receipt_time_ns,
                        normalized_monotonic_ns: envelope.receipt_time_ns,
                        sequence: envelope.sequence,
                        payload,
                    };
                    if events.send(event).await.is_err() {
                        break;
                    }
                }
            }
            // The finished tape stays on screen for study. Selecting any
            // market from the UI ends the replay session and resumes live.
        });
        Ok(format!("replay accepted for {recording}"))
    }

    pub async fn replay_offline(
        &self,
        recording: &str,
    ) -> Result<Vec<observer_domain::AdvisoryAction>> {
        let path = replay::resolve_recording_path(&self.recordings_dir, recording)?;
        replay_actions_from_path(&path)
    }

    async fn event_loop(self, mut receiver: mpsc::Receiver<EventEnvelope<NormalizedPayload>>) {
        let interval =
            Duration::from_millis(self.config.application.visual_publish_interval_ms.max(16));
        let mut ticker = tokio::time::interval(interval);
        loop {
            tokio::select! {
                maybe = receiver.recv() => {
                    let Some(event) = maybe else { break; };
                    self.apply_event(event);
                }
                _ = ticker.tick() => {
                    self.publish_snapshot(false);
                }
            }
        }
    }

    fn apply_event(&self, event: EventEnvelope<NormalizedPayload>) {
        let Some(generation) = self.session.current_generation() else {
            return;
        };
        if self.config.selected_market.reject_stale_generation_frames
            && gate_event(generation, &event) == GateResult::StaleGeneration
        {
            return;
        }
        let wall = OffsetDateTime::now_utc();
        let applied = {
            let mut engine = self.engine.lock();
            let Some(pipeline) = engine.as_mut() else {
                return;
            };
            pipeline.apply(event, wall)
        };
        let Some(applied) = applied else {
            return;
        };
        *self.snapshot.write() = Some(applied.snapshot.clone());
        if let Some(recorder) = self.recorder.lock().as_ref() {
            for mut envelope in applied.envelopes {
                if envelope.ticker.is_empty() {
                    envelope.ticker = applied.snapshot.market.ticker.clone();
                }
                recorder.try_append(envelope);
            }
        }
        if applied.action_changed {
            *self.last_action.write() = Some(applied.snapshot.advisory.action);
            if self
                .config
                .application
                .urgent_advisory_transitions_immediate
            {
                self.publish_snapshot(true);
            }
        }
    }

    fn publish_snapshot(&self, _urgent: bool) {
        if let Some(pipeline) = self.engine.lock().as_mut() {
            pipeline.state.health.age(time_ns(), 2_500);
            let snap = pipeline.snapshot_at(OffsetDateTime::now_utc());
            *self.snapshot.write() = Some(snap);
        }
    }

    async fn bootstrap_and_stream(
        self,
        generation: u64,
        identity: ExactMarketIdentity,
        cancellation: CancellationToken,
        mode: RunMode,
        credentials: Option<(String, PathBuf)>,
        request_relay: bool,
    ) {
        match mode {
            RunMode::Mock => self.run_mock(generation, identity, cancellation).await,
            RunMode::Replay => {}
            RunMode::Live => {
                self.bootstrap_live_snapshots(&identity, generation).await;
                self.spawn_live_bundle(
                    generation,
                    identity,
                    cancellation,
                    credentials,
                    request_relay,
                )
                .await;
            }
        }
    }

    async fn bootstrap_live_snapshots(&self, identity: &ExactMarketIdentity, generation: u64) {
        if !self.config.selected_market.snapshot_before_ready {
            return;
        }
        if let Ok(book) = self.rest.get_orderbook_snapshot(&identity.ticker).await {
            let yes = book
                .yes_dollars
                .iter()
                .filter_map(|[p, q]| {
                    Some(source_adapters::Level {
                        price: p.parse().ok()?,
                        quantity: q.parse().ok()?,
                    })
                })
                .collect();
            let no = book
                .no_dollars
                .iter()
                .filter_map(|[p, q]| {
                    Some(source_adapters::Level {
                        price: p.parse().ok()?,
                        quantity: q.parse().ok()?,
                    })
                })
                .collect();
            let _ = self
                .events
                .send(EventEnvelope {
                    source_id: SourceId::new("kalshi.orderbook"),
                    market_generation: generation,
                    source_event_time: None,
                    exchange_time: None,
                    local_receive_monotonic_ns: time_ns(),
                    normalized_monotonic_ns: time_ns(),
                    sequence: SequenceState::Snapshot { sequence: 0 },
                    payload: NormalizedPayload::OrderBookSnapshot {
                        yes_bids: yes,
                        no_bids: no,
                    },
                })
                .await;
        }
    }

    async fn spawn_live_bundle(
        self,
        generation: u64,
        identity: ExactMarketIdentity,
        cancellation: CancellationToken,
        credentials: Option<(String, PathBuf)>,
        request_relay: bool,
    ) {
        // Public REST is the default observation path. No private key is required.
        {
            let rest = self.rest.clone();
            let out = self.events.clone();
            let ticker = identity.ticker.clone();
            let cancel = cancellation.clone();
            tokio::spawn(async move {
                run_public_kalshi_poll(rest, ticker, generation, out, cancel).await;
            });
        }

        if kalshi::websocket_auth_denied() {
            info!("authenticated Kalshi websocket previously unauthorized; public REST only");
        } else if let Some((key_id, path)) = credentials {
            match kalshi::KalshiCredentials::from_file(key_id, path) {
                Ok(creds) => {
                    info!("optional authenticated Kalshi WebSocket enabled as a lower-latency upgrade");
                    let out = self.events.clone();
                    let endpoint = self.config.kalshi.websocket_url.clone();
                    let ticker = identity.ticker.clone();
                    let benchmark = if request_relay {
                        identity.benchmark_id.clone()
                    } else {
                        None
                    };
                    let cancel = cancellation.clone();
                    tokio::spawn(async move {
                        if let Err(error) = kalshi::run_selected_market_stream(
                            creds, endpoint, ticker, benchmark, generation, out, cancel,
                        )
                        .await
                        {
                            warn!(%error, "kalshi selected stream failed");
                        }
                    });
                }
                Err(error) => {
                    warn!(%error, "kalshi credentials could not be loaded; continuing on public REST")
                }
            }
        } else {
            info!("no Kalshi private key; using public REST orderbook and quotes only");
        }

        if matches!(identity.asset, observer_domain::Asset::Hype) {
            let out = self.events.clone();
            let cancel = cancellation.clone();
            tokio::spawn(async move {
                match hyperliquid::resolve_hype_instruments().await {
                    Ok(instruments) => {
                        if let Err(error) =
                            hyperliquid::run_hype_stream(instruments, generation, out, cancel).await
                        {
                            warn!(%error, "hyperliquid stream failed");
                        }
                    }
                    Err(error) => warn!(%error, "hyperliquid metadata unresolved"),
                }
            });
        }

        for binding in resolve_public_bindings(identity.asset) {
            let out = self.events.clone();
            let cancel = cancellation.clone();
            tokio::spawn(async move {
                if let Err(error) = run_venue_stream(binding, generation, out, cancel).await {
                    warn!(%error, "constituent stream failed");
                }
            });
        }
        let _ = cancellation.cancelled().await;
    }

    async fn run_mock(
        self,
        generation: u64,
        identity: ExactMarketIdentity,
        cancellation: CancellationToken,
    ) {
        let mut yes = Decimal::new(42, 2);
        let mut official = identity.opening_reference.unwrap_or(Decimal::new(5623, 2));
        let mut n = 0u64;
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_millis(250)) => {
                    n += 1;
                    let wave = ((n as f64 / 8.0).sin() * 0.015) + ((n as f64 / 21.0).cos() * 0.008);
                    yes = (yes + Decimal::from_f64_retain(wave / 12.0).unwrap_or(Decimal::ZERO)).max(Decimal::new(5, 2)).min(Decimal::new(95, 2));
                    official += Decimal::from_f64_retain(wave * 0.04).unwrap_or(Decimal::ZERO);
                    let no_bid = Decimal::ONE - yes - Decimal::new(1, 2);
                    let _ = self.events.send(EventEnvelope {
                        source_id: SourceId::new("kalshi.orderbook"),
                        market_generation: generation,
                        source_event_time: Some(OffsetDateTime::now_utc()),
                        exchange_time: Some(OffsetDateTime::now_utc()),
                        local_receive_monotonic_ns: time_ns(),
                        normalized_monotonic_ns: time_ns(),
                        sequence: SequenceState::Snapshot { sequence: n },
                        payload: NormalizedPayload::OrderBookSnapshot {
                            yes_bids: vec![source_adapters::Level { price: yes - Decimal::new(1, 2), quantity: Decimal::new(25, 0) }],
                            no_bids: vec![source_adapters::Level { price: no_bid, quantity: Decimal::new(20, 0) }],
                        },
                    }).await;
                    let _ = self.events.send(EventEnvelope {
                        source_id: SourceId::new("kalshi.cfbenchmarks_value"),
                        market_generation: generation,
                        source_event_time: Some(OffsetDateTime::now_utc()),
                        exchange_time: Some(OffsetDateTime::now_utc()),
                        local_receive_monotonic_ns: time_ns(),
                        normalized_monotonic_ns: time_ns(),
                        sequence: SequenceState::Unsequenced,
                        payload: NormalizedPayload::Benchmark {
                            identifier: identity.benchmark_id.clone().unwrap_or_else(|| "HYPEUSD_RTI".into()),
                            value: official,
                            avg_60s: None,
                            final_minute: None,
                            received_at: Some(OffsetDateTime::now_utc()),
                            raw: serde_json::json!({"mock":true}),
                        },
                    }).await;
                    let _ = self.events.send(EventEnvelope {
                        source_id: SourceId::new("hyperliquid.hype"),
                        market_generation: generation,
                        source_event_time: Some(OffsetDateTime::now_utc()),
                        exchange_time: Some(OffsetDateTime::now_utc()),
                        local_receive_monotonic_ns: time_ns(),
                        normalized_monotonic_ns: time_ns(),
                        sequence: SequenceState::Unsequenced,
                        payload: NormalizedPayload::NativePrice {
                            asset: identity.asset,
                            venue: "hyperliquid".into(),
                            instrument: "@107".into(),
                            value: official + Decimal::new(2, 3),
                            kind: source_adapters::NativePriceKind::Spot,
                        },
                    }).await;
                }
            }
        }
    }
}

async fn run_public_kalshi_poll(
    rest: market_registry::KalshiRestClient,
    ticker: String,
    generation: u64,
    out: mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: CancellationToken,
) {
    let mut seq = 0u64;
    let mut seen_trade_ids = BTreeSet::new();
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_millis(500)) => {
                seq += 1;
                if let Ok(book) = rest.get_orderbook_snapshot(&ticker).await {
                    let yes = book.yes_dollars.iter().filter_map(|[p, q]| {
                        Some(source_adapters::Level { price: p.parse().ok()?, quantity: q.parse().ok()? })
                    }).collect();
                    let no = book.no_dollars.iter().filter_map(|[p, q]| {
                        Some(source_adapters::Level { price: p.parse().ok()?, quantity: q.parse().ok()? })
                    }).collect();
                    let _ = out.send(EventEnvelope {
                        source_id: SourceId::new("kalshi.orderbook"),
                        market_generation: generation,
                        source_event_time: None,
                        exchange_time: None,
                        local_receive_monotonic_ns: time_ns(),
                        normalized_monotonic_ns: time_ns(),
                        sequence: SequenceState::Snapshot { sequence: seq },
                        payload: NormalizedPayload::OrderBookSnapshot { yes_bids: yes, no_bids: no },
                    }).await;
                }
                if let Ok(quote) = rest.get_market_quote(&ticker).await {
                    let _ = out.send(EventEnvelope {
                        source_id: SourceId::new("kalshi.ticker"),
                        market_generation: generation,
                        source_event_time: None,
                        exchange_time: None,
                        local_receive_monotonic_ns: time_ns(),
                        normalized_monotonic_ns: time_ns(),
                        sequence: SequenceState::Unsequenced,
                        payload: NormalizedPayload::Ticker {
                            yes_bid: quote.yes_bid,
                            yes_ask: quote.yes_ask,
                            last_price: quote.last,
                            volume: None,
                            open_interest: None,
                        },
                    }).await;
                }
                if seq.is_multiple_of(4) {
                    if let Ok(trades) = rest.get_trades(&ticker, 8).await {
                        for trade in trades {
                            let trade_id = trade.trade_id.clone().unwrap_or_default();
                            if !trade_id.is_empty() && !seen_trade_ids.insert(trade_id.clone()) {
                                continue;
                            }
                            let trade_time = trade.created_time.as_deref().and_then(|raw| {
                                OffsetDateTime::parse(raw, &Rfc3339).ok()
                            });
                            let yes = trade.yes_price_dollars.as_deref().and_then(|p| p.parse().ok());
                            let no = trade.no_price_dollars.as_deref().and_then(|p| p.parse().ok());
                            let Some(yes_price) = yes else { continue; };
                            let no_price = no.unwrap_or(Decimal::ONE - yes_price);
                            let _ = out.send(EventEnvelope {
                                source_id: SourceId::new("kalshi.trade"),
                                market_generation: generation,
                                source_event_time: trade_time,
                                exchange_time: trade_time,
                                local_receive_monotonic_ns: time_ns(),
                                normalized_monotonic_ns: time_ns(),
                                sequence: SequenceState::Unsequenced,
                                payload: NormalizedPayload::Trade {
                                    id: trade_id,
                                    yes_price,
                                    no_price,
                                    quantity: trade.count_fp.as_deref().and_then(|q| q.parse().ok()).unwrap_or(Decimal::ONE),
                                    taker_side: match trade.taker_side.as_deref() {
                                        Some("yes") => Some(observer_domain::OutcomeSide::Yes),
                                        Some("no") => Some(observer_domain::OutcomeSide::No),
                                        _ => None,
                                    },
                                },
                            }).await;
                        }
                    }
                }
            }
        }
    }
}

fn spawn_named(future: impl std::future::Future<Output = ()> + Send + 'static) -> JoinHandle<()> {
    tokio::spawn(future)
}

fn choose_preferred_ticker(
    markets: &[observer_domain::ExactMarketIdentity],
    now: OffsetDateTime,
    current: Option<&observer_domain::ExactMarketIdentity>,
) -> Option<String> {
    let live: Vec<&observer_domain::ExactMarketIdentity> = markets
        .iter()
        .filter(|market| {
            matches!(
                market.status,
                observer_domain::MarketStatus::Open | observer_domain::MarketStatus::Unknown
            ) && market.close_time > now
        })
        .collect();
    if let Some(current) = current {
        if let Some(same) = live
            .iter()
            .copied()
            .filter(|market| {
                market.series_ticker == current.series_ticker || market.asset == current.asset
            })
            .min_by_key(|market| market.close_time)
        {
            return Some(same.ticker.clone());
        }
        return None;
    }
    live.into_iter()
        .min_by_key(|market| market.close_time)
        .map(|market| market.ticker.clone())
}

fn time_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg_attr(not(test), allow(dead_code))]
fn merge_opening_reference(
    mut identity: ExactMarketIdentity,
    cached: Option<&ExactMarketIdentity>,
) -> ExactMarketIdentity {
    if identity.opening_reference.is_none() {
        identity.opening_reference = cached.and_then(|market| market.opening_reference);
    }
    identity
}

fn mock_markets() -> Vec<ExactMarketIdentity> {
    let close = OffsetDateTime::now_utc() + time::Duration::minutes(8);
    ["KXHYPE15M-MOCK-45", "KXBTC15M-MOCK-45", "KXSOL15M-MOCK-45"]
        .into_iter()
        .map(|ticker| {
            let mut identity = crate::snapshot::empty_identity(ticker);
            identity.close_time = close;
            identity.status = observer_domain::MarketStatus::Open;
            identity.opening_reference = Some(Decimal::new(562334, 4));
            identity.title = format!("{} fifteen-minute mock", identity.asset.symbol());
            identity
        })
        .collect()
}

pub fn unused_placeholder(market: &ExactMarketIdentity) -> AdvisorySnapshot {
    placeholder_advisory(market)
}

pub fn replay_actions_from_path(
    path: &std::path::Path,
) -> Result<Vec<observer_domain::AdvisoryAction>> {
    let raw = std::fs::read_to_string(path)?;
    let rows: Vec<RecordingEnvelope> = raw
        .lines()
        .filter(|line| !line.trim().is_empty())
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    replay_actions(&rows)
}

pub fn replay_actions(rows: &[RecordingEnvelope]) -> Result<Vec<observer_domain::AdvisoryAction>> {
    let meta = rows.iter().find_map(|row| match &row.payload {
        RecordingPayload::SessionMeta {
            identity,
            evaluation_quantity,
        } => Some((identity.clone(), evaluation_quantity.clone())),
        _ => None,
    });
    let (identity, quantity) = meta.ok_or_else(|| {
        anyhow::anyhow!("recording missing session_meta; cannot replay through the live reducer")
    })?;
    let quantity = quantity.parse().unwrap_or(Decimal::TEN);
    let generation = rows.first().map(|r| r.generation).unwrap_or(1);
    let mut pipeline = SessionPipeline::new(
        generation,
        identity,
        quantity,
        SignalThresholds::default(),
        &[750, 3000, 15000, 60000],
        &[0.35, 0.15, 0.06, 0.02],
    );
    let mut actions = Vec::new();
    for row in rows {
        let RecordingPayload::Event { payload } = &row.payload else {
            continue;
        };
        let event = EventEnvelope {
            source_id: SourceId::new(row.source_id.clone()),
            market_generation: generation,
            source_event_time: row
                .source_event_time
                .as_deref()
                .and_then(|raw| OffsetDateTime::parse(raw, &Rfc3339).ok()),
            exchange_time: row
                .exchange_time
                .as_deref()
                .and_then(|raw| OffsetDateTime::parse(raw, &Rfc3339).ok()),
            local_receive_monotonic_ns: row.receipt_time_ns,
            normalized_monotonic_ns: row.receipt_time_ns,
            sequence: row.sequence.clone(),
            payload: payload.clone(),
        };
        let wall = OffsetDateTime::from_unix_timestamp_nanos(row.receipt_time_ns as i128)
            .unwrap_or(OffsetDateTime::now_utc());
        if let Some(applied) = pipeline.apply(event, wall) {
            if actions.last() != Some(&applied.snapshot.advisory.action) {
                actions.push(applied.snapshot.advisory.action);
            }
        }
    }
    Ok(actions)
}

#[cfg(test)]
mod prefer_tests {
    use super::*;
    use observer_domain::{Asset, MarketStatus};

    fn market(ticker: &str, asset: Asset, close: OffsetDateTime) -> ExactMarketIdentity {
        let mut identity = crate::snapshot::empty_identity(ticker);
        identity.asset = asset;
        identity.series_ticker = ticker.split('-').next().unwrap_or(ticker).into();
        identity.close_time = close;
        identity.status = MarketStatus::Open;
        identity
    }

    #[test]
    fn roll_prefers_same_series_over_soonest_other_asset() {
        let now = OffsetDateTime::now_utc();
        let hype_closed = market(
            "KXHYPE15M-OLD",
            Asset::Hype,
            now - time::Duration::seconds(1),
        );
        let eth_next = market(
            "KXETH15M-NEXT",
            Asset::Ether,
            now + time::Duration::minutes(14),
        );
        let hype_next = market(
            "KXHYPE15M-NEXT",
            Asset::Hype,
            now + time::Duration::minutes(14),
        );
        let bnb_next = market(
            "KXBNB15M-NEXT",
            Asset::Bnb,
            now + time::Duration::minutes(14),
        );
        let picked = choose_preferred_ticker(
            &[hype_closed.clone(), eth_next, hype_next, bnb_next],
            now,
            Some(&hype_closed),
        );
        assert_eq!(picked.as_deref(), Some("KXHYPE15M-NEXT"));
    }

    #[test]
    fn first_select_picks_soonest_closing_live_market() {
        let now = OffsetDateTime::now_utc();
        let later = market(
            "KXETH15M-LATER",
            Asset::Ether,
            now + time::Duration::minutes(14),
        );
        let sooner = market(
            "KXBTC15M-SOON",
            Asset::Bitcoin,
            now + time::Duration::minutes(4),
        );
        let picked = choose_preferred_ticker(&[later, sooner], now, None);
        assert_eq!(picked.as_deref(), Some("KXBTC15M-SOON"));
    }

    #[test]
    fn selection_keeps_discovered_opening_reference_when_exact_response_lags() {
        let now = OffsetDateTime::now_utc();
        let mut cached = market(
            "KXHYPE15M-CURRENT",
            Asset::Hype,
            now + time::Duration::minutes(10),
        );
        cached.opening_reference = Some(Decimal::new(567_318, 4));
        let exact = market(
            "KXHYPE15M-CURRENT",
            Asset::Hype,
            now + time::Duration::minutes(10),
        );
        let merged = merge_opening_reference(exact, Some(&cached));
        assert_eq!(merged.opening_reference, cached.opening_reference);
    }

    #[test]
    fn roll_waits_for_same_asset_instead_of_switching_operator_context() {
        let now = OffsetDateTime::now_utc();
        let hype_closed = market(
            "KXHYPE15M-OLD",
            Asset::Hype,
            now - time::Duration::seconds(1),
        );
        let sol_next = market(
            "KXSOL15M-NEXT",
            Asset::Solana,
            now + time::Duration::minutes(15),
        );
        assert_eq!(
            choose_preferred_ticker(&[hype_closed.clone(), sol_next], now, Some(&hype_closed)),
            None
        );
    }
}
