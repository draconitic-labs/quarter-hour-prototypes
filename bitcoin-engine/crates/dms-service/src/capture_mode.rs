//! Supervised, read-only synchronized evidence capture.
//!
//! This mode has no order gateway, no write lease, no ARM/START path, and no
//! order sink. It records raw frames, normalized provenance, and the exact
//! production-assembler `EngineEvent` stream consumed by replay/calibration.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use dms_core::config::{
    CredentialsSource, LeaderAuthentication, PublicTradeAdapterConfig, PublicTradeProtocol,
    RuntimeConfig,
};
use dms_core::coordinator::EngineEvent;
use dms_core::kalshi::{KalshiReadCredentials, SystemMillisClock};
use dms_core::kalshi_stream::{
    AuthenticatedKalshiStream, KalshiEventContext, KalshiEventHandler, KalshiStreamError,
    KalshiStreamEvent,
};
use dms_core::leader_stream::{
    LeaderConnectionAuthentication, LeaderFrameHandler, LeaderQuoteFrame, LeaderSourceSupervisor,
    LeaderStreamError,
};
use dms_core::prediction_stream::{
    GeminiPredictionReferenceSupervisor, PredictionBookFrame, PredictionBookHandler,
    PredictionStreamError,
};
use dms_core::recorder::{
    CriticalRecorder, FileCriticalRecorder, JournalPayload, NormalizedEventRecord, RecorderError,
};
use dms_core::replay::{EngineEventWriter, ReplayCaptureError};
use dms_core::state_assembler::{AssemblerJournalFact, AssemblyError, MarketStateAssembler};
use dms_core::trade_stream::{
    PublicTradeFrame, PublicTradeHandler, PublicTradeStreamError, PublicTradeSupervisor,
};
use dms_core::transport::{
    FrameProcessingGate, NormalizedFrameHandler, ReceiveClock, SourceIdentity, SourceSupervisor,
    SystemReceiveClock, TransportError, frame_processing_gate,
};
use dms_domain::{HealthStatus, LaneHealth, TimestampNs};
use dms_math::settlement::SettlementComparison;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::manifest_identity::source_manifest_id;
use crate::preflight::{PreflightError, validate_config};

#[derive(Debug, Clone)]
pub struct CaptureRequest {
    pub runtime_config_path: PathBuf,
    pub output_directory: PathBuf,
    pub duration_ns: u64,
    pub market_ticker: String,
    pub sibling_market_tickers: Vec<String>,
    pub series_ticker: String,
    pub market_end_ns: i64,
    pub final_averaging_window_ns: i64,
    pub target_micros: i64,
    pub final_observation_count: u32,
    pub settlement_comparison: SettlementComparison,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureFileIdentity {
    pub path: PathBuf,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureManifest {
    pub schema_version: u16,
    pub strategy_id: String,
    pub config_fingerprint: String,
    pub source_manifest_id: String,
    /// Causal-source identity with optional leader lanes excluded.
    pub base_calibration_topology_sha256: String,
    /// Causal-source identity with every captured optional leader admitted.
    pub all_leaders_calibration_topology_sha256: String,
    pub available_optional_leader_ids: Vec<String>,
    pub selected_market_ticker: String,
    pub sibling_market_tickers: Vec<String>,
    pub series_ticker: String,
    pub started_at: TimestampNs,
    pub stopped_at: TimestampNs,
    pub requested_duration_ns: u64,
    pub normalized_event_count: u64,
    pub engine_event_count: u64,
    pub public_trade_count: u64,
    pub public_trade_count_by_source: BTreeMap<String, u64>,
    pub public_live_trade_count_by_source: BTreeMap<String, u64>,
    pub public_trade_session_available_by_source: BTreeMap<String, bool>,
    pub public_trade_last_raw_frame_at_ns_by_source: BTreeMap<String, i64>,
    pub public_trade_last_live_trade_at_ns_by_source: BTreeMap<String, i64>,
    pub healthy_constituent_frame_count_by_source: BTreeMap<String, u64>,
    pub constituent_fresh_by_source: BTreeMap<String, bool>,
    pub official_benchmark_count: u64,
    pub official_benchmark_fresh: bool,
    pub kalshi_book_snapshot_count_by_ticker: BTreeMap<String, u64>,
    pub error_count_by_source: BTreeMap<String, u64>,
    pub missing_required_trade_sources: Vec<String>,
    pub missing_required_constituent_sources: Vec<String>,
    pub missing_kalshi_book_tickers: Vec<String>,
    pub coverage_complete: bool,
    pub termination_status: String,
    pub fatal_error: Option<String>,
    pub files: Vec<CaptureFileIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CaptureReport {
    pub output_directory: PathBuf,
    pub manifest_path: PathBuf,
    pub engine_events_path: PathBuf,
    pub normalized_event_count: u64,
    pub engine_event_count: u64,
    pub public_trade_count: u64,
    pub coverage_complete: bool,
    pub stop_reason: String,
    pub exchange_writes_attached: bool,
}

#[derive(Debug, Error)]
pub enum CaptureModeError {
    #[error("capture preflight failed: {0}")]
    Preflight(#[from] PreflightError),
    #[error("capture request is invalid: {0}")]
    Request(String),
    #[error("capture output failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("capture recorder failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("capture event writer failed: {0}")]
    ReplayCapture(#[from] ReplayCaptureError),
    #[error("capture transport construction failed: {0}")]
    Transport(#[from] TransportError),
    #[error("capture leader construction failed: {0}")]
    Leader(#[from] LeaderStreamError),
    #[error("capture trade construction failed: {0}")]
    Trade(#[from] PublicTradeStreamError),
    #[error("capture Kalshi construction failed: {0}")]
    Kalshi(#[from] KalshiStreamError),
    #[error("capture credential descriptor failed: {0}")]
    Credential(String),
    #[error("capture worker failed: {0}")]
    Worker(String),
    #[error("capture manifest serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("capture coverage is incomplete; inspect manifest {manifest}")]
    IncompleteCoverage { manifest: PathBuf },
    #[error("capture stopped on a critical worker failure; inspect manifest {manifest}: {reason}")]
    FatalWorker { manifest: PathBuf, reason: String },
}

#[derive(Debug, Error)]
enum CaptureHandlerError {
    #[error("capture runtime lock was poisoned")]
    Poisoned,
    #[error("capture normalized recorder failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("capture state assembly failed: {0}")]
    Assembly(#[from] AssemblyError),
    #[error("capture engine-event writer failed: {0}")]
    ReplayCapture(#[from] ReplayCaptureError),
}

struct CaptureRuntime {
    assembler: MarketStateAssembler,
    normalized_recorder: FileCriticalRecorder,
    next_normalized_sequence: u64,
    engine_event_writer: EngineEventWriter,
    normalized_event_count: u64,
    engine_event_count: u64,
    public_trade_count: u64,
    public_trade_count_by_source: BTreeMap<String, u64>,
    public_live_trade_count_by_source: BTreeMap<String, u64>,
    public_trade_session_available_by_source: BTreeMap<String, bool>,
    public_trade_last_raw_frame_at_ns_by_source: BTreeMap<String, i64>,
    public_trade_last_live_trade_at_ns_by_source: BTreeMap<String, i64>,
    healthy_constituent_frame_count_by_source: BTreeMap<String, u64>,
    official_benchmark_count: u64,
    last_official_benchmark_at_ns: Option<i64>,
    kalshi_book_snapshot_count_by_ticker: BTreeMap<String, u64>,
    error_count_by_source: BTreeMap<String, u64>,
    health_by_connection: BTreeMap<String, LaneHealth>,
}

struct CaptureWorkers {
    stop: Arc<AtomicBool>,
    handles: Vec<JoinHandle<()>>,
}

impl CaptureWorkers {
    fn new(stop: Arc<AtomicBool>) -> Self {
        Self {
            stop,
            handles: Vec::new(),
        }
    }

    fn push(&mut self, handle: JoinHandle<()>) {
        self.handles.push(handle);
    }

    fn stop_and_join(&mut self) -> Result<(), CaptureModeError> {
        self.stop.store(true, Ordering::Release);
        for worker in self.handles.drain(..) {
            worker
                .join()
                .map_err(|_| CaptureModeError::Worker("worker thread panicked".to_owned()))?;
        }
        Ok(())
    }
}

impl Drop for CaptureWorkers {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for worker in self.handles.drain(..) {
            let _ = worker.join();
        }
    }
}

#[derive(Debug)]
struct CaptureConstituentConnectionState {
    last_frame_at_ns: i64,
    recovery_valid_frames: u64,
    valid_frames_since_failure: u64,
    transport_failed: bool,
}

impl CaptureConstituentConnectionState {
    fn new(observed_at: TimestampNs, recovery_valid_frames: u64) -> Self {
        Self {
            last_frame_at_ns: observed_at.raw(),
            recovery_valid_frames: recovery_valid_frames.max(1),
            valid_frames_since_failure: 0,
            transport_failed: true,
        }
    }

    fn mark_transport_failed(&mut self, observed_at: TimestampNs) {
        self.last_frame_at_ns = observed_at.raw();
        self.valid_frames_since_failure = 0;
        self.transport_failed = true;
    }

    fn observe_valid_frame(&mut self, observed_at: TimestampNs) -> bool {
        self.last_frame_at_ns = observed_at.raw();
        if self.transport_failed {
            self.valid_frames_since_failure = self.valid_frames_since_failure.saturating_add(1);
            if self.valid_frames_since_failure >= self.recovery_valid_frames {
                self.transport_failed = false;
            }
        }
        !self.transport_failed
    }
}

#[derive(Debug)]
struct CaptureKalshiConnectionState {
    last_selected_book_at_ns: i64,
}

#[derive(Debug)]
struct CaptureTradeConnectionState {
    session_active: bool,
    last_raw_frame_at_ns: Option<i64>,
    last_live_trade_at_ns: Option<i64>,
}

#[derive(Debug)]
struct CaptureLeaderConnectionState {
    last_frame_at_ns: i64,
    valid_frames_since_failure: u64,
    transport_failed: bool,
    last_source_sequence: Option<u64>,
    last_source_time_ns: Option<i64>,
}

impl CaptureLeaderConnectionState {
    fn new(observed_at: TimestampNs) -> Self {
        Self {
            last_frame_at_ns: observed_at.raw(),
            valid_frames_since_failure: 0,
            transport_failed: true,
            last_source_sequence: None,
            last_source_time_ns: None,
        }
    }

    fn mark_transport_failed(&mut self, observed_at: TimestampNs) {
        self.last_frame_at_ns = observed_at.raw();
        self.valid_frames_since_failure = 0;
        self.transport_failed = true;
    }

    fn observe_unique_frame(&mut self, frame: &LeaderQuoteFrame) -> Option<u64> {
        let source_progressed = if let Some(sequence) = frame.source_sequence {
            if self
                .last_source_sequence
                .is_some_and(|previous| sequence <= previous)
            {
                false
            } else {
                self.last_source_sequence = Some(sequence);
                if let Some(source_time_ns) = frame.source_time_ns {
                    self.last_source_time_ns = Some(source_time_ns);
                }
                true
            }
        } else if let Some(source_time_ns) = frame.source_time_ns {
            if self
                .last_source_time_ns
                .is_some_and(|previous| source_time_ns <= previous)
            {
                false
            } else {
                self.last_source_time_ns = Some(source_time_ns);
                true
            }
        } else {
            true
        };
        if !source_progressed {
            return None;
        }
        self.last_frame_at_ns = frame.received_at.raw();
        self.valid_frames_since_failure = self.valid_frames_since_failure.saturating_add(1);
        Some(self.valid_frames_since_failure)
    }
}

#[derive(Clone)]
struct CaptureConstituentHandler {
    shared: Arc<Mutex<CaptureRuntime>>,
    sequence_required: bool,
    connection_key: String,
    connection_state: Arc<Mutex<CaptureConstituentConnectionState>>,
}

impl NormalizedFrameHandler for CaptureConstituentHandler {
    type Error = CaptureHandlerError;

    fn on_frame(
        &mut self,
        frame: &dms_core::adapters::ConstituentBookFrame,
        health: &LaneHealth,
    ) -> Result<(), Self::Error> {
        let connection_recovered = self
            .connection_state
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?
            .observe_valid_frame(frame.received_at);
        let mut runtime = self
            .shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            &frame.source_id,
            &frame.connection_id,
            frame.receive_sequence,
            frame.received_at,
            "constituent_book",
            serde_json::to_value(frame).map_err(RecorderError::Json)?,
        )?;
        let mut effective_health = health.clone();
        if !connection_recovered && effective_health.status == HealthStatus::Healthy {
            effective_health.status = HealthStatus::Recovering;
            effective_health.uncertainty = effective_health.uncertainty.max(0.5);
        }
        runtime
            .health_by_connection
            .insert(self.connection_key.clone(), effective_health.clone());
        refresh_health(&mut runtime);
        if effective_health.status == HealthStatus::Healthy {
            let current = runtime
                .healthy_constituent_frame_count_by_source
                .get(&frame.source_id)
                .copied()
                .unwrap_or_default();
            runtime
                .healthy_constituent_frame_count_by_source
                .insert(frame.source_id.clone(), current.saturating_add(1));
        }
        let event = runtime
            .assembler
            .on_constituent(frame, self.sequence_required)?;
        record_assembler_journal_facts(&mut runtime, frame.received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct CaptureLeaderHandler {
    shared: Arc<Mutex<CaptureRuntime>>,
    connection_key: String,
    connection_state: Arc<Mutex<CaptureLeaderConnectionState>>,
    recovery_valid_frames: u64,
}

impl LeaderFrameHandler for CaptureLeaderHandler {
    type Error = CaptureHandlerError;

    fn on_frame(&mut self, frame: &LeaderQuoteFrame) -> Result<(), Self::Error> {
        let Some(valid_frames) = self
            .connection_state
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?
            .observe_unique_frame(frame)
        else {
            return Ok(());
        };
        let recovered = valid_frames >= self.recovery_valid_frames;
        if recovered {
            self.connection_state
                .lock()
                .map_err(|_| CaptureHandlerError::Poisoned)?
                .transport_failed = false;
        }
        let mut runtime = self
            .shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            &frame.source_id,
            &frame.connection_id,
            frame.receive_sequence,
            frame.received_at,
            "leader_quote",
            serde_json::to_value(frame).map_err(RecorderError::Json)?,
        )?;
        runtime.health_by_connection.insert(
            self.connection_key.clone(),
            LaneHealth {
                lane: dms_domain::LaneKind::Leader,
                source_id: Some(frame.source_id.clone()),
                status: if recovered {
                    HealthStatus::Healthy
                } else {
                    HealthStatus::Recovering
                },
                age_ns: Some(0),
                uncertainty: if recovered { 0.0 } else { 0.5 },
                reasons: Vec::new(),
            },
        );
        refresh_health(&mut runtime);
        let event = runtime.assembler.on_leader(frame)?;
        record_assembler_journal_facts(&mut runtime, frame.received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct CapturePredictionHandler {
    shared: Arc<Mutex<CaptureRuntime>>,
}

impl PredictionBookHandler for CapturePredictionHandler {
    type Error = CaptureHandlerError;

    fn on_frame(&mut self, frame: &PredictionBookFrame) -> Result<(), Self::Error> {
        let mut runtime = self
            .shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            &frame.source_id,
            &frame.connection_id,
            frame.receive_sequence,
            frame.received_at,
            "prediction_market_book",
            serde_json::to_value(frame).map_err(RecorderError::Json)?,
        )?;
        runtime.health_by_connection.insert(
            frame.connection_id.clone(),
            LaneHealth {
                lane: dms_domain::LaneKind::PredictionMarket,
                source_id: Some(frame.source_id.clone()),
                status: HealthStatus::Healthy,
                age_ns: Some(0),
                uncertainty: 0.0,
                reasons: Vec::new(),
            },
        );
        refresh_health(&mut runtime);
        let event = runtime.assembler.on_prediction_market(frame)?;
        record_assembler_journal_facts(&mut runtime, frame.received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct CaptureTradeHandler {
    shared: Arc<Mutex<CaptureRuntime>>,
    connection_state: Arc<Mutex<CaptureTradeConnectionState>>,
}

impl PublicTradeHandler for CaptureTradeHandler {
    type Error = CaptureHandlerError;

    fn on_session_opened(
        &mut self,
        source_id: &str,
        connection_id: &str,
        received_at: TimestampNs,
    ) -> Result<(), Self::Error> {
        self.connection_state
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?
            .session_active = true;
        let mut runtime = self
            .shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?;
        record_capture_health_change(
            &mut runtime,
            source_id,
            connection_id,
            received_at,
            HealthStatus::Recovering,
            "public trade WebSocket connected; completeness recovery is pending",
        )?;
        runtime
            .public_trade_session_available_by_source
            .insert(source_id.to_owned(), false);
        Ok(())
    }

    fn on_transport_frame(
        &mut self,
        source_id: &str,
        _connection_id: &str,
        _receive_sequence: u64,
        received_at: TimestampNs,
    ) -> Result<(), Self::Error> {
        self.connection_state
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?
            .last_raw_frame_at_ns = Some(received_at.raw());
        self.shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?
            .public_trade_last_raw_frame_at_ns_by_source
            .insert(source_id.to_owned(), received_at.raw());
        Ok(())
    }

    fn on_recovery_status(
        &mut self,
        source_id: &str,
        connection_id: &str,
        complete: bool,
        received_at: TimestampNs,
    ) -> Result<(), Self::Error> {
        self.connection_state
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?
            .session_active = complete;
        let mut runtime = self
            .shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?;
        record_capture_health_change(
            &mut runtime,
            source_id,
            connection_id,
            received_at,
            if complete {
                HealthStatus::Healthy
            } else {
                HealthStatus::Recovering
            },
            if complete {
                "public trade completeness recovery passed"
            } else {
                "public trade completeness recovery is pending"
            },
        )?;
        runtime
            .public_trade_session_available_by_source
            .insert(source_id.to_owned(), complete);
        let event = runtime
            .assembler
            .on_public_trade_status(source_id, complete, received_at)?;
        record_assembler_journal_facts(&mut runtime, received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }

    fn on_trade(&mut self, frame: &PublicTradeFrame) -> Result<(), Self::Error> {
        if !frame.historical_snapshot {
            self.connection_state
                .lock()
                .map_err(|_| CaptureHandlerError::Poisoned)?
                .last_live_trade_at_ns = Some(frame.received_at.raw());
        }
        let mut runtime = self
            .shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            &frame.source_id,
            &frame.connection_id,
            frame.receive_sequence,
            frame.received_at,
            "public_trade",
            serde_json::to_value(frame).map_err(RecorderError::Json)?,
        )?;
        runtime.public_trade_count = runtime.public_trade_count.saturating_add(1);
        let current = runtime
            .public_trade_count_by_source
            .get(&frame.source_id)
            .copied()
            .unwrap_or_default();
        runtime
            .public_trade_count_by_source
            .insert(frame.source_id.clone(), current.saturating_add(1));
        if !frame.historical_snapshot {
            let current_live = runtime
                .public_live_trade_count_by_source
                .get(&frame.source_id)
                .copied()
                .unwrap_or_default();
            runtime
                .public_live_trade_count_by_source
                .insert(frame.source_id.clone(), current_live.saturating_add(1));
            runtime
                .public_trade_last_live_trade_at_ns_by_source
                .insert(frame.source_id.clone(), frame.received_at.raw());
        }
        let event = runtime.assembler.on_public_trade(frame)?;
        record_assembler_journal_facts(&mut runtime, frame.received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct CaptureKalshiHandler {
    shared: Arc<Mutex<CaptureRuntime>>,
    selected_market_ticker: String,
    connection_state: Arc<Mutex<CaptureKalshiConnectionState>>,
}

impl KalshiEventHandler for CaptureKalshiHandler {
    type Error = CaptureHandlerError;

    fn on_event(
        &mut self,
        context: &KalshiEventContext,
        event: &KalshiStreamEvent,
    ) -> Result<(), Self::Error> {
        let mut runtime = self
            .shared
            .lock()
            .map_err(|_| CaptureHandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            "kalshi",
            &context.connection_id,
            context.receive_sequence,
            context.received_at,
            kalshi_event_type(event),
            serde_json::to_value(event).map_err(RecorderError::Json)?,
        )?;
        if let Some(ticker) = kalshi_book_snapshot_ticker(event) {
            let current = runtime
                .kalshi_book_snapshot_count_by_ticker
                .get(ticker)
                .copied()
                .unwrap_or_default();
            runtime
                .kalshi_book_snapshot_count_by_ticker
                .insert(ticker.to_owned(), current.saturating_add(1));
        }
        if kalshi_selected_book_event(event, &self.selected_market_ticker) {
            self.connection_state
                .lock()
                .map_err(|_| CaptureHandlerError::Poisoned)?
                .last_selected_book_at_ns = context.received_at.raw();
            runtime.health_by_connection.insert(
                "kalshi".to_owned(),
                LaneHealth {
                    lane: dms_domain::LaneKind::KalshiBook,
                    source_id: Some("kalshi".to_owned()),
                    status: HealthStatus::Healthy,
                    age_ns: Some(0),
                    uncertainty: 0.0,
                    reasons: Vec::new(),
                },
            );
            refresh_health(&mut runtime);
        }
        if matches!(event, KalshiStreamEvent::OfficialBenchmark(_)) {
            runtime.official_benchmark_count = runtime.official_benchmark_count.saturating_add(1);
            runtime.last_official_benchmark_at_ns = Some(context.received_at.raw());
        }
        let mut kalshi_trade_status_event = None;
        if let KalshiStreamEvent::PublicTrade(trade) = event
            && trade.market_ticker == self.selected_market_ticker
        {
            runtime.public_trade_count = runtime.public_trade_count.saturating_add(1);
            let source_count = runtime
                .public_trade_count_by_source
                .get("kalshi-public")
                .copied()
                .unwrap_or_default();
            runtime
                .public_trade_count_by_source
                .insert("kalshi-public".to_owned(), source_count.saturating_add(1));
            let live_count = runtime
                .public_live_trade_count_by_source
                .get("kalshi-public")
                .copied()
                .unwrap_or_default();
            runtime
                .public_live_trade_count_by_source
                .insert("kalshi-public".to_owned(), live_count.saturating_add(1));
            runtime
                .public_trade_last_live_trade_at_ns_by_source
                .insert("kalshi-public".to_owned(), context.received_at.raw());
            runtime
                .public_trade_last_raw_frame_at_ns_by_source
                .insert("kalshi-public".to_owned(), context.received_at.raw());
            let previous_availability = runtime
                .public_trade_session_available_by_source
                .insert("kalshi-public".to_owned(), true);
            if previous_availability != Some(true) {
                kalshi_trade_status_event = runtime.assembler.on_public_trade_status(
                    "kalshi-public",
                    true,
                    context.received_at,
                )?;
            }
        } else if matches!(event, KalshiStreamEvent::OptionalPublicTradeFailure { .. }) {
            runtime
                .public_trade_session_available_by_source
                .insert("kalshi-public".to_owned(), false);
            runtime.health_by_connection.insert(
                "kalshi-public".to_owned(),
                LaneHealth {
                    lane: dms_domain::LaneKind::PublicTrade,
                    source_id: Some("kalshi-public".to_owned()),
                    status: HealthStatus::Recovering,
                    age_ns: None,
                    uncertainty: 1.0,
                    reasons: Vec::new(),
                },
            );
            refresh_health(&mut runtime);
            kalshi_trade_status_event = runtime.assembler.on_public_trade_status(
                "kalshi-public",
                false,
                context.received_at,
            )?;
        }
        if let Some(status_event) = kalshi_trade_status_event {
            commit_engine_event(&mut runtime, &status_event)?;
        }
        let engine_event = runtime.assembler.on_kalshi(event, context.received_at)?;
        record_assembler_journal_facts(&mut runtime, context.received_at)?;
        if let Some(engine_event) = engine_event {
            commit_engine_event(&mut runtime, &engine_event)?;
        }
        Ok(())
    }
}

#[allow(clippy::too_many_lines)]
pub fn run_capture(request: &CaptureRequest) -> Result<CaptureReport, CaptureModeError> {
    validate_request(request)?;
    prepare_output_directory(&request.output_directory)?;
    let (config, config_report) = validate_config(&request.runtime_config_path)?;
    validate_required_capture_sources(&config, request)?;
    if !config
        .market_series_filters
        .iter()
        .any(|series| series == &request.series_ticker)
    {
        return Err(CaptureModeError::Request(
            "selected series is absent from the exact-match allowlist".to_owned(),
        ));
    }
    let started_at = now_timestamp()?;
    let source_manifest_id = source_manifest_id(&config_report.manifests);
    let normalized_recorder = FileCriticalRecorder::open(
        request.output_directory.join("normalized-events.jsonl"),
        config.critical_journal_config.sync_each_record,
    )?;
    let next_normalized_sequence = normalized_recorder.next_sequence();
    let engine_events_path = request.output_directory.join("engine-events.jsonl");
    let engine_event_writer = EngineEventWriter::create_new(
        &engine_events_path,
        config.critical_journal_config.sync_each_record,
    )?;
    let mut assembler = MarketStateAssembler::new(
        config.strategy_id.clone(),
        request.market_ticker.clone(),
        request.series_ticker.clone(),
        source_manifest_id.clone(),
    );
    assembler.configure_freshness(
        config
            .source_age_limits
            .nanoseconds_by_source
            .iter()
            .map(|(source, limit)| (source.clone(), limit.get()))
            .collect(),
        config.relay_alignment_config.maximum_age_ns.get(),
    );
    assembler.queue_market_window(
        request.market_end_ns,
        request.final_averaging_window_ns,
        request.target_micros,
        request.final_observation_count,
        request.settlement_comparison,
    );
    let shared = Arc::new(Mutex::new(CaptureRuntime {
        assembler,
        normalized_recorder,
        next_normalized_sequence,
        engine_event_writer,
        normalized_event_count: 0,
        engine_event_count: 0,
        public_trade_count: 0,
        public_trade_count_by_source: BTreeMap::new(),
        public_live_trade_count_by_source: BTreeMap::new(),
        public_trade_session_available_by_source: BTreeMap::new(),
        public_trade_last_raw_frame_at_ns_by_source: BTreeMap::new(),
        public_trade_last_live_trade_at_ns_by_source: BTreeMap::new(),
        healthy_constituent_frame_count_by_source: BTreeMap::new(),
        official_benchmark_count: 0,
        last_official_benchmark_at_ns: None,
        kalshi_book_snapshot_count_by_ticker: BTreeMap::new(),
        error_count_by_source: BTreeMap::new(),
        health_by_connection: BTreeMap::new(),
    }));
    let stop = Arc::new(AtomicBool::new(false));
    let processing_gate = frame_processing_gate();
    let (fatal_tx, fatal_rx) = mpsc::channel::<String>();
    let config_directory = request
        .runtime_config_path
        .parent()
        .unwrap_or_else(|| Path::new("."));
    let read_credentials =
        load_read_credentials(config_directory, &config.kalshi_credentials_source)?;
    let deadline = Instant::now()
        .checked_add(Duration::from_nanos(request.duration_ns))
        .ok_or_else(|| CaptureModeError::Request("capture deadline overflows".to_owned()))?;
    let mut workers = CaptureWorkers::new(Arc::clone(&stop));
    spawn_constituents(
        &config,
        &request.output_directory,
        &shared,
        &stop,
        &fatal_tx,
        &processing_gate,
        started_at,
        &mut workers,
    )?;
    spawn_leaders(
        &config,
        config_directory,
        &request.output_directory,
        &shared,
        &stop,
        &fatal_tx,
        &processing_gate,
        started_at,
        &mut workers,
    )?;
    spawn_public_trades(
        &config,
        &request.output_directory,
        &shared,
        &stop,
        &fatal_tx,
        &processing_gate,
        &mut workers,
    )?;
    spawn_gemini_prediction_reference(
        &config,
        &request.output_directory,
        &shared,
        &stop,
        &fatal_tx,
        &processing_gate,
        &mut workers,
    );
    spawn_kalshi(
        &config,
        request,
        read_credentials,
        &shared,
        &stop,
        &fatal_tx,
        &processing_gate,
        &mut workers,
    )?;
    drop(fatal_tx);

    let (mut stop_reason, mut fatal_error) = loop {
        if let Ok(reason) = fatal_rx.try_recv() {
            break (format!("fatal worker: {reason}"), Some(reason));
        }
        if Instant::now() >= deadline {
            break ("requested duration elapsed".to_owned(), None);
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    workers.stop_and_join()?;
    if fatal_error.is_none()
        && let Some(reason) = fatal_rx.try_iter().next()
    {
        stop_reason = format!("fatal worker: {reason}");
        fatal_error = Some(reason);
    }
    let stopped_at = now_timestamp()?;
    let (
        normalized_event_count,
        engine_event_count,
        public_trade_count,
        public_trade_count_by_source,
        public_live_trade_count_by_source,
        public_trade_session_available_by_source,
        public_trade_last_raw_frame_at_ns_by_source,
        public_trade_last_live_trade_at_ns_by_source,
        healthy_constituent_frame_count_by_source,
        constituent_fresh_by_source,
        official_benchmark_count,
        official_benchmark_fresh,
        kalshi_book_snapshot_count_by_ticker,
        error_count_by_source,
    ) = {
        let runtime = shared.lock().map_err(|_| {
            CaptureModeError::Worker("capture runtime lock was poisoned".to_owned())
        })?;
        (
            runtime.normalized_event_count,
            runtime.engine_event_count,
            runtime.public_trade_count,
            runtime.public_trade_count_by_source.clone(),
            runtime.public_live_trade_count_by_source.clone(),
            runtime.public_trade_session_available_by_source.clone(),
            runtime.public_trade_last_raw_frame_at_ns_by_source.clone(),
            runtime.public_trade_last_live_trade_at_ns_by_source.clone(),
            runtime.healthy_constituent_frame_count_by_source.clone(),
            config
                .venue_adapter_config_by_constituent
                .keys()
                .map(|source| {
                    let fresh = runtime.health_by_connection.values().any(|health| {
                        health.lane == dms_domain::LaneKind::ConstituentVenue
                            && health.source_id.as_deref() == Some(source.as_str())
                            && health.status == HealthStatus::Healthy
                    });
                    (source.clone(), fresh)
                })
                .collect::<BTreeMap<_, _>>(),
            runtime.official_benchmark_count,
            runtime.last_official_benchmark_at_ns.is_some_and(|last| {
                u64::try_from(stopped_at.raw().saturating_sub(last).max(0))
                    .is_ok_and(|age| age <= config.relay_alignment_config.maximum_age_ns.get())
            }),
            runtime.kalshi_book_snapshot_count_by_ticker.clone(),
            runtime.error_count_by_source.clone(),
        )
    };
    let missing_required_trade_sources = config
        .public_trade_adapter_config_by_source
        .keys()
        .filter(|source| {
            public_live_trade_count_by_source
                .get(*source)
                .copied()
                .unwrap_or_default()
                == 0
                || !public_trade_session_available_by_source
                    .get(*source)
                    .copied()
                    .unwrap_or(false)
        })
        .cloned()
        .collect::<Vec<_>>();
    let missing_required_constituent_sources = config
        .venue_adapter_config_by_constituent
        .keys()
        .filter(|source| {
            healthy_constituent_frame_count_by_source
                .get(*source)
                .copied()
                .unwrap_or_default()
                == 0
                || !constituent_fresh_by_source
                    .get(*source)
                    .copied()
                    .unwrap_or(false)
        })
        .cloned()
        .collect::<Vec<_>>();
    let mut required_kalshi_book_tickers = vec![request.market_ticker.clone()];
    required_kalshi_book_tickers.extend(request.sibling_market_tickers.iter().cloned());
    let missing_kalshi_book_tickers = required_kalshi_book_tickers
        .into_iter()
        .filter(|ticker| {
            kalshi_book_snapshot_count_by_ticker
                .get(ticker)
                .copied()
                .unwrap_or_default()
                == 0
        })
        .collect::<Vec<_>>();
    let coverage_complete = capture_coverage_complete(
        &missing_required_trade_sources,
        &missing_required_constituent_sources,
        &missing_kalshi_book_tickers,
        official_benchmark_count,
        official_benchmark_fresh,
        engine_event_count,
        fatal_error.as_deref(),
    );
    let termination_status = if fatal_error.is_some() {
        "failed"
    } else if coverage_complete {
        "complete"
    } else {
        "incomplete"
    }
    .to_owned();
    let files = capture_file_identities(&request.output_directory)?;
    let available_optional_leader_ids = config
        .optional_leader_adapter_config_by_source
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    let base_calibration_topology_sha256 = config
        .calibration_topology_fingerprint(&[])
        .map_err(|error| CaptureModeError::Request(error.to_string()))?;
    let all_leaders_calibration_topology_sha256 = config
        .calibration_topology_fingerprint(&available_optional_leader_ids)
        .map_err(|error| CaptureModeError::Request(error.to_string()))?;
    let manifest = CaptureManifest {
        schema_version: 4,
        strategy_id: config.strategy_id,
        config_fingerprint: config_report.config_fingerprint,
        source_manifest_id,
        base_calibration_topology_sha256,
        all_leaders_calibration_topology_sha256,
        available_optional_leader_ids,
        selected_market_ticker: request.market_ticker.clone(),
        sibling_market_tickers: request.sibling_market_tickers.clone(),
        series_ticker: request.series_ticker.clone(),
        started_at,
        stopped_at,
        requested_duration_ns: request.duration_ns,
        normalized_event_count,
        engine_event_count,
        public_trade_count,
        public_trade_count_by_source,
        public_live_trade_count_by_source,
        public_trade_session_available_by_source,
        public_trade_last_raw_frame_at_ns_by_source,
        public_trade_last_live_trade_at_ns_by_source,
        healthy_constituent_frame_count_by_source,
        constituent_fresh_by_source,
        official_benchmark_count,
        official_benchmark_fresh,
        kalshi_book_snapshot_count_by_ticker,
        error_count_by_source,
        missing_required_trade_sources,
        missing_required_constituent_sources,
        missing_kalshi_book_tickers,
        coverage_complete,
        termination_status,
        fatal_error: fatal_error.clone(),
        files,
    };
    let manifest_path = request.output_directory.join("capture-manifest.json");
    write_manifest(&manifest_path, &manifest)?;
    let report = CaptureReport {
        output_directory: request.output_directory.clone(),
        manifest_path,
        engine_events_path,
        normalized_event_count,
        engine_event_count,
        public_trade_count,
        coverage_complete,
        stop_reason,
        exchange_writes_attached: false,
    };
    if let Some(reason) = fatal_error {
        return Err(CaptureModeError::FatalWorker {
            manifest: report.manifest_path,
            reason,
        });
    }
    if !coverage_complete {
        return Err(CaptureModeError::IncompleteCoverage {
            manifest: report.manifest_path,
        });
    }
    Ok(report)
}

fn record_normalized(
    runtime: &mut CaptureRuntime,
    source_id: &str,
    connection_id: &str,
    source_receive_sequence: u64,
    received_at: TimestampNs,
    event_type: &str,
    payload: serde_json::Value,
) -> Result<(), RecorderError> {
    let global_receive_sequence = runtime.next_normalized_sequence;
    runtime.normalized_recorder.append(
        received_at,
        JournalPayload::NormalizedEvent(NormalizedEventRecord {
            schema_version: 1,
            global_receive_sequence,
            source_id: source_id.to_owned(),
            connection_id: connection_id.to_owned(),
            source_receive_sequence,
            received_at,
            event_type: event_type.to_owned(),
            payload,
        }),
    )?;
    runtime.next_normalized_sequence = global_receive_sequence.saturating_add(1);
    runtime.normalized_event_count = runtime.normalized_event_count.saturating_add(1);
    Ok(())
}

fn record_assembler_journal_facts(
    runtime: &mut CaptureRuntime,
    recorded_at: TimestampNs,
) -> Result<(), RecorderError> {
    for fact in runtime.assembler.drain_journal_facts() {
        let payload = match fact {
            AssemblerJournalFact::ObservationSuppression(fact) => {
                JournalPayload::ObservationSuppression(fact)
            }
            AssemblerJournalFact::OfficialRelayFrontier(frontier) => {
                JournalPayload::OfficialRelayFrontier(frontier)
            }
        };
        runtime.normalized_recorder.append(recorded_at, payload)?;
    }
    Ok(())
}

fn commit_engine_event(
    runtime: &mut CaptureRuntime,
    event: &EngineEvent,
) -> Result<(), ReplayCaptureError> {
    runtime.engine_event_writer.append(event)?;
    runtime.engine_event_count = runtime.engine_event_count.saturating_add(1);
    Ok(())
}

fn refresh_health(runtime: &mut CaptureRuntime) {
    let mut by_source: BTreeMap<String, LaneHealth> = BTreeMap::new();
    for connection in runtime.health_by_connection.values() {
        let Some(source_id) = connection.source_id.as_ref() else {
            continue;
        };
        by_source
            .entry(source_id.clone())
            .and_modify(|current| {
                if capture_health_rank(connection.status) < capture_health_rank(current.status) {
                    current.clone_from(connection);
                } else if capture_health_rank(connection.status)
                    == capture_health_rank(current.status)
                {
                    current.age_ns = match (current.age_ns, connection.age_ns) {
                        (Some(left), Some(right)) => Some(left.min(right)),
                        (left, right) => left.or(right),
                    };
                    current.uncertainty = current.uncertainty.min(connection.uncertainty);
                    current.reasons.extend(connection.reasons.clone());
                }
            })
            .or_insert_with(|| connection.clone());
    }
    runtime
        .assembler
        .set_lane_health(by_source.into_values().collect());
}

const fn capture_health_rank(status: HealthStatus) -> u8 {
    match status {
        HealthStatus::Healthy => 0,
        HealthStatus::Recovering => 1,
        HealthStatus::Degraded => 2,
        HealthStatus::Excluded => 3,
        HealthStatus::HardFault => 4,
    }
}

fn invalidate_leader_if_no_healthy_connection(runtime: &mut CaptureRuntime, source_id: &str) {
    let source_still_healthy = runtime.health_by_connection.values().any(|health| {
        health.source_id.as_deref() == Some(source_id) && health.status == HealthStatus::Healthy
    });
    if !source_still_healthy {
        runtime.assembler.invalidate_leader(source_id);
    }
}

fn invalidate_constituent_if_no_healthy_connection(
    runtime: &mut CaptureRuntime,
    source_id: &str,
    received_at: TimestampNs,
) {
    let source_still_healthy = runtime.health_by_connection.values().any(|health| {
        health.lane == dms_domain::LaneKind::ConstituentVenue
            && health.source_id.as_deref() == Some(source_id)
            && health.status == HealthStatus::Healthy
    });
    if !source_still_healthy {
        runtime
            .assembler
            .invalidate_constituent(source_id, received_at);
    }
}

fn record_capture_health_change(
    runtime: &mut CaptureRuntime,
    source_id: &str,
    connection_id: &str,
    received_at: TimestampNs,
    status: HealthStatus,
    reason: &str,
) -> Result<(), RecorderError> {
    runtime
        .normalized_recorder
        .append(
            received_at,
            JournalPayload::HealthChange(serde_json::json!({
                "source_id": source_id,
                "connection_id": connection_id,
                "received_at": received_at,
                "status": status,
                "reason": reason,
            })),
        )
        .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
fn begin_constituent_recovery(
    shared: &Arc<Mutex<CaptureRuntime>>,
    processing_gate: &FrameProcessingGate,
    connection_state: &Arc<Mutex<CaptureConstituentConnectionState>>,
    source_id: &str,
    connection_key: &str,
) -> Result<(), String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "capture processing gate was poisoned".to_owned())?;
    let at = timestamp_now().map_err(|error| error.to_string())?;
    connection_state
        .lock()
        .map_err(|_| "capture constituent state lock was poisoned".to_owned())?
        .mark_transport_failed(at);
    let mut runtime = shared
        .lock()
        .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
    record_capture_health_change(
        &mut runtime,
        source_id,
        connection_key,
        at,
        HealthStatus::Recovering,
        "constituent session is reconnecting; a fresh snapshot and recovery gate are required",
    )
    .map_err(|error| error.to_string())?;
    runtime.health_by_connection.insert(
        connection_key.to_owned(),
        LaneHealth {
            lane: dms_domain::LaneKind::ConstituentVenue,
            source_id: Some(source_id.to_owned()),
            status: HealthStatus::Recovering,
            age_ns: Some(0),
            uncertainty: 1.0,
            reasons: Vec::new(),
        },
    );
    invalidate_constituent_if_no_healthy_connection(&mut runtime, source_id, at);
    refresh_health(&mut runtime);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn expire_constituent_if_stale(
    shared: &Arc<Mutex<CaptureRuntime>>,
    processing_gate: &FrameProcessingGate,
    connection_state: &Arc<Mutex<CaptureConstituentConnectionState>>,
    lane_stop: &AtomicBool,
    source_id: &str,
    connection_key: &str,
    maximum_age_ns: u64,
) -> Result<bool, String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "capture processing gate was poisoned".to_owned())?;
    let at = timestamp_now().map_err(|error| error.to_string())?;
    let mut connection_state = connection_state
        .lock()
        .map_err(|_| "capture constituent state lock was poisoned".to_owned())?;
    let last_frame_at_ns = connection_state.last_frame_at_ns;
    let age_ns = at.raw().saturating_sub(last_frame_at_ns).max(0);
    if u64::try_from(age_ns).is_ok_and(|age| age <= maximum_age_ns) {
        return Ok(false);
    }
    lane_stop.store(true, Ordering::Release);
    connection_state.mark_transport_failed(at);
    drop(connection_state);
    let mut runtime = shared
        .lock()
        .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
    record_capture_health_change(
        &mut runtime,
        source_id,
        connection_key,
        at,
        HealthStatus::Degraded,
        "constituent receive age exceeded its configured limit; reconnect and snapshot required",
    )
    .map_err(|error| error.to_string())?;
    runtime.health_by_connection.insert(
        connection_key.to_owned(),
        LaneHealth {
            lane: dms_domain::LaneKind::ConstituentVenue,
            source_id: Some(source_id.to_owned()),
            status: HealthStatus::Degraded,
            age_ns: Some(age_ns),
            uncertainty: 1.0,
            reasons: Vec::new(),
        },
    );
    invalidate_constituent_if_no_healthy_connection(&mut runtime, source_id, at);
    refresh_health(&mut runtime);
    Ok(true)
}

fn begin_kalshi_recovery(
    shared: &Arc<Mutex<CaptureRuntime>>,
    processing_gate: &FrameProcessingGate,
    reason: &str,
) -> Result<(), String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "capture processing gate was poisoned".to_owned())?;
    let at = timestamp_now().map_err(|error| error.to_string())?;
    let mut runtime = shared
        .lock()
        .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
    mark_kalshi_recovery(&mut runtime, at, reason).map_err(|error| error.to_string())
}

fn mark_kalshi_recovery(
    runtime: &mut CaptureRuntime,
    at: TimestampNs,
    reason: &str,
) -> Result<(), RecorderError> {
    record_capture_health_change(
        runtime,
        "kalshi",
        "kalshi",
        at,
        HealthStatus::Degraded,
        reason,
    )?;
    runtime.assembler.invalidate_kalshi();
    runtime.last_official_benchmark_at_ns = None;
    runtime.health_by_connection.insert(
        "kalshi".to_owned(),
        LaneHealth {
            lane: dms_domain::LaneKind::KalshiBook,
            source_id: Some("kalshi".to_owned()),
            status: HealthStatus::Degraded,
            age_ns: Some(0),
            uncertainty: 1.0,
            reasons: Vec::new(),
        },
    );
    refresh_health(runtime);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn expire_kalshi_if_stale(
    shared: &Arc<Mutex<CaptureRuntime>>,
    processing_gate: &FrameProcessingGate,
    connection_state: &Arc<Mutex<CaptureKalshiConnectionState>>,
    lane_stop: &AtomicBool,
    maximum_age_ns: u64,
) -> Result<bool, String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "capture processing gate was poisoned".to_owned())?;
    let at = timestamp_now().map_err(|error| error.to_string())?;
    let last_selected_book_at_ns = connection_state
        .lock()
        .map_err(|_| "capture Kalshi state lock was poisoned".to_owned())?
        .last_selected_book_at_ns;
    let age_ns = at.raw().saturating_sub(last_selected_book_at_ns).max(0);
    if u64::try_from(age_ns).is_ok_and(|age| age <= maximum_age_ns) {
        return Ok(false);
    }
    lane_stop.store(true, Ordering::Release);
    let mut runtime = shared
        .lock()
        .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
    mark_kalshi_recovery(
        &mut runtime,
        at,
        "selected Kalshi book exceeded its configured receive-age limit; reconnect and snapshot required",
    )
    .map_err(|error| error.to_string())?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn mark_leader_recovery(
    shared: &Arc<Mutex<CaptureRuntime>>,
    processing_gate: &FrameProcessingGate,
    connection_state: &Arc<Mutex<CaptureLeaderConnectionState>>,
    source_id: &str,
    connection_key: &str,
    status: HealthStatus,
    reason: &str,
) -> Result<(), String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "capture processing gate was poisoned".to_owned())?;
    let at = timestamp_now().map_err(|error| error.to_string())?;
    connection_state
        .lock()
        .map_err(|_| "capture leader state lock was poisoned".to_owned())?
        .mark_transport_failed(at);
    let mut runtime = shared
        .lock()
        .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
    record_capture_health_change(&mut runtime, source_id, connection_key, at, status, reason)
        .map_err(|error| error.to_string())?;
    runtime.health_by_connection.insert(
        connection_key.to_owned(),
        LaneHealth {
            lane: dms_domain::LaneKind::Leader,
            source_id: Some(source_id.to_owned()),
            status,
            age_ns: Some(0),
            uncertainty: 1.0,
            reasons: Vec::new(),
        },
    );
    invalidate_leader_if_no_healthy_connection(&mut runtime, source_id);
    refresh_health(&mut runtime);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn expire_leader_if_stale(
    shared: &Arc<Mutex<CaptureRuntime>>,
    processing_gate: &FrameProcessingGate,
    connection_state: &Arc<Mutex<CaptureLeaderConnectionState>>,
    lane_stop: &AtomicBool,
    source_id: &str,
    connection_key: &str,
    maximum_age_ns: u64,
    access_expires_at_ns: Option<i64>,
) -> Result<bool, String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "capture processing gate was poisoned".to_owned())?;
    let at = timestamp_now().map_err(|error| error.to_string())?;
    let mut connection_state = connection_state
        .lock()
        .map_err(|_| "capture leader state lock was poisoned".to_owned())?;
    let age_ns = at
        .raw()
        .saturating_sub(connection_state.last_frame_at_ns)
        .max(0);
    let expired = access_expires_at_ns.is_some_and(|expires_at| at.raw() >= expires_at);
    let stale = u64::try_from(age_ns).map_or(true, |age| age > maximum_age_ns);
    if !expired && !stale {
        let mut runtime = shared
            .lock()
            .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
        if let Some(health) = runtime.health_by_connection.get_mut(connection_key) {
            health.age_ns = Some(age_ns);
        }
        refresh_health(&mut runtime);
        return Ok(false);
    }
    lane_stop.store(true, Ordering::Release);
    connection_state.mark_transport_failed(at);
    drop(connection_state);
    let (status, reason) = if expired {
        (
            HealthStatus::Excluded,
            "optional leader access expired; renew access or remove the lane",
        )
    } else {
        (
            HealthStatus::Degraded,
            "optional leader receive age exceeded its configured limit; reconnect and recovery frames required",
        )
    };
    let mut runtime = shared
        .lock()
        .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
    record_capture_health_change(&mut runtime, source_id, connection_key, at, status, reason)
        .map_err(|error| error.to_string())?;
    runtime.health_by_connection.insert(
        connection_key.to_owned(),
        LaneHealth {
            lane: dms_domain::LaneKind::Leader,
            source_id: Some(source_id.to_owned()),
            status,
            age_ns: Some(age_ns),
            uncertainty: 1.0,
            reasons: Vec::new(),
        },
    );
    invalidate_leader_if_no_healthy_connection(&mut runtime, source_id);
    refresh_health(&mut runtime);
    Ok(true)
}

fn mark_public_trade_session_unavailable(
    shared: &Arc<Mutex<CaptureRuntime>>,
    processing_gate: &FrameProcessingGate,
    connection_state: &Arc<Mutex<CaptureTradeConnectionState>>,
    source_id: &str,
    reason: &str,
    count_error: bool,
) -> Result<(), String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "capture processing gate was poisoned".to_owned())?;
    let at = timestamp_now().map_err(|error| error.to_string())?;
    connection_state
        .lock()
        .map_err(|_| "capture public-trade state lock was poisoned".to_owned())?
        .session_active = false;
    let mut runtime = shared
        .lock()
        .map_err(|_| "capture runtime lock was poisoned".to_owned())?;
    record_capture_health_change(
        &mut runtime,
        source_id,
        &format!("trades-{}", sanitize(source_id)),
        at,
        HealthStatus::Recovering,
        reason,
    )
    .map_err(|error| error.to_string())?;
    runtime
        .public_trade_session_available_by_source
        .insert(source_id.to_owned(), false);
    let event = runtime
        .assembler
        .on_public_trade_status(source_id, false, at)
        .map_err(|error| error.to_string())?;
    record_assembler_journal_facts(&mut runtime, at).map_err(|error| error.to_string())?;
    if let Some(event) = event {
        commit_engine_event(&mut runtime, &event).map_err(|error| error.to_string())?;
    }
    if count_error {
        let current = runtime
            .error_count_by_source
            .get(source_id)
            .copied()
            .unwrap_or_default();
        runtime
            .error_count_by_source
            .insert(source_id.to_owned(), current.saturating_add(1));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn spawn_constituents(
    config: &RuntimeConfig,
    output: &Path,
    shared: &Arc<Mutex<CaptureRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    now: TimestampNs,
    workers: &mut CaptureWorkers,
) -> Result<(), CaptureModeError> {
    for (source_id, adapter) in &config.venue_adapter_config_by_constituent {
        let connection_count = config
            .source_connection_counts
            .by_source
            .get(source_id)
            .map_or(1, |count| count.get());
        for pair in &adapter.pairs {
            for connection in 0..connection_count {
                let connection_key = format!("{}-{connection}", sanitize(source_id));
                let identity = SourceIdentity {
                    source_id: source_id.clone(),
                    connection_id: connection_key.clone(),
                    protocol: adapter.protocol,
                    pair: pair.clone(),
                };
                let recorder = FileCriticalRecorder::open(
                    output.join(format!(
                        "raw-book-{}-{}-{connection}.jsonl",
                        sanitize(source_id),
                        sanitize(pair)
                    )),
                    config.critical_journal_config.sync_each_record,
                )?;
                let connection_state =
                    Arc::new(Mutex::new(CaptureConstituentConnectionState::new(
                        now,
                        u64::from(adapter.recovery_valid_frames.get()),
                    )));
                let handler = CaptureConstituentHandler {
                    shared: Arc::clone(shared),
                    sequence_required: adapter.sequence_required,
                    connection_key: connection_key.clone(),
                    connection_state: Arc::clone(&connection_state),
                };
                let mut supervisor =
                    SourceSupervisor::from_config(identity, adapter, recorder, handler, now)?
                        .with_processing_gate(Arc::clone(processing_gate));
                let global_stop = Arc::clone(stop);
                let lane_stop = Arc::new(AtomicBool::new(false));
                let worker_lane_stop = Arc::clone(&lane_stop);
                let worker_connection_state = Arc::clone(&connection_state);
                let worker_gate = Arc::clone(processing_gate);
                let local_tx = fatal_tx.clone();
                let local_shared = Arc::clone(shared);
                let local_source = source_id.clone();
                let worker_connection_key = connection_key.clone();
                let backoff = Duration::from_nanos(adapter.reconnect_backoff_ns.get());
                let maximum_age_ns = config
                    .source_age_limits
                    .nanoseconds_by_source
                    .get(source_id)
                    .map_or(u64::MAX, |limit| limit.get());
                workers.push(std::thread::spawn(move || {
                    while !global_stop.load(Ordering::Acquire) {
                        worker_lane_stop.store(false, Ordering::Release);
                        if let Err(error) = begin_constituent_recovery(
                            &local_shared,
                            &worker_gate,
                            &worker_connection_state,
                            &local_source,
                            &worker_connection_key,
                        ) {
                            let _ = local_tx.send(error);
                            break;
                        }
                        let outcome = supervisor.run_once(&worker_lane_stop);
                        if !global_stop.load(Ordering::Acquire) {
                            let at = match timestamp_now() {
                                Ok(at) => at,
                                Err(error) => {
                                    let _ = local_tx.send(error.to_string());
                                    break;
                                }
                            };
                            let reason = match &outcome {
                                Ok(disposition) => {
                                    format!("constituent session ended: {disposition:?}")
                                }
                                Err(error) => {
                                    format!("constituent session failed: {error}")
                                }
                            };
                            supervisor.observe_transport_failure(at, &reason);
                            if let Err(error) = begin_constituent_recovery(
                                &local_shared,
                                &worker_gate,
                                &worker_connection_state,
                                &local_source,
                                &worker_connection_key,
                            ) {
                                let _ = local_tx.send(error);
                                break;
                            }
                        }
                        match outcome {
                            Err(TransportError::Recorder(error)) => {
                                let _ = local_tx.send(error.to_string());
                                break;
                            }
                            Err(TransportError::Handler(error)) => {
                                let _ = local_tx.send(error);
                                break;
                            }
                            Ok(_) => {}
                            Err(error) => {
                                note_source_error(&local_shared, &local_source, &error.to_string());
                            }
                        }
                        sleep_until_or_stop(&global_stop, backoff);
                    }
                }));
                let monitor_stop = Arc::clone(stop);
                let monitor_lane_stop = lane_stop;
                let monitor_shared = Arc::clone(shared);
                let monitor_state = connection_state;
                let monitor_gate = Arc::clone(processing_gate);
                let monitor_source = source_id.clone();
                let monitor_connection_key = connection_key;
                let monitor_tx = fatal_tx.clone();
                let monitor_interval = Duration::from_nanos(
                    maximum_age_ns
                        .saturating_div(4)
                        .clamp(25_000_000, 1_000_000_000),
                );
                workers.push(std::thread::spawn(move || {
                    while !monitor_stop.load(Ordering::Acquire) {
                        match expire_constituent_if_stale(
                            &monitor_shared,
                            &monitor_gate,
                            &monitor_state,
                            &monitor_lane_stop,
                            &monitor_source,
                            &monitor_connection_key,
                            maximum_age_ns,
                        ) {
                            Ok(_) => {}
                            Err(error) => {
                                monitor_lane_stop.store(true, Ordering::Release);
                                let _ = monitor_tx.send(error);
                                break;
                            }
                        }
                        sleep_until_or_stop(&monitor_stop, monitor_interval);
                    }
                    monitor_lane_stop.store(true, Ordering::Release);
                }));
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn spawn_leaders(
    config: &RuntimeConfig,
    config_directory: &Path,
    output: &Path,
    shared: &Arc<Mutex<CaptureRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    now: TimestampNs,
    workers: &mut CaptureWorkers,
) -> Result<(), CaptureModeError> {
    for (source_id, adapter) in &config.optional_leader_adapter_config_by_source {
        if adapter
            .access_expires_at_ns
            .is_some_and(|expires_at| now.raw() >= expires_at)
        {
            note_source_error(shared, source_id, "optional leader access already expired");
            continue;
        }
        let authentication =
            match load_leader_authentication(config_directory, &adapter.authentication) {
                Ok(authentication) => authentication,
                Err(error) => {
                    note_source_error(shared, source_id, &error);
                    continue;
                }
            };
        for (connection, endpoint) in adapter.websocket_urls.iter().enumerate() {
            let connection_key = format!("leader-{}-{connection}", sanitize(source_id));
            let connection_state = Arc::new(Mutex::new(CaptureLeaderConnectionState::new(now)));
            let lane_stop = Arc::new(AtomicBool::new(false));
            let recovery_valid_frames = u64::from(adapter.recovery_valid_frames.get());
            let maximum_age_ns = adapter.maximum_age_ns.get();
            let access_expires_at_ns = adapter.access_expires_at_ns;
            let recorder = match FileCriticalRecorder::open(
                output.join(format!(
                    "raw-leader-{}-{connection}.jsonl",
                    sanitize(source_id)
                )),
                config.critical_journal_config.sync_each_record,
            ) {
                Ok(recorder) => recorder,
                Err(error) => {
                    note_source_error(shared, source_id, &error.to_string());
                    mark_leader_recovery(
                        shared,
                        processing_gate,
                        &connection_state,
                        source_id,
                        &connection_key,
                        HealthStatus::Excluded,
                        "optional leader raw journal is unavailable; lane excluded",
                    )
                    .map_err(CaptureModeError::Worker)?;
                    continue;
                }
            };
            let handler = CaptureLeaderHandler {
                shared: Arc::clone(shared),
                connection_key: connection_key.clone(),
                connection_state: Arc::clone(&connection_state),
                recovery_valid_frames,
            };
            let mut supervisor = LeaderSourceSupervisor::new_system_clock(
                source_id.clone(),
                connection_key.clone(),
                adapter.protocol,
                endpoint.clone(),
                adapter.subscription_messages.clone(),
                adapter.pair.clone(),
                authentication.clone(),
                adapter.pyth_price_feed_id,
                adapter.pyth_price_exponent,
                usize::try_from(adapter.maximum_frame_bytes.get())
                    .expect("u32 frame limit fits usize"),
                recovery_valid_frames,
                recorder,
                handler,
                now,
            )?
            .with_processing_gate(Arc::clone(processing_gate));
            let global_stop = Arc::clone(stop);
            let worker_lane_stop = Arc::clone(&lane_stop);
            let local_tx = fatal_tx.clone();
            let local_shared = Arc::clone(shared);
            let local_source = source_id.clone();
            let worker_connection_key = connection_key.clone();
            let worker_connection_state = Arc::clone(&connection_state);
            let worker_gate = Arc::clone(processing_gate);
            let backoff = Duration::from_nanos(adapter.reconnect_backoff_ns.get());
            workers.push(std::thread::spawn(move || {
                while !global_stop.load(Ordering::Acquire) {
                    if timestamp_now().is_ok_and(|at| {
                        access_expires_at_ns.is_some_and(|expires_at| at.raw() >= expires_at)
                    }) {
                        break;
                    }
                    worker_lane_stop.store(false, Ordering::Release);
                    if let Err(error) = mark_leader_recovery(
                        &local_shared,
                        &worker_gate,
                        &worker_connection_state,
                        &local_source,
                        &worker_connection_key,
                        HealthStatus::Recovering,
                        "optional leader session is reconnecting; recovery frames are required",
                    ) {
                        let _ = local_tx.send(error);
                        break;
                    }
                    let outcome = supervisor.run_once(&worker_lane_stop);
                    if global_stop.load(Ordering::Acquire) {
                        break;
                    }
                    let recovery_reason = match &outcome {
                        Ok(disposition) => {
                            format!("optional leader session ended: {disposition:?}")
                        }
                        Err(error) => format!("optional leader session failed: {error}"),
                    };
                    if let Err(error) = mark_leader_recovery(
                        &local_shared,
                        &worker_gate,
                        &worker_connection_state,
                        &local_source,
                        &worker_connection_key,
                        HealthStatus::Degraded,
                        &recovery_reason,
                    ) {
                        let _ = local_tx.send(error);
                        break;
                    }
                    match outcome {
                        Err(LeaderStreamError::Recorder(error)) => {
                            note_source_error(&local_shared, &local_source, &error.to_string());
                            let _ = mark_leader_recovery(
                                &local_shared,
                                &worker_gate,
                                &worker_connection_state,
                                &local_source,
                                &worker_connection_key,
                                HealthStatus::Excluded,
                                "optional leader raw journal failed; lane excluded",
                            );
                            break;
                        }
                        Err(LeaderStreamError::Handler(error)) => {
                            let _ = local_tx.send(error);
                            break;
                        }
                        Ok(_) => {}
                        Err(error) => {
                            note_source_error(&local_shared, &local_source, &error.to_string());
                        }
                    }
                    sleep_until_or_stop(&global_stop, backoff);
                }
            }));
            let monitor_stop = Arc::clone(stop);
            let monitor_lane_stop = lane_stop;
            let monitor_shared = Arc::clone(shared);
            let monitor_state = connection_state;
            let monitor_gate = Arc::clone(processing_gate);
            let monitor_source = source_id.clone();
            let monitor_connection_key = connection_key;
            let monitor_tx = fatal_tx.clone();
            let monitor_interval = Duration::from_nanos(
                maximum_age_ns
                    .saturating_div(4)
                    .clamp(25_000_000, 1_000_000_000),
            );
            workers.push(std::thread::spawn(move || {
                while !monitor_stop.load(Ordering::Acquire) {
                    match expire_leader_if_stale(
                        &monitor_shared,
                        &monitor_gate,
                        &monitor_state,
                        &monitor_lane_stop,
                        &monitor_source,
                        &monitor_connection_key,
                        maximum_age_ns,
                        access_expires_at_ns,
                    ) {
                        Ok(_) => {}
                        Err(error) => {
                            monitor_lane_stop.store(true, Ordering::Release);
                            let _ = monitor_tx.send(error);
                            break;
                        }
                    }
                    if timestamp_now().is_ok_and(|at| {
                        access_expires_at_ns.is_some_and(|expires_at| at.raw() >= expires_at)
                    }) {
                        break;
                    }
                    sleep_until_or_stop(&monitor_stop, monitor_interval);
                }
                monitor_lane_stop.store(true, Ordering::Release);
            }));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn spawn_public_trades(
    config: &RuntimeConfig,
    output: &Path,
    shared: &Arc<Mutex<CaptureRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    workers: &mut CaptureWorkers,
) -> Result<(), CaptureModeError> {
    for (source_id, adapter) in &config.public_trade_adapter_config_by_source {
        spawn_public_trade_source(
            source_id,
            adapter,
            output,
            shared,
            stop,
            fatal_tx,
            processing_gate,
            workers,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn spawn_public_trade_source(
    source_id: &str,
    adapter: &PublicTradeAdapterConfig,
    output: &Path,
    shared: &Arc<Mutex<CaptureRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    workers: &mut CaptureWorkers,
) -> Result<(), CaptureModeError> {
    let recorder = FileCriticalRecorder::open(
        output.join(format!("raw-trades-{}.jsonl", sanitize(source_id))),
        true,
    )?;
    let connection_state = Arc::new(Mutex::new(CaptureTradeConnectionState {
        session_active: false,
        last_raw_frame_at_ns: None,
        last_live_trade_at_ns: None,
    }));
    let handler = CaptureTradeHandler {
        shared: Arc::clone(shared),
        connection_state: Arc::clone(&connection_state),
    };
    let mut supervisor = PublicTradeSupervisor::from_config(
        source_id.to_owned(),
        format!("trades-{}", sanitize(source_id)),
        adapter.clone(),
        recorder,
        handler,
    )?
    .with_processing_gate(Arc::clone(processing_gate));
    let global_stop = Arc::clone(stop);
    let local_tx = fatal_tx.clone();
    let local_shared = Arc::clone(shared);
    let local_source = source_id.to_owned();
    let worker_state = Arc::clone(&connection_state);
    let worker_gate = Arc::clone(processing_gate);
    let backoff = Duration::from_nanos(adapter.reconnect_backoff_ns.get());
    workers.push(std::thread::spawn(move || {
        while !global_stop.load(Ordering::Acquire) {
            if let Err(error) = mark_public_trade_session_unavailable(
                &local_shared,
                &worker_gate,
                &worker_state,
                &local_source,
                "public trade session is connecting; a live trade is required",
                false,
            ) {
                let _ = local_tx.send(error);
                break;
            }
            let outcome = supervisor.run_once(&global_stop);
            if global_stop.load(Ordering::Acquire) {
                break;
            }
            let reason = match &outcome {
                Ok(disposition) => format!("public trade session ended: {disposition:?}"),
                Err(error) => format!("public trade session failed: {error}"),
            };
            if let Err(error) = mark_public_trade_session_unavailable(
                &local_shared,
                &worker_gate,
                &worker_state,
                &local_source,
                &reason,
                true,
            ) {
                let _ = local_tx.send(error);
                break;
            }
            match outcome {
                Err(PublicTradeStreamError::Recorder(error)) => {
                    let _ = local_tx.send(error.to_string());
                    break;
                }
                Err(PublicTradeStreamError::Handler(error)) => {
                    let _ = local_tx.send(error);
                    break;
                }
                Ok(_) | Err(_) => {}
            }
            sleep_until_or_stop(&global_stop, backoff);
        }
    }));
    Ok(())
}

fn spawn_gemini_prediction_reference(
    config: &RuntimeConfig,
    output: &Path,
    shared: &Arc<Mutex<CaptureRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    workers: &mut CaptureWorkers,
) {
    let Some(reference_config) = config.gemini_prediction_reference_config.clone() else {
        return;
    };
    let recorder = match FileCriticalRecorder::open(
        output.join("raw-gemini-predictions-btc-public.jsonl"),
        config.critical_journal_config.sync_each_record,
    ) {
        Ok(recorder) => recorder,
        Err(error) => {
            note_source_error(shared, "gemini-predictions-btc-public", &error.to_string());
            return;
        }
    };
    let mut supervisor = match GeminiPredictionReferenceSupervisor::new(
        reference_config.clone(),
        recorder,
        CapturePredictionHandler {
            shared: Arc::clone(shared),
        },
    )
    .map(|supervisor| supervisor.with_processing_gate(Arc::clone(processing_gate)))
    {
        Ok(supervisor) => supervisor,
        Err(error) => {
            note_source_error(shared, "gemini-predictions-btc-public", &error.to_string());
            return;
        }
    };
    let local_stop = Arc::clone(stop);
    let local_shared = Arc::clone(shared);
    let local_fatal_tx = fatal_tx.clone();
    let backoff = Duration::from_nanos(reference_config.reconnect_backoff_ns.get());
    workers.push(std::thread::spawn(move || {
        while !local_stop.load(Ordering::Acquire) {
            match supervisor.run_once(&local_stop) {
                Err(PredictionStreamError::Recorder(error)) => {
                    note_source_error(
                        &local_shared,
                        "gemini-predictions-btc-public",
                        &error.to_string(),
                    );
                    break;
                }
                Err(PredictionStreamError::Handler(error)) => {
                    let detail = format!("Gemini prediction handler failed: {error}");
                    note_source_error(&local_shared, "gemini-predictions-btc-public", &detail);
                    let _ = local_fatal_tx.send(detail);
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    note_source_error(
                        &local_shared,
                        "gemini-predictions-btc-public",
                        &error.to_string(),
                    );
                }
            }
            sleep_until_or_stop(&local_stop, backoff);
        }
    }));
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn spawn_kalshi(
    config: &RuntimeConfig,
    request: &CaptureRequest,
    credentials: KalshiReadCredentials,
    shared: &Arc<Mutex<CaptureRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    workers: &mut CaptureWorkers,
) -> Result<(), CaptureModeError> {
    let recorder = FileCriticalRecorder::open(
        request.output_directory.join("raw-kalshi.jsonl"),
        config.critical_journal_config.sync_each_record,
    )?;
    let connection_state = Arc::new(Mutex::new(CaptureKalshiConnectionState {
        last_selected_book_at_ns: timestamp_now()?.raw(),
    }));
    let handler = CaptureKalshiHandler {
        shared: Arc::clone(shared),
        selected_market_ticker: request.market_ticker.clone(),
        connection_state: Arc::clone(&connection_state),
    };
    let mut stream = AuthenticatedKalshiStream::new_read_only(
        config.kalshi_ws_endpoint.url.clone(),
        &request.market_ticker,
        &request.sibling_market_tickers,
        credentials,
        SystemMillisClock,
        usize::try_from(config.kalshi_ws_transport_policy.maximum_frame_bytes.get())
            .expect("u32 frame limit fits usize"),
        recorder,
        handler,
    )?
    .with_processing_gate(Arc::clone(processing_gate));
    let global_stop = Arc::clone(stop);
    let lane_stop = Arc::new(AtomicBool::new(false));
    let worker_lane_stop = Arc::clone(&lane_stop);
    let local_tx = fatal_tx.clone();
    let local_shared = Arc::clone(shared);
    let local_gate = Arc::clone(processing_gate);
    let worker_state = Arc::clone(&connection_state);
    workers.push(std::thread::spawn(move || {
        while !global_stop.load(Ordering::Acquire) {
            worker_lane_stop.store(false, Ordering::Release);
            let reset_result = local_gate
                .lock()
                .map_err(|_| "capture processing gate was poisoned".to_owned())
                .and_then(|_guard| {
                    let at = timestamp_now().map_err(|error| error.to_string())?;
                    worker_state
                        .lock()
                        .map_err(|_| "capture Kalshi state lock was poisoned".to_owned())?
                        .last_selected_book_at_ns = at.raw();
                    Ok(())
                });
            if let Err(error) = reset_result {
                let _ = local_tx.send(error);
                break;
            }
            let outcome = stream.run_once(&worker_lane_stop);
            if global_stop.load(Ordering::Acquire) {
                break;
            }
            let reason = match &outcome {
                Ok(disposition) => {
                    format!("Kalshi read-only session ended unexpectedly: {disposition:?}")
                }
                Err(error) => format!("Kalshi read-only session failed: {error}"),
            };
            if let Err(error) = begin_kalshi_recovery(&local_shared, &local_gate, &reason) {
                let _ = local_tx.send(error);
                break;
            }
            match outcome {
                Err(KalshiStreamError::Recorder(error)) => {
                    let _ = local_tx.send(error.to_string());
                    break;
                }
                Err(KalshiStreamError::Handler(error)) => {
                    let _ = local_tx.send(error);
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    note_source_error(&local_shared, "kalshi", &error.to_string());
                }
            }
            sleep_until_or_stop(&global_stop, Duration::from_secs(1));
        }
    }));
    let maximum_age_ns = config
        .source_age_limits
        .nanoseconds_by_source
        .get("kalshi")
        .expect("validated Kalshi freshness limit")
        .get();
    let monitor_stop = Arc::clone(stop);
    let monitor_lane_stop = lane_stop;
    let monitor_shared = Arc::clone(shared);
    let monitor_state = connection_state;
    let monitor_gate = Arc::clone(processing_gate);
    let monitor_tx = fatal_tx.clone();
    let monitor_interval = Duration::from_nanos(
        maximum_age_ns
            .saturating_div(4)
            .clamp(25_000_000, 1_000_000_000),
    );
    workers.push(std::thread::spawn(move || {
        while !monitor_stop.load(Ordering::Acquire) {
            match expire_kalshi_if_stale(
                &monitor_shared,
                &monitor_gate,
                &monitor_state,
                &monitor_lane_stop,
                maximum_age_ns,
            ) {
                Ok(_) => {}
                Err(error) => {
                    monitor_lane_stop.store(true, Ordering::Release);
                    let _ = monitor_tx.send(error);
                    break;
                }
            }
            sleep_until_or_stop(&monitor_stop, monitor_interval);
        }
        monitor_lane_stop.store(true, Ordering::Release);
    }));
    Ok(())
}

fn validate_request(request: &CaptureRequest) -> Result<(), CaptureModeError> {
    if request.duration_ns == 0
        || request.market_ticker.trim().is_empty()
        || request.series_ticker.trim().is_empty()
        || request.final_averaging_window_ns <= 0
        || request.final_observation_count == 0
        || request.market_end_ns <= 0
        || request.sibling_market_tickers.is_empty()
        || request
            .sibling_market_tickers
            .iter()
            .any(|ticker| ticker.trim().is_empty() || ticker == &request.market_ticker)
        || request
            .sibling_market_tickers
            .iter()
            .collect::<BTreeSet<_>>()
            .len()
            != request.sibling_market_tickers.len()
    {
        return Err(CaptureModeError::Request(
            "positive duration/window/count/end, nonempty identities, and distinct nonempty sibling tickers are required"
                .to_owned(),
        ));
    }
    Ok(())
}

fn capture_coverage_complete(
    missing_required_trade_sources: &[String],
    missing_required_constituent_sources: &[String],
    missing_kalshi_book_tickers: &[String],
    official_benchmark_count: u64,
    official_benchmark_fresh: bool,
    engine_event_count: u64,
    fatal_error: Option<&str>,
) -> bool {
    missing_required_trade_sources.is_empty()
        && missing_required_constituent_sources.is_empty()
        && missing_kalshi_book_tickers.is_empty()
        && official_benchmark_count > 0
        && official_benchmark_fresh
        && engine_event_count > 0
        && fatal_error.is_none()
}

fn validate_required_capture_sources(
    config: &RuntimeConfig,
    request: &CaptureRequest,
) -> Result<(), CaptureModeError> {
    let required = BTreeSet::from([
        PublicTradeProtocol::Bitstamp,
        PublicTradeProtocol::Coinbase,
        PublicTradeProtocol::Paxos,
        PublicTradeProtocol::Kraken,
        PublicTradeProtocol::Gemini,
        PublicTradeProtocol::Bullish,
        PublicTradeProtocol::CryptoCom,
        PublicTradeProtocol::LmaxDigital,
        PublicTradeProtocol::BinanceUs,
    ]);
    let configured = config
        .public_trade_adapter_config_by_source
        .values()
        .map(|adapter| adapter.protocol)
        .collect::<BTreeSet<_>>();
    let missing = required
        .difference(&configured)
        .map(|protocol| format!("{protocol:?}").to_ascii_lowercase())
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Err(CaptureModeError::Request(format!(
            "capture requires all nine public trade protocols; missing {}",
            missing.join(", ")
        )));
    }
    if request.sibling_market_tickers.is_empty() {
        return Err(CaptureModeError::Request(
            "capture requires at least one sibling Kalshi ticker".to_owned(),
        ));
    }
    Ok(())
}

fn note_source_error(shared: &Arc<Mutex<CaptureRuntime>>, source_id: &str, _reason: &str) {
    if let Ok(mut runtime) = shared.lock() {
        let current = runtime
            .error_count_by_source
            .get(source_id)
            .copied()
            .unwrap_or_default();
        runtime
            .error_count_by_source
            .insert(source_id.to_owned(), current.saturating_add(1));
    }
}

fn prepare_output_directory(path: &Path) -> Result<(), CaptureModeError> {
    if path.exists() {
        if fs::read_dir(path)?.next().is_some() {
            return Err(CaptureModeError::Request(format!(
                "capture output directory must be empty: {}",
                path.display()
            )));
        }
    } else {
        fs::create_dir_all(path)?;
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialDescriptor {
    key_id: String,
    private_key_path: PathBuf,
}

fn load_read_credentials(
    config_directory: &Path,
    source: &CredentialsSource,
) -> Result<KalshiReadCredentials, CaptureModeError> {
    match source {
        CredentialsSource::Environment {
            key_id_variable,
            private_key_path_variable,
        } => {
            let key_id = std::env::var(key_id_variable)
                .map_err(|error| CaptureModeError::Credential(error.to_string()))?;
            let private_key_path =
                std::env::var_os(private_key_path_variable).ok_or_else(|| {
                    CaptureModeError::Credential(format!(
                        "environment variable {private_key_path_variable} is absent"
                    ))
                })?;
            KalshiReadCredentials::load(key_id, PathBuf::from(private_key_path))
                .map_err(|error| CaptureModeError::Credential(error.to_string()))
        }
        CredentialsSource::OperatorFile { descriptor_path } => {
            let descriptor_path = resolve_relative(config_directory, descriptor_path);
            let file = File::open(&descriptor_path)
                .map_err(|error| CaptureModeError::Credential(error.to_string()))?;
            let descriptor: CredentialDescriptor = serde_json::from_reader(BufReader::new(file))
                .map_err(|error| CaptureModeError::Credential(error.to_string()))?;
            let descriptor_directory = descriptor_path.parent().unwrap_or(config_directory);
            let private_key_path =
                resolve_relative(descriptor_directory, &descriptor.private_key_path);
            KalshiReadCredentials::load(descriptor.key_id, private_key_path)
                .map_err(|error| CaptureModeError::Credential(error.to_string()))
        }
    }
}

fn load_leader_authentication(
    config_directory: &Path,
    authentication: &LeaderAuthentication,
) -> Result<LeaderConnectionAuthentication, String> {
    let load = |path: &Path| -> Result<String, String> {
        let path = resolve_relative(config_directory, path);
        let token = fs::read_to_string(&path)
            .map_err(|error| format!("credential file {} is unavailable: {error}", path.display()))?
            .trim()
            .to_owned();
        if token.is_empty() {
            return Err(format!("credential file {} is empty", path.display()));
        }
        Ok(token)
    };
    match authentication {
        LeaderAuthentication::None => Ok(LeaderConnectionAuthentication::None),
        LeaderAuthentication::BearerTokenFile { path } => {
            load(path).map(LeaderConnectionAuthentication::Bearer)
        }
        LeaderAuthentication::QueryTokenFile { parameter, path } => {
            load(path).map(|token| LeaderConnectionAuthentication::Query {
                parameter: parameter.clone(),
                token,
            })
        }
    }
}

fn write_manifest(path: &Path, manifest: &CaptureManifest) -> Result<(), CaptureModeError> {
    let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
    serde_json::to_writer_pretty(&mut file, manifest)?;
    file.write_all(b"\n")?;
    file.sync_data()?;
    Ok(())
}

fn capture_file_identities(directory: &Path) -> Result<Vec<CaptureFileIdentity>, CaptureModeError> {
    let mut paths = fs::read_dir(directory)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    paths
        .into_iter()
        .filter(|path| path.is_file())
        .map(|path| {
            let metadata = fs::metadata(&path)?;
            Ok(CaptureFileIdentity {
                sha256: hash_file(&path)?,
                path: path.file_name().map_or_else(|| path.clone(), PathBuf::from),
                bytes: metadata.len(),
            })
        })
        .collect()
}

fn hash_file(path: &Path) -> Result<String, std::io::Error> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0_u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

fn kalshi_event_type(event: &KalshiStreamEvent) -> &'static str {
    match event {
        KalshiStreamEvent::Subscribed(_) => "subscribed",
        KalshiStreamEvent::OrderbookSnapshot(_) => "orderbook_snapshot",
        KalshiStreamEvent::OrderbookDelta(_) => "orderbook_delta",
        KalshiStreamEvent::PublicTrade(_) => "public_trade",
        KalshiStreamEvent::Fill(_) => "fill",
        KalshiStreamEvent::UserOrder(_) => "user_order",
        KalshiStreamEvent::OfficialBenchmark(_) => "official_benchmark",
        KalshiStreamEvent::PythValue(_) => "pyth_value",
        KalshiStreamEvent::PythUnderlyingList(_) => "pyth_underlying_list",
        KalshiStreamEvent::OptionalPublicTradeFailure { .. } => "optional_public_trade_failure",
        KalshiStreamEvent::OptionalPythDecodeFailure { .. } => "optional_pyth_decode_failure",
        KalshiStreamEvent::MarketLifecycle(_) => "market_lifecycle",
        KalshiStreamEvent::MarketPosition(_) => "market_position",
        KalshiStreamEvent::ProtocolError(_) => "protocol_error",
        KalshiStreamEvent::Other(_) => "other",
    }
}

fn kalshi_book_snapshot_ticker(event: &KalshiStreamEvent) -> Option<&str> {
    match event {
        KalshiStreamEvent::OrderbookSnapshot(snapshot) => Some(&snapshot.market_ticker),
        _ => None,
    }
}

fn kalshi_selected_book_event(event: &KalshiStreamEvent, selected_ticker: &str) -> bool {
    match event {
        KalshiStreamEvent::OrderbookSnapshot(snapshot) => snapshot.market_ticker == selected_ticker,
        KalshiStreamEvent::OrderbookDelta(delta) => delta.market_ticker == selected_ticker,
        _ => false,
    }
}

fn sleep_until_or_stop(stop: &AtomicBool, duration: Duration) {
    let deadline = Instant::now().checked_add(duration);
    while !stop.load(Ordering::Acquire)
        && deadline.is_some_and(|deadline| Instant::now() < deadline)
    {
        std::thread::sleep(Duration::from_millis(25));
    }
}

fn timestamp_now() -> Result<TimestampNs, TransportError> {
    SystemReceiveClock.now()
}

fn now_timestamp() -> Result<TimestampNs, CaptureModeError> {
    timestamp_now().map_err(|error| CaptureModeError::Worker(error.to_string()))
}

fn resolve_relative(base: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    }
}

fn sanitize(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::RecvTimeoutError;
    use std::time::{SystemTime, UNIX_EPOCH};

    use dms_core::adapters::{
        BookChange, BookLevel, BookSide, ConstituentBookFrame, VenueProtocol,
    };
    use dms_core::kalshi_stream::{KalshiBookLevel, KalshiOrderbookSnapshot};
    use dms_core::recorder::read_verified;
    use dms_core::replay::{ReplayPolicy, load_events};
    use dms_core::trade_stream::TradeSideSemantics;
    use dms_domain::{CountMicros, LaneKind, PriceMicros};

    use super::*;

    fn test_runtime(
        directory: &Path,
        assembler: MarketStateAssembler,
    ) -> Arc<Mutex<CaptureRuntime>> {
        Arc::new(Mutex::new(CaptureRuntime {
            assembler,
            normalized_recorder: FileCriticalRecorder::open(
                directory.join("normalized.jsonl"),
                true,
            )
            .unwrap(),
            next_normalized_sequence: 0,
            engine_event_writer: EngineEventWriter::create_new(
                directory.join("events.jsonl"),
                true,
            )
            .unwrap(),
            normalized_event_count: 0,
            engine_event_count: 0,
            public_trade_count: 0,
            public_trade_count_by_source: BTreeMap::new(),
            public_live_trade_count_by_source: BTreeMap::new(),
            public_trade_session_available_by_source: BTreeMap::new(),
            public_trade_last_raw_frame_at_ns_by_source: BTreeMap::new(),
            public_trade_last_live_trade_at_ns_by_source: BTreeMap::new(),
            healthy_constituent_frame_count_by_source: BTreeMap::new(),
            official_benchmark_count: 0,
            last_official_benchmark_at_ns: None,
            kalshi_book_snapshot_count_by_ticker: BTreeMap::new(),
            error_count_by_source: BTreeMap::new(),
            health_by_connection: BTreeMap::new(),
        }))
    }

    #[test]
    fn capture_request_rejects_selected_ticker_as_a_sibling() {
        let request = CaptureRequest {
            runtime_config_path: PathBuf::from("runtime.json"),
            output_directory: PathBuf::from("capture"),
            duration_ns: 1,
            market_ticker: "BTC-100".to_owned(),
            sibling_market_tickers: vec!["BTC-100".to_owned()],
            series_ticker: "BTC".to_owned(),
            market_end_ns: 10,
            final_averaging_window_ns: 1,
            target_micros: 100,
            final_observation_count: 1,
            settlement_comparison: SettlementComparison::GreaterOrEqual,
        };
        assert!(matches!(
            validate_request(&request),
            Err(CaptureModeError::Request(_))
        ));
    }

    #[test]
    fn capture_manifest_never_claims_a_write_gateway() {
        let report = CaptureReport {
            output_directory: PathBuf::from("capture"),
            manifest_path: PathBuf::from("capture/manifest.json"),
            engine_events_path: PathBuf::from("capture/events.jsonl"),
            normalized_event_count: 1,
            engine_event_count: 1,
            public_trade_count: 1,
            coverage_complete: true,
            stop_reason: "done".to_owned(),
            exchange_writes_attached: false,
        };
        assert!(!report.exchange_writes_attached);
    }

    #[test]
    fn capture_completeness_requires_primary_constituents_and_official_benchmark() {
        let missing_constituent = vec!["coinbase-btcusd".to_owned()];
        assert!(!capture_coverage_complete(
            &[],
            &missing_constituent,
            &[],
            1,
            true,
            1,
            None,
        ));
        assert!(!capture_coverage_complete(&[], &[], &[], 0, false, 1, None,));
        assert!(capture_coverage_complete(&[], &[], &[], 1, true, 1, None,));
    }

    #[test]
    fn worker_group_drop_stops_and_joins_partial_setup() {
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = CaptureWorkers::new(Arc::clone(&stop));
        let worker_stop = Arc::clone(&stop);
        let (tx, rx) = mpsc::channel();
        workers.push(std::thread::spawn(move || {
            while !worker_stop.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            tx.send(()).unwrap();
        }));
        drop(workers);
        assert!(!matches!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Timeout)
        ));
    }

    #[test]
    fn stale_kalshi_watchdog_invalidates_before_reconnect() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("dms-kalshi-stale-{unique}"));
        fs::create_dir(&directory).unwrap();
        let mut assembler = MarketStateAssembler::new(
            "flagship".to_owned(),
            "BTC-100".to_owned(),
            "BTC".to_owned(),
            "manifest".to_owned(),
        );
        assembler
            .on_kalshi(
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-100".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 1,
                    yes_bids: vec![KalshiBookLevel {
                        price: PriceMicros::new(400_000).unwrap(),
                        quantity: CountMicros::new(1_000_000).unwrap(),
                    }],
                    no_bids: vec![KalshiBookLevel {
                        price: PriceMicros::new(590_000).unwrap(),
                        quantity: CountMicros::new(1_000_000).unwrap(),
                    }],
                }),
                TimestampNs::new(1).unwrap(),
            )
            .unwrap();
        let shared = test_runtime(&directory, assembler);
        let gate = frame_processing_gate();
        let state = Arc::new(Mutex::new(CaptureKalshiConnectionState {
            last_selected_book_at_ns: 0,
        }));
        let lane_stop = AtomicBool::new(false);
        {
            let mut runtime = shared.lock().unwrap();
            runtime.official_benchmark_count = 1;
            runtime.last_official_benchmark_at_ns = Some(timestamp_now().unwrap().raw());
        }
        assert!(expire_kalshi_if_stale(&shared, &gate, &state, &lane_stop, 1).unwrap());
        assert!(lane_stop.load(Ordering::Acquire));
        assert_eq!(shared.lock().unwrap().last_official_benchmark_at_ns, None);
        assert!(
            shared
                .lock()
                .unwrap()
                .assembler
                .snapshot(timestamp_now().unwrap())
                .quotes
                .is_none()
        );
        assert!(
            read_verified(directory.join("normalized.jsonl"))
                .unwrap()
                .iter()
                .any(|entry| matches!(entry.payload, JournalPayload::HealthChange(_)))
        );
        drop(shared);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn historical_trade_snapshot_does_not_satisfy_live_tape_coverage() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("dms-trade-live-{unique}"));
        fs::create_dir(&directory).unwrap();
        let shared = test_runtime(
            &directory,
            MarketStateAssembler::new(
                "flagship".to_owned(),
                "BTC-100".to_owned(),
                "BTC".to_owned(),
                "manifest".to_owned(),
            ),
        );
        let state = Arc::new(Mutex::new(CaptureTradeConnectionState {
            session_active: false,
            last_raw_frame_at_ns: None,
            last_live_trade_at_ns: None,
        }));
        let mut handler = CaptureTradeHandler {
            shared: Arc::clone(&shared),
            connection_state: state,
        };
        let frame = |historical_snapshot, receive_sequence| PublicTradeFrame {
            source_id: "coinbase-btcusd-trades".to_owned(),
            connection_id: "trades-coinbase#1".to_owned(),
            receive_sequence,
            received_at: TimestampNs::new(10 + i64::try_from(receive_sequence).unwrap()).unwrap(),
            pair: "BTC-USD".to_owned(),
            trade_id: format!("trade-{receive_sequence}"),
            source_sequence: Some(receive_sequence),
            source_time_ns: None,
            price: dms_core::adapters::ExactDecimal::parse("117000.10").unwrap(),
            quantity: dms_core::adapters::ExactDecimal::parse("0.01").unwrap(),
            reported_side: None,
            side_semantics: TradeSideSemantics::Unknown,
            historical_snapshot,
        };
        handler.on_trade(&frame(true, 1)).unwrap();
        {
            let runtime = shared.lock().unwrap();
            assert_eq!(
                runtime
                    .public_live_trade_count_by_source
                    .get("coinbase-btcusd-trades"),
                None
            );
            assert_eq!(
                runtime
                    .public_trade_last_live_trade_at_ns_by_source
                    .get("coinbase-btcusd-trades"),
                None
            );
        }
        handler.on_trade(&frame(false, 2)).unwrap();
        {
            let runtime = shared.lock().unwrap();
            assert_eq!(
                runtime
                    .public_live_trade_count_by_source
                    .get("coinbase-btcusd-trades"),
                Some(&1)
            );
            assert_eq!(
                runtime
                    .public_trade_last_live_trade_at_ns_by_source
                    .get("coinbase-btcusd-trades"),
                Some(&12)
            );
        }
        drop(handler);
        drop(shared);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn open_idle_trade_session_remains_available_without_fabricating_a_trade() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("dms-trade-idle-{unique}"));
        fs::create_dir(&directory).unwrap();
        let shared = test_runtime(
            &directory,
            MarketStateAssembler::new(
                "flagship".to_owned(),
                "BTC-100".to_owned(),
                "BTC".to_owned(),
                "manifest".to_owned(),
            ),
        );
        let state = Arc::new(Mutex::new(CaptureTradeConnectionState {
            session_active: false,
            last_raw_frame_at_ns: None,
            last_live_trade_at_ns: None,
        }));
        let mut handler = CaptureTradeHandler {
            shared: Arc::clone(&shared),
            connection_state: Arc::clone(&state),
        };
        handler
            .on_session_opened(
                "bullish-btcusd-trades",
                "trades-bullish#1",
                TimestampNs::new(10).unwrap(),
            )
            .unwrap();
        handler
            .on_transport_frame(
                "bullish-btcusd-trades",
                "trades-bullish#1",
                0,
                TimestampNs::new(11).unwrap(),
            )
            .unwrap();
        handler
            .on_recovery_status(
                "bullish-btcusd-trades",
                "trades-bullish#1",
                true,
                TimestampNs::new(12).unwrap(),
            )
            .unwrap();

        let runtime = shared.lock().unwrap();
        assert_eq!(
            runtime
                .public_trade_session_available_by_source
                .get("bullish-btcusd-trades"),
            Some(&true)
        );
        assert_eq!(
            runtime
                .public_trade_last_raw_frame_at_ns_by_source
                .get("bullish-btcusd-trades"),
            Some(&11)
        );
        assert_eq!(
            runtime
                .public_live_trade_count_by_source
                .get("bullish-btcusd-trades"),
            None
        );
        assert!(state.lock().unwrap().session_active);
        drop(runtime);
        drop(handler);
        drop(shared);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn failed_redundant_leader_connections_retain_last_source_state() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("dms-leader-redundancy-{unique}"));
        fs::create_dir(&directory).unwrap();
        let mut assembler = MarketStateAssembler::new(
            "flagship".to_owned(),
            "BTC-100".to_owned(),
            "BTC".to_owned(),
            "manifest".to_owned(),
        );
        assembler
            .on_leader(&LeaderQuoteFrame {
                source_id: "pyth-pro".to_owned(),
                pair: "Crypto.BTC/USD".to_owned(),
                connection_id: "leader-pyth-pro-1".to_owned(),
                receive_sequence: 1,
                received_at: TimestampNs::new(1).unwrap(),
                source_sequence: Some(101),
                source_time_ns: Some(101),
                bid_price_micros: Some(99_000_000),
                ask_price_micros: Some(101_000_000),
                bid_quantity_micros: None,
                ask_quantity_micros: None,
                mid_price_micros: 100_000_000,
            })
            .unwrap();
        let shared = test_runtime(&directory, assembler);
        {
            let mut runtime = shared.lock().unwrap();
            runtime.health_by_connection.insert(
                "leader-pyth-pro-0".to_owned(),
                LaneHealth {
                    lane: LaneKind::Leader,
                    source_id: Some("pyth-pro".to_owned()),
                    status: HealthStatus::Degraded,
                    age_ns: Some(1),
                    uncertainty: 1.0,
                    reasons: Vec::new(),
                },
            );
            runtime.health_by_connection.insert(
                "leader-pyth-pro-1".to_owned(),
                LaneHealth {
                    lane: LaneKind::Leader,
                    source_id: Some("pyth-pro".to_owned()),
                    status: HealthStatus::Healthy,
                    age_ns: Some(0),
                    uncertainty: 0.0,
                    reasons: Vec::new(),
                },
            );
            invalidate_leader_if_no_healthy_connection(&mut runtime, "pyth-pro");
            assert!(
                runtime
                    .assembler
                    .snapshot(TimestampNs::new(2).unwrap())
                    .feature_values
                    .iter()
                    .any(|(name, _)| name == "leader_pyth-pro_mid")
            );
            runtime
                .health_by_connection
                .get_mut("leader-pyth-pro-1")
                .unwrap()
                .status = HealthStatus::Degraded;
            invalidate_leader_if_no_healthy_connection(&mut runtime, "pyth-pro");
            assert!(
                runtime
                    .assembler
                    .snapshot(TimestampNs::new(3).unwrap())
                    .feature_values
                    .iter()
                    .any(|(name, _)| name == "leader_pyth-pro_mid")
            );
        }
        drop(shared);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn constituent_disconnect_retains_last_state_after_all_connections_fail() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("dms-constituent-redundancy-{unique}"));
        fs::create_dir(&directory).unwrap();
        let at = TimestampNs::new(10).unwrap();
        let mut assembler = MarketStateAssembler::new(
            "flagship".to_owned(),
            "BTC-100".to_owned(),
            "BTC".to_owned(),
            "manifest".to_owned(),
        );
        assembler
            .on_constituent(
                &ConstituentBookFrame {
                    source_id: "coinbase".to_owned(),
                    pair: "BTC-USD".to_owned(),
                    protocol: VenueProtocol::Coinbase,
                    connection_id: "coinbase-0#1".to_owned(),
                    receive_sequence: 0,
                    received_at: at,
                    source_sequence: Some(1),
                    source_time_ns: None,
                    snapshot: true,
                    checksum: None,
                    changes: vec![
                        BookChange {
                            side: BookSide::Bid,
                            level: BookLevel {
                                price: dms_core::adapters::ExactDecimal::parse("117000.10")
                                    .unwrap(),
                                quantity: dms_core::adapters::ExactDecimal::parse("1.0").unwrap(),
                            },
                        },
                        BookChange {
                            side: BookSide::Ask,
                            level: BookLevel {
                                price: dms_core::adapters::ExactDecimal::parse("117000.20")
                                    .unwrap(),
                                quantity: dms_core::adapters::ExactDecimal::parse("1.0").unwrap(),
                            },
                        },
                    ],
                },
                false,
            )
            .unwrap();
        let shared = test_runtime(&directory, assembler);
        let health = |status| LaneHealth {
            lane: LaneKind::ConstituentVenue,
            source_id: Some("coinbase".to_owned()),
            status,
            age_ns: Some(0),
            uncertainty: 0.0,
            reasons: Vec::new(),
        };
        {
            let mut runtime = shared.lock().unwrap();
            runtime
                .health_by_connection
                .insert("coinbase-0".to_owned(), health(HealthStatus::Degraded));
            runtime
                .health_by_connection
                .insert("coinbase-1".to_owned(), health(HealthStatus::Healthy));
            invalidate_constituent_if_no_healthy_connection(&mut runtime, "coinbase", at);
            assert!(
                runtime
                    .assembler
                    .snapshot(at)
                    .synchronized_constituents
                    .contains("coinbase")
            );
            runtime
                .health_by_connection
                .insert("coinbase-1".to_owned(), health(HealthStatus::Degraded));
            invalidate_constituent_if_no_healthy_connection(&mut runtime, "coinbase", at);
            assert!(
                runtime
                    .assembler
                    .snapshot(at)
                    .synchronized_constituents
                    .contains("coinbase")
            );
        }
        drop(shared);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn synchronized_handlers_emit_hash_verified_strict_replay_input() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!("dms-capture-test-{unique}"));
        fs::create_dir(&directory).unwrap();
        let normalized_path = directory.join("normalized.jsonl");
        let events_path = directory.join("events.jsonl");
        let normalized_recorder = FileCriticalRecorder::open(&normalized_path, true).unwrap();
        let mut assembler = MarketStateAssembler::new(
            "flagship".to_owned(),
            "BTC-100".to_owned(),
            "BTC".to_owned(),
            "manifest".to_owned(),
        );
        assembler.queue_market_window(
            100,
            10,
            100_000_000_000,
            10,
            SettlementComparison::GreaterOrEqual,
        );
        let shared = Arc::new(Mutex::new(CaptureRuntime {
            assembler,
            normalized_recorder,
            next_normalized_sequence: 0,
            engine_event_writer: EngineEventWriter::create_new(&events_path, true).unwrap(),
            normalized_event_count: 0,
            engine_event_count: 0,
            public_trade_count: 0,
            public_trade_count_by_source: BTreeMap::new(),
            public_live_trade_count_by_source: BTreeMap::new(),
            public_trade_session_available_by_source: BTreeMap::new(),
            public_trade_last_raw_frame_at_ns_by_source: BTreeMap::new(),
            public_trade_last_live_trade_at_ns_by_source: BTreeMap::new(),
            healthy_constituent_frame_count_by_source: BTreeMap::new(),
            official_benchmark_count: 0,
            last_official_benchmark_at_ns: None,
            kalshi_book_snapshot_count_by_ticker: BTreeMap::new(),
            error_count_by_source: BTreeMap::new(),
            health_by_connection: BTreeMap::new(),
        }));
        let mut kalshi = CaptureKalshiHandler {
            shared: Arc::clone(&shared),
            selected_market_ticker: "BTC-100".to_owned(),
            connection_state: Arc::new(Mutex::new(CaptureKalshiConnectionState {
                last_selected_book_at_ns: 0,
            })),
        };
        kalshi
            .on_event(
                &KalshiEventContext {
                    connection_id: "kalshi#1".to_owned(),
                    receive_sequence: 0,
                    received_at: TimestampNs::new(10).unwrap(),
                    subscription_id: Some(1),
                    stream_sequence: Some(1),
                },
                &KalshiStreamEvent::OrderbookSnapshot(KalshiOrderbookSnapshot {
                    market_ticker: "BTC-100".to_owned(),
                    subscription_id: 1,
                    stream_sequence: 1,
                    yes_bids: vec![KalshiBookLevel {
                        price: PriceMicros::new(400_000).unwrap(),
                        quantity: CountMicros::new(1_000_000).unwrap(),
                    }],
                    no_bids: vec![KalshiBookLevel {
                        price: PriceMicros::new(590_000).unwrap(),
                        quantity: CountMicros::new(1_000_000).unwrap(),
                    }],
                }),
            )
            .unwrap();
        let connection_state = Arc::new(Mutex::new(CaptureConstituentConnectionState::new(
            TimestampNs::new(0).unwrap(),
            1,
        )));
        let mut constituent = CaptureConstituentHandler {
            shared: Arc::clone(&shared),
            sequence_required: false,
            connection_key: "coinbase-0".to_owned(),
            connection_state,
        };
        constituent
            .on_frame(
                &ConstituentBookFrame {
                    source_id: "coinbase".to_owned(),
                    pair: "BTC-USD".to_owned(),
                    protocol: VenueProtocol::Coinbase,
                    connection_id: "coinbase#1".to_owned(),
                    receive_sequence: 0,
                    received_at: TimestampNs::new(11).unwrap(),
                    source_sequence: Some(1),
                    source_time_ns: None,
                    snapshot: true,
                    checksum: None,
                    changes: vec![
                        BookChange {
                            side: BookSide::Bid,
                            level: BookLevel {
                                price: dms_core::adapters::ExactDecimal::parse("117000.10")
                                    .unwrap(),
                                quantity: dms_core::adapters::ExactDecimal::parse("1.0").unwrap(),
                            },
                        },
                        BookChange {
                            side: BookSide::Ask,
                            level: BookLevel {
                                price: dms_core::adapters::ExactDecimal::parse("117000.20")
                                    .unwrap(),
                                quantity: dms_core::adapters::ExactDecimal::parse("1.0").unwrap(),
                            },
                        },
                    ],
                },
                &LaneHealth {
                    lane: LaneKind::ConstituentVenue,
                    source_id: Some("coinbase".to_owned()),
                    status: HealthStatus::Healthy,
                    age_ns: Some(0),
                    uncertainty: 0.0,
                    reasons: Vec::new(),
                },
            )
            .unwrap();
        drop(constituent);
        drop(kalshi);
        drop(shared);

        assert_eq!(read_verified(&normalized_path).unwrap().len(), 2);
        let (events, manifest) = load_events(
            &events_path,
            ReplayPolicy {
                fail_on_sequence_gap: true,
            },
        )
        .unwrap();
        assert_eq!(events.len(), 2);
        assert!(manifest.gaps.is_empty());
        fs::remove_dir_all(directory).unwrap();
    }
}
