use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, TryLockError, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dms_core::config::{
    CredentialsSource, LeaderAuthentication, PublicTradeAdapterConfig, RuntimeConfig,
};
use dms_core::coordinator::{CoordinatorError, EngineEvent, FlagshipCoordinator};
use dms_core::execution::WriteBudget;
use dms_core::flagship_strategy::TargetSizing;
use dms_core::kalshi::{
    DiscoveredMarketContract, FleetWriteLease, KalshiCredentials, LiveKalshiGateway,
    OwnedLeaseKillGuard, SelfTradePrevention, SystemMillisClock,
};
use dms_core::kalshi_stream::{
    AuthenticatedKalshiStream, KalshiEventContext, KalshiEventHandler, KalshiStreamError,
    KalshiStreamEvent,
};
use dms_core::leader_stream::{
    LeaderConnectionAuthentication, LeaderFrameHandler, LeaderQuoteFrame, LeaderSourceSupervisor,
    LeaderStreamError,
};
use dms_core::lifecycle::{
    Capability, HardFaultKind, LifecycleController, LifecycleError, LifecycleTransition,
    PrerequisiteSnapshot,
};
use dms_core::prediction_stream::{
    GeminiPredictionReferenceSupervisor, PredictionBookFrame, PredictionBookHandler,
    PredictionStreamError,
};
use dms_core::recorder::{
    CompressedDecisionRecorder, CriticalRecorder, FileCriticalRecorder, JournalPayload,
    NormalizedEventRecord, RecorderError, read_terminal_evidence,
};
use dms_core::replay::{EngineEventWriter, ReplayCaptureError};
use dms_core::state_assembler::{
    AssemblerJournalFact, AssemblerSnapshot, AssemblyError, MarketStateAssembler,
};
use dms_core::trade_stream::{
    PublicTradeFrame, PublicTradeHandler, PublicTradeStreamError, PublicTradeSupervisor,
};
use dms_core::transport::{
    FrameProcessingGate, NormalizedFrameHandler, ReceiveClock, SourceIdentity, SourceSupervisor,
    SystemReceiveClock, TransportError, frame_processing_gate,
};
use dms_domain::{
    DecisionRecord, EngineMode, GatewayState, HealthStatus, LaneHealth, OperatorCommand,
    ProbabilityPpm, ReasonFact, ReasonScope, TimestampNs,
};
use dms_math::FlagshipMathEngine;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::live_sink::{LiveDecisionSink, LiveOperationalSnapshot, LiveSinkError};
use crate::manifest_identity::source_manifest_id;
use crate::preflight::{
    BoundMathConfig, PreflightError, validate_bound_config, validate_config,
    validate_math_config_at,
};
use crate::replay_mode::{fee_schedule, flat_position};

// Raw source, execution, lifecycle, and run-index journals retain the configured
// stable-storage synchronization. These deterministic derivatives flush every
// record but avoid an additional physical disk barrier per market event; they
// can be rebuilt from the synchronously durable raw evidence after a crash.
const DERIVED_JOURNAL_SYNC_EACH_RECORD: bool = false;
const KALSHI_RAW_SYNC_INTERVAL: Duration = Duration::from_millis(100);

type Gateway = LiveKalshiGateway<SystemMillisClock>;
type Sink = LiveDecisionSink<Gateway, FileCriticalRecorder, OwnedLeaseKillGuard>;
type Coordinator = FlagshipCoordinator<FlagshipMathEngine, CompressedDecisionRecorder, Sink>;

struct SharedRuntime {
    assembler: MarketStateAssembler,
    coordinator: Coordinator,
    lifecycle: LifecycleController,
    lifecycle_recorder: FileCriticalRecorder,
    normalized_recorder: FileCriticalRecorder,
    next_normalized_sequence: u64,
    engine_event_writer: EngineEventWriter,
    prerequisite_truth: LivePrerequisiteTruth,
    kalshi_subscription_acknowledgements: BTreeSet<(u64, String)>,
    risk_reduction_authorized: bool,
    decision_count: u64,
    last_decision: Option<DecisionRecord>,
    transport_health_by_connection: BTreeMap<String, LaneHealth>,
    kalshi_public_recovery_started_at_ns: Option<i64>,
    kalshi_public_valid_frames_since_failure: u64,
    kalshi_public_recovery_window_ns: i64,
}

struct LiveWorkerGuard {
    stop: Arc<AtomicBool>,
    shared: Arc<Mutex<SharedRuntime>>,
    shutdown_attempted: bool,
}

impl LiveWorkerGuard {
    fn try_disable_new_writes(&self) -> bool {
        match self.shared.try_lock() {
            Ok(mut runtime) => runtime.coordinator.sink_mut().disable_new_writes(),
            Err(TryLockError::Poisoned(error)) => error
                .into_inner()
                .coordinator
                .sink_mut()
                .disable_new_writes(),
            Err(TryLockError::WouldBlock) => return false,
        }
        true
    }

    fn signal_shutdown(&self) {
        self.stop.store(true, Ordering::Release);
        let _ = self.try_disable_new_writes();
    }

    fn shutdown_and_wait(&mut self) -> Result<(), LiveModeError> {
        self.shutdown_attempted = true;
        let deadline = Instant::now() + Duration::from_secs(5);
        self.stop.store(true, Ordering::Release);
        let writes_disabled = loop {
            if self.try_disable_new_writes() {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        if !writes_disabled {
            return Err(LiveModeError::Handler(
                "live worker shutdown timed out waiting to disable writes; the stop flag remains set"
                    .to_owned(),
            ));
        }
        while Arc::strong_count(&self.shared) > 2 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(25));
        }
        let remaining_owners = Arc::strong_count(&self.shared).saturating_sub(2);
        if remaining_owners > 0 {
            return Err(LiveModeError::Handler(format!(
                "live worker shutdown timed out with {remaining_owners} runtime owner(s) still active; writes remain disabled"
            )));
        }
        Ok(())
    }
}

impl Drop for LiveWorkerGuard {
    fn drop(&mut self) {
        if !self.shutdown_attempted {
            self.signal_shutdown();
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[allow(clippy::struct_excessive_bools)]
struct LivePrerequisiteTruth {
    market_selected: bool,
    market_rules_valid: bool,
    fee_schedule_resolved: bool,
    position_reconciled: bool,
    gateway_can_manage_exposure: bool,
    critical_recorder_usable: bool,
    write_credentials_available: bool,
    kalshi_critical_subscriptions_ready: bool,
}

#[derive(Debug, Clone)]
pub struct LiveRunRequest {
    pub runtime_config_path: PathBuf,
    /// Exact UI-bound runtime value. CLI callers leave this `None` and load the
    /// reviewed file; the desktop supplies `Some` to avoid configuration drift.
    pub bound_runtime_config: Option<RuntimeConfig>,
    pub math_config_path: PathBuf,
    /// Exact parsed-and-hashed math value authorized at desktop CONNECT. The
    /// live worker reclassifies this same value at its own receive clock and
    /// never rereads a potentially changed file.
    pub bound_math_config: Option<BoundMathConfig>,
    pub market_ticker: String,
    pub series_ticker: String,
    pub market_end_ns: i64,
    pub final_averaging_window_ns: i64,
    pub target_micros: i64,
    pub final_observation_count: u32,
    /// The market's verified comparison operator between the settlement
    /// statistic and the target. `VERIFY AT BUILD` against the live market
    /// descriptor; never assumed.
    pub settlement_comparison: dms_math::settlement::SettlementComparison,
    pub arm_acknowledgement: String,
    pub start_acknowledgement: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LiveRunReport {
    pub strategy_id: String,
    pub market_ticker: String,
    pub config_fingerprint: String,
    pub math_config_sha256: String,
    pub lifecycle_state: String,
    pub decisions: u64,
    pub stop_reason: String,
    pub critical_journal_directory: PathBuf,
    pub was_started: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveConnectionPhase {
    Connecting,
    Connected,
    PrerequisitesReady,
    Armed,
    Live,
    Stopping,
    Stopped,
    Faulted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveBtcPriceSource {
    KalshiPyth,
    PublicMesh,
    OfficialRelay,
}

/// Read-only market facts copied from the supervisor's already-built assembler snapshot.
///
/// This payload exists solely for presentation. Building it performs no source I/O,
/// model evaluation, or trading calculation, and the webview may sample it behind the
/// engine without affecting decision timing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LiveMarketTelemetry {
    pub observed_at_ns: i64,
    pub receive_sequence: u64,
    pub instant_btc_price_micros: Option<i64>,
    pub instant_btc_source: Option<LiveBtcPriceSource>,
    pub kalshi_pyth_btc_price_micros: Option<i64>,
    pub public_mesh_btc_price_micros: Option<i64>,
    pub official_btc_price_micros: Option<i64>,
    pub kalshi_yes_bid_micros: Option<i64>,
    pub kalshi_yes_ask_micros: Option<i64>,
    pub healthy_constituents: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct LiveSessionStatus {
    pub phase: LiveConnectionPhase,
    pub lifecycle_state: GatewayState,
    pub prerequisites: Option<PrerequisiteSnapshot>,
    pub credentials_loaded: bool,
    pub gateway_attached: bool,
    pub coordinator_attached: bool,
    pub writes_attached: bool,
    pub finished: bool,
    pub new_risk_allowed: bool,
    pub reduction_allowed: bool,
    pub decisions: u64,
    pub operational: Option<LiveOperationalSnapshot>,
    pub market_telemetry: Option<LiveMarketTelemetry>,
    pub resolved_contract: Option<DiscoveredMarketContract>,
    pub transport_health: Vec<LaneHealth>,
    pub last_decision: Option<DecisionRecord>,
    pub config_fingerprint: Option<String>,
    pub market_ticker: String,
    pub last_error: Option<String>,
}

impl LiveSessionStatus {
    fn connecting(market_ticker: String) -> Self {
        Self {
            phase: LiveConnectionPhase::Connecting,
            lifecycle_state: GatewayState::Dormant,
            prerequisites: None,
            credentials_loaded: false,
            gateway_attached: false,
            coordinator_attached: false,
            writes_attached: false,
            finished: false,
            new_risk_allowed: false,
            reduction_allowed: false,
            decisions: 0,
            operational: None,
            market_telemetry: None,
            resolved_contract: None,
            transport_health: Vec::new(),
            last_decision: None,
            config_fingerprint: None,
            market_ticker,
            last_error: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveControlCommand {
    Arm { acknowledgement: String },
    Start { acknowledgement: String },
    Stop,
    EngageKill { confirmation: String },
    RequestRecovery { code: String },
}

#[derive(Debug, Error)]
pub enum LiveControlError {
    #[error("the live supervisor command channel is closed")]
    Closed,
}

#[derive(Default)]
struct LiveProcessControl {
    halt_requested: AtomicBool,
    kill_confirmation: Mutex<Option<String>>,
    recovery_code: Mutex<Option<String>>,
}

pub struct LiveSessionHandle {
    command_tx: mpsc::Sender<String>,
    status: Arc<Mutex<LiveSessionStatus>>,
    process_control: Arc<LiveProcessControl>,
}

impl LiveSessionHandle {
    pub fn command(&self, command: LiveControlCommand) -> Result<(), LiveControlError> {
        match &command {
            LiveControlCommand::Stop => {
                self.process_control
                    .halt_requested
                    .store(true, Ordering::Release);
            }
            LiveControlCommand::EngageKill { confirmation } => {
                match self.process_control.kill_confirmation.lock() {
                    Ok(mut pending) => *pending = Some(confirmation.clone()),
                    Err(error) => *error.into_inner() = Some(confirmation.clone()),
                }
                self.process_control
                    .halt_requested
                    .store(true, Ordering::Release);
            }
            LiveControlCommand::RequestRecovery { code } => {
                match self.process_control.recovery_code.lock() {
                    Ok(mut pending) => *pending = Some(code.clone()),
                    Err(error) => *error.into_inner() = Some(code.clone()),
                }
                return Ok(());
            }
            LiveControlCommand::Arm { .. } | LiveControlCommand::Start { .. } => {}
        }
        let command = match command {
            LiveControlCommand::Arm { acknowledgement } => format!("ARM {acknowledgement}"),
            LiveControlCommand::Start { acknowledgement } => format!("START {acknowledgement}"),
            LiveControlCommand::Stop => "STOP".to_owned(),
            LiveControlCommand::EngageKill { confirmation } => format!("KILL {confirmation}"),
            LiveControlCommand::RequestRecovery { code } => format!("RECOVER {code}"),
        };
        self.command_tx
            .send(command)
            .map_err(|_| LiveControlError::Closed)
    }

    pub fn status(&self) -> LiveSessionStatus {
        self.status
            .lock()
            .map_or_else(|error| error.into_inner().clone(), |status| status.clone())
    }
}

#[derive(Debug, Error)]
pub enum LiveModeError {
    #[error("live preflight failed: {0}")]
    Preflight(#[from] PreflightError),
    #[error("runtime configuration mode must be live")]
    WrongMode,
    #[error("operator acknowledgement does not match configuration")]
    AcknowledgementMismatch,
    #[error("credential descriptor failed: {0}")]
    CredentialDescriptor(String),
    #[error("gateway failed: {0}")]
    Gateway(#[from] dms_core::execution::GatewayError),
    #[error("execution sink failed: {0}")]
    Sink(#[from] LiveSinkError),
    #[error("execution control failed: {0}")]
    Execution(#[from] dms_core::execution::ExecutionError),
    #[error("recorder failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("replayable engine-event capture failed: {0}")]
    ReplayCapture(#[from] ReplayCaptureError),
    #[error("lifecycle failed: {0}")]
    Lifecycle(#[from] LifecycleError),
    #[error("mathematical engine failed: {0}")]
    Math(#[from] dms_math::MathError),
    #[error("transport construction failed: {0}")]
    Transport(#[from] TransportError),
    #[error("Kalshi stream construction failed: {0}")]
    KalshiStream(#[from] KalshiStreamError),
    #[error("leader stream construction failed: {0}")]
    LeaderStream(#[from] LeaderStreamError),
    #[error("prediction reference stream construction failed: {0}")]
    PredictionStream(#[from] PredictionStreamError),
    #[error("public trade stream construction failed: {0}")]
    PublicTradeStream(#[from] PublicTradeStreamError),
    #[error("live handler failed: {0}")]
    Handler(String),
    #[error("operator input failed: {0}")]
    Input(#[from] std::io::Error),
    #[error("system clock failed: {0}")]
    Clock(String),
    #[error("live prerequisite failed: {0}")]
    Prerequisite(String),
    #[error("requested math config path {requested} does not match the CONNECT-bound path {bound}")]
    BoundMathPathMismatch { requested: PathBuf, bound: PathBuf },
}

#[derive(Debug, Error)]
enum HandlerError {
    #[error("shared runtime lock was poisoned")]
    Poisoned,
    #[error("state assembly failed: {0}")]
    Assembly(#[from] AssemblyError),
    #[error("coordinator failed: {0}")]
    Coordinator(#[from] CoordinatorError),
    #[error("execution sink failed: {0}")]
    Sink(#[from] LiveSinkError),
    #[error("a critical Kalshi WebSocket subscription failed")]
    CriticalKalshiSubscription,
    #[error("private Kalshi frame omitted required subaccount {expected}")]
    PrivateSubaccountMissing { expected: u32 },
    #[error("normalized evidence recording failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("replayable engine-event recording failed: {0}")]
    ReplayCapture(#[from] ReplayCaptureError),
}

#[derive(Clone)]
struct ConstituentHandler {
    shared: Arc<Mutex<SharedRuntime>>,
    sequence_required: bool,
    connection_key: String,
    connection_state: Arc<Mutex<ConstituentConnectionState>>,
}

#[derive(Debug)]
struct ConstituentConnectionState {
    last_frame_at_ns: i64,
    recovery_valid_frames: u64,
    valid_frames_since_failure: u64,
    transport_failed: bool,
}

impl ConstituentConnectionState {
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

impl NormalizedFrameHandler for ConstituentHandler {
    type Error = HandlerError;

    fn on_frame(
        &mut self,
        frame: &dms_core::adapters::ConstituentBookFrame,
        health: &LaneHealth,
    ) -> Result<(), Self::Error> {
        let connection_recovered = self
            .connection_state
            .lock()
            .map_err(|_| HandlerError::Poisoned)?
            .observe_valid_frame(frame.received_at);
        let mut runtime = self.shared.lock().map_err(|_| HandlerError::Poisoned)?;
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
        update_transport_health(&mut runtime, &self.connection_key, effective_health.clone());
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
struct LeaderHandler {
    shared: Arc<Mutex<SharedRuntime>>,
    connection_key: String,
    connection_state: Arc<Mutex<LeaderConnectionState>>,
    recovery_valid_frames: u64,
    access_expires_at_ns: Option<i64>,
    lane_stop: Arc<AtomicBool>,
}

#[derive(Debug)]
struct LeaderConnectionState {
    last_frame_at_ns: i64,
    valid_frames_since_failure: u64,
    transport_failed: bool,
    last_source_sequence: Option<u64>,
    last_source_time_ns: Option<i64>,
}

impl LeaderConnectionState {
    fn new(observed_at: TimestampNs) -> Self {
        Self {
            last_frame_at_ns: observed_at.raw(),
            valid_frames_since_failure: 0,
            transport_failed: true,
            last_source_sequence: None,
            last_source_time_ns: None,
        }
    }

    fn mark_transport_failed(&mut self) {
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
struct TradeHandler {
    shared: Arc<Mutex<SharedRuntime>>,
    connection_key: String,
}

impl PublicTradeHandler for TradeHandler {
    type Error = HandlerError;

    fn on_recovery_status(
        &mut self,
        source_id: &str,
        _connection_id: &str,
        complete: bool,
        received_at: TimestampNs,
    ) -> Result<(), Self::Error> {
        let mut runtime = self.shared.lock().map_err(|_| HandlerError::Poisoned)?;
        update_transport_health(
            &mut runtime,
            &self.connection_key,
            LaneHealth {
                lane: dms_domain::LaneKind::PublicTrade,
                source_id: Some(source_id.to_owned()),
                status: if complete {
                    HealthStatus::Healthy
                } else {
                    HealthStatus::Recovering
                },
                age_ns: Some(0),
                uncertainty: if complete { 0.0 } else { 1.0 },
                reasons: Vec::new(),
            },
        );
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
        let mut runtime = self.shared.lock().map_err(|_| HandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            &frame.source_id,
            &frame.connection_id,
            frame.receive_sequence,
            frame.received_at,
            "public_trade",
            serde_json::to_value(frame).map_err(RecorderError::Json)?,
        )?;
        let event = runtime.assembler.on_public_trade(frame)?;
        record_assembler_journal_facts(&mut runtime, frame.received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }
}

struct LeaderWatchdogEvaluation {
    health: LaneHealth,
    expired: bool,
    stale: bool,
}

impl LeaderFrameHandler for LeaderHandler {
    type Error = HandlerError;

    fn on_frame(&mut self, frame: &LeaderQuoteFrame) -> Result<(), Self::Error> {
        let mut connection_state = self
            .connection_state
            .lock()
            .map_err(|_| HandlerError::Poisoned)?;
        if self
            .access_expires_at_ns
            .is_some_and(|expires_at| frame.received_at.raw() >= expires_at)
        {
            self.lane_stop.store(true, Ordering::Release);
            connection_state.mark_transport_failed();
            let mut runtime = self.shared.lock().map_err(|_| HandlerError::Poisoned)?;
            update_transport_health(
                &mut runtime,
                &self.connection_key,
                excluded_leader_health(
                    &frame.source_id,
                    frame.received_at,
                    "leader_access_expired",
                    "renew qualifying access or remove the optional source",
                ),
            );
            invalidate_leader_if_no_healthy_connection(&mut runtime, &frame.source_id);
            return Ok(());
        }
        let Some(valid_frames) = connection_state.observe_unique_frame(frame) else {
            return Ok(());
        };
        let recovered = valid_frames >= self.recovery_valid_frames;
        if recovered {
            connection_state.transport_failed = false;
        }
        let mut runtime = self.shared.lock().map_err(|_| HandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            &frame.source_id,
            &frame.connection_id,
            frame.receive_sequence,
            frame.received_at,
            "leader_quote",
            serde_json::to_value(frame).map_err(RecorderError::Json)?,
        )?;
        update_transport_health(
            &mut runtime,
            &self.connection_key,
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
                reasons: (!recovered)
                    .then(|| {
                        leader_reason(
                            "leader_recovering",
                            &frame.source_id,
                            frame.received_at,
                            Some(valid_frames as f64),
                            Some(self.recovery_valid_frames as f64),
                            "receive the configured number of consecutive valid frames",
                            valid_frames,
                            1,
                        )
                    })
                    .into_iter()
                    .collect(),
            },
        );
        let event = runtime.assembler.on_leader(frame)?;
        record_assembler_journal_facts(&mut runtime, frame.received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct PredictionHandler {
    shared: Arc<Mutex<SharedRuntime>>,
}

impl PredictionBookHandler for PredictionHandler {
    type Error = HandlerError;

    fn on_frame(&mut self, frame: &PredictionBookFrame) -> Result<(), Self::Error> {
        let mut runtime = self.shared.lock().map_err(|_| HandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            &frame.source_id,
            &frame.connection_id,
            frame.receive_sequence,
            frame.received_at,
            "prediction_market_book",
            serde_json::to_value(frame).map_err(RecorderError::Json)?,
        )?;
        update_transport_health(
            &mut runtime,
            &frame.connection_id,
            LaneHealth {
                lane: dms_domain::LaneKind::PredictionMarket,
                source_id: Some(frame.source_id.clone()),
                status: HealthStatus::Healthy,
                age_ns: Some(0),
                uncertainty: 0.0,
                reasons: Vec::new(),
            },
        );
        let event = runtime.assembler.on_prediction_market(frame)?;
        record_assembler_journal_facts(&mut runtime, frame.received_at)?;
        if let Some(event) = event {
            commit_engine_event(&mut runtime, &event)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct KalshiHandler {
    shared: Arc<Mutex<SharedRuntime>>,
    market_ticker: String,
    expected_subaccount: u32,
    transport_activity_ns: Arc<AtomicI64>,
}

impl KalshiEventHandler for KalshiHandler {
    type Error = HandlerError;

    #[allow(clippy::too_many_lines)]
    fn on_event(
        &mut self,
        context: &KalshiEventContext,
        event: &KalshiStreamEvent,
    ) -> Result<(), Self::Error> {
        let received_at = context.received_at;
        self.transport_activity_ns
            .store(received_at.raw(), Ordering::Release);
        let mut runtime = self.shared.lock().map_err(|_| HandlerError::Poisoned)?;
        record_normalized(
            &mut runtime,
            "kalshi",
            &context.connection_id,
            context.receive_sequence,
            received_at,
            kalshi_event_type(event),
            serde_json::to_value(event).map_err(RecorderError::Json)?,
        )?;
        if kalshi_selected_book_event(event, &self.market_ticker) {
            update_transport_health(
                &mut runtime,
                "kalshi",
                LaneHealth {
                    lane: dms_domain::LaneKind::KalshiBook,
                    source_id: Some("kalshi".to_owned()),
                    status: HealthStatus::Healthy,
                    age_ns: Some(0),
                    uncertainty: 0.0,
                    reasons: Vec::new(),
                },
            );
        }
        let mut execution_update_id = None;
        match event {
            KalshiStreamEvent::Subscribed(value) => {
                if let Some(subscription) = kalshi_subscription_identity(value) {
                    let was_ready = runtime
                        .prerequisite_truth
                        .kalshi_critical_subscriptions_ready;
                    runtime
                        .kalshi_subscription_acknowledgements
                        .insert(subscription.clone());
                    let subscriptions_ready = critical_kalshi_subscriptions_ready(
                        &runtime.kalshi_subscription_acknowledgements,
                    );
                    if subscriptions_ready && !was_ready {
                        runtime.prerequisite_truth.position_reconciled = false;
                        runtime.prerequisite_truth.gateway_can_manage_exposure = false;
                        runtime.coordinator.sink_mut().disable_new_writes();
                        runtime
                            .coordinator
                            .sink_mut()
                            .reconcile_exchange_truth_from_rest(&self.market_ticker, received_at)?;
                        runtime.prerequisite_truth.position_reconciled = true;
                        runtime.prerequisite_truth.gateway_can_manage_exposure = true;
                    }
                    runtime
                        .prerequisite_truth
                        .kalshi_critical_subscriptions_ready = subscriptions_ready;
                    if subscription == (5, "trade".to_owned()) {
                        runtime.kalshi_public_recovery_started_at_ns = Some(received_at.raw());
                        runtime.kalshi_public_valid_frames_since_failure = 0;
                        update_transport_health(
                            &mut runtime,
                            "kalshi-public",
                            LaneHealth {
                                lane: dms_domain::LaneKind::PublicTrade,
                                source_id: Some("kalshi-public".to_owned()),
                                status: HealthStatus::Recovering,
                                age_ns: None,
                                uncertainty: 0.5,
                                reasons: Vec::new(),
                            },
                        );
                        if let Some(status_event) = runtime.assembler.on_public_trade_status(
                            "kalshi-public",
                            false,
                            received_at,
                        )? {
                            commit_engine_event(&mut runtime, &status_event)?;
                        }
                    }
                }
            }
            KalshiStreamEvent::ProtocolError(value) => {
                if kalshi_subscription_id(value) == Some(4) {
                    update_transport_health(
                        &mut runtime,
                        "kalshi-pyth",
                        excluded_leader_health(
                            "kalshi-pyth:Crypto.BTC/USD",
                            received_at,
                            "kalshi_pyth_subscription_rejected",
                            "receive a successful subscription acknowledgement for the optional Kalshi Pyth channel",
                        ),
                    );
                } else if kalshi_subscription_id(value) == Some(5) {
                    runtime.kalshi_public_recovery_started_at_ns = Some(received_at.raw());
                    runtime.kalshi_public_valid_frames_since_failure = 0;
                    update_transport_health(
                        &mut runtime,
                        "kalshi-public",
                        LaneHealth {
                            lane: dms_domain::LaneKind::PublicTrade,
                            source_id: Some("kalshi-public".to_owned()),
                            status: HealthStatus::Recovering,
                            age_ns: None,
                            uncertainty: 1.0,
                            reasons: Vec::new(),
                        },
                    );
                    if let Some(status_event) = runtime.assembler.on_public_trade_status(
                        "kalshi-public",
                        false,
                        received_at,
                    )? {
                        commit_engine_event(&mut runtime, &status_event)?;
                    }
                } else {
                    runtime
                        .prerequisite_truth
                        .kalshi_critical_subscriptions_ready = false;
                    runtime.prerequisite_truth.position_reconciled = false;
                    runtime.prerequisite_truth.gateway_can_manage_exposure = false;
                    runtime.coordinator.sink_mut().disable_new_writes();
                    return Err(HandlerError::CriticalKalshiSubscription);
                }
            }
            KalshiStreamEvent::Fill(fill) if fill.market_ticker == self.market_ticker => {
                if private_subaccount_matches(fill.subaccount, self.expected_subaccount)?
                    && runtime
                        .coordinator
                        .sink_mut()
                        .apply_fill(fill, received_at)?
                {
                    execution_update_id = Some(format!("fill:{}", fill.trade_id));
                }
            }
            KalshiStreamEvent::UserOrder(order) if order.market_ticker == self.market_ticker => {
                if private_subaccount_matches(order.subaccount, self.expected_subaccount)?
                    && runtime
                        .coordinator
                        .sink_mut()
                        .apply_user_order(order, received_at)?
                {
                    execution_update_id = Some(format!("order:{}", order.exchange_order_id));
                }
            }
            KalshiStreamEvent::MarketPosition(position)
                if position.market_ticker == self.market_ticker =>
            {
                if !private_subaccount_matches(position.subaccount, self.expected_subaccount)? {
                    return Ok(());
                }
                runtime
                    .coordinator
                    .sink_mut()
                    .update_market_position(position, received_at)?;
                runtime.prerequisite_truth.position_reconciled = true;
                // The same authoritative position also feeds the mathematical
                // engine's typed inventory observation, so valuation, holding
                // peaks, and scale-in gating see live truth.
                runtime
                    .assembler
                    .queue_inventory(position.signed_position_micros);
                execution_update_id = Some("position".to_owned());
            }
            KalshiStreamEvent::PublicTrade(trade) if trade.market_ticker == self.market_ticker => {
                let was_recovering = runtime.kalshi_public_recovery_started_at_ns.is_some();
                let recovery_window_ns = runtime.kalshi_public_recovery_window_ns;
                let recovered = advance_kalshi_public_recovery(
                    runtime.kalshi_public_recovery_started_at_ns,
                    &mut runtime.kalshi_public_valid_frames_since_failure,
                    received_at.raw(),
                    recovery_window_ns,
                );
                if recovered {
                    runtime.kalshi_public_recovery_started_at_ns = None;
                }
                update_transport_health(
                    &mut runtime,
                    "kalshi-public",
                    LaneHealth {
                        lane: dms_domain::LaneKind::PublicTrade,
                        source_id: Some("kalshi-public".to_owned()),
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
                if was_recovering
                    && recovered
                    && let Some(status_event) = runtime.assembler.on_public_trade_status(
                        "kalshi-public",
                        true,
                        received_at,
                    )?
                {
                    commit_engine_event(&mut runtime, &status_event)?;
                }
            }
            KalshiStreamEvent::OptionalPublicTradeFailure { .. } => {
                runtime.kalshi_public_recovery_started_at_ns = Some(received_at.raw());
                runtime.kalshi_public_valid_frames_since_failure = 0;
                update_transport_health(
                    &mut runtime,
                    "kalshi-public",
                    LaneHealth {
                        lane: dms_domain::LaneKind::PublicTrade,
                        source_id: Some("kalshi-public".to_owned()),
                        status: HealthStatus::Recovering,
                        age_ns: None,
                        uncertainty: 1.0,
                        reasons: Vec::new(),
                    },
                );
                if let Some(status_event) =
                    runtime
                        .assembler
                        .on_public_trade_status("kalshi-public", false, received_at)?
                {
                    commit_engine_event(&mut runtime, &status_event)?;
                }
            }
            KalshiStreamEvent::OptionalPythDecodeFailure { .. } => {
                update_transport_health(
                    &mut runtime,
                    "kalshi-pyth",
                    excluded_leader_health(
                        "kalshi-pyth:Crypto.BTC/USD",
                        received_at,
                        "kalshi_pyth_decode_failure",
                        "receive a schema-valid BTC value from the optional Kalshi Pyth channel",
                    ),
                );
            }
            KalshiStreamEvent::PythValue(frame) if frame.underlying_ticker == "Crypto.BTC/USD" => {
                update_transport_health(
                    &mut runtime,
                    "kalshi-pyth",
                    LaneHealth {
                        lane: dms_domain::LaneKind::Leader,
                        source_id: Some("kalshi-pyth:Crypto.BTC/USD".to_owned()),
                        status: HealthStatus::Healthy,
                        age_ns: Some(0),
                        uncertainty: 0.0,
                        reasons: Vec::new(),
                    },
                );
            }
            _ => {}
        }
        let mut engine_event = runtime.assembler.on_kalshi(event, received_at)?;
        if let Some(update_id) = execution_update_id.as_deref() {
            if let Some(event) = engine_event.as_mut() {
                event.execution_update = true;
            } else {
                engine_event = runtime
                    .assembler
                    .on_execution_update(received_at, update_id)?;
            }
        }
        record_assembler_journal_facts(&mut runtime, received_at)?;
        if let Some(engine_event) = engine_event {
            commit_engine_event(&mut runtime, &engine_event)?;
        }
        Ok(())
    }
}

fn record_normalized(
    runtime: &mut SharedRuntime,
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
    Ok(())
}

fn record_assembler_journal_facts(
    runtime: &mut SharedRuntime,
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
    runtime: &mut SharedRuntime,
    event: &EngineEvent,
) -> Result<(), HandlerError> {
    runtime.engine_event_writer.append(event)?;
    let decisions = runtime.coordinator.on_event_batch(event)?;
    let decision_count = u64::try_from(decisions.len()).unwrap_or(u64::MAX);
    runtime.last_decision = decisions.last().cloned();
    runtime.decision_count = runtime.decision_count.saturating_add(decision_count);
    Ok(())
}

const fn kalshi_event_type(event: &KalshiStreamEvent) -> &'static str {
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

fn kalshi_selected_book_event(event: &KalshiStreamEvent, selected_ticker: &str) -> bool {
    match event {
        KalshiStreamEvent::OrderbookSnapshot(snapshot) => snapshot.market_ticker == selected_ticker,
        KalshiStreamEvent::OrderbookDelta(delta) => delta.market_ticker == selected_ticker,
        _ => false,
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialDescriptor {
    key_id: String,
    private_key_path: PathBuf,
}

pub fn run_live(request: &LiveRunRequest) -> Result<LiveRunReport, LiveModeError> {
    let command_rx = spawn_operator_input();
    let status = Arc::new(Mutex::new(LiveSessionStatus::connecting(
        request.market_ticker.clone(),
    )));
    let process_control = LiveProcessControl::default();
    run_live_with_commands(
        request,
        &command_rx,
        &status,
        false,
        &process_control,
        None,
        live_journal_run_id_ns(),
        1,
    )
}

pub fn spawn_live(request: LiveRunRequest) -> LiveSessionHandle {
    let (command_tx, command_rx) = mpsc::channel();
    let process_control = Arc::new(LiveProcessControl::default());
    let journal_run_id_ns = live_journal_run_id_ns();
    let status = Arc::new(Mutex::new(LiveSessionStatus::connecting(
        request.market_ticker.clone(),
    )));
    let thread_status = Arc::clone(&status);
    let thread_process_control = Arc::clone(&process_control);
    std::thread::spawn(move || {
        let mut rolling = false;
        let mut resume_live = false;
        let mut last_closed_report: Option<LiveRunReport> = None;
        let mut retired_market_ticker: Option<String> = None;
        let mut live_attempt_sequence = 0_u64;
        let result = loop {
            if rolling
                && thread_process_control
                    .halt_requested
                    .load(Ordering::Acquire)
            {
                let mut report = last_closed_report
                    .take()
                    .expect("rolling begins only after a completed market report");
                let terminal_event = if let Some(confirmation) =
                    take_kill_confirmation(&thread_process_control)
                {
                    if let Err(error) = engage_rollover_kill(&request, &confirmation) {
                        break Err(error);
                    }
                    "operator KILL during contract rollover".clone_into(&mut report.stop_reason);
                    "run_killed"
                } else {
                    "operator STOP during contract rollover".clone_into(&mut report.stop_reason);
                    "run_stopped"
                };
                if let Err(error) = record_run_terminal(&report, terminal_event) {
                    break Err(error);
                }
                break Ok(report);
            }
            live_attempt_sequence = live_attempt_sequence.saturating_add(1);
            let outcome = run_live_with_commands(
                &request,
                &command_rx,
                &thread_status,
                resume_live,
                &thread_process_control,
                retired_market_ticker.as_deref(),
                journal_run_id_ns,
                live_attempt_sequence,
            );
            match outcome {
                Ok(report) if report.stop_reason.starts_with("market end") => {
                    rolling = true;
                    resume_live = report.was_started;
                    retired_market_ticker = Some(report.market_ticker.clone());
                    last_closed_report = Some(report);
                    let mut current = lock_status(&thread_status);
                    current.phase = LiveConnectionPhase::Connecting;
                    current.lifecycle_state = GatewayState::Dormant;
                    current.prerequisites = None;
                    current.finished = false;
                    current.new_risk_allowed = false;
                    current.reduction_allowed = false;
                    current.writes_attached = false;
                    current.operational = None;
                    current.market_telemetry = None;
                    current.resolved_contract = None;
                    current.transport_health.clear();
                    current.last_decision = None;
                    current.market_ticker = format!("DISCOVERING {}", request.series_ticker);
                    current.last_error = Some(
                        "contract closed; discovering and binding the next active market"
                            .to_owned(),
                    );
                    drop(current);
                    std::thread::sleep(Duration::from_millis(250));
                }
                Err(error) if rolling && rollover_error_is_retryable(&error) => {
                    let mut current = lock_status(&thread_status);
                    current.phase = LiveConnectionPhase::Connecting;
                    current.finished = false;
                    current.last_error = Some(format!("contract rollover retry: {error}"));
                    drop(current);
                    std::thread::sleep(Duration::from_secs(1));
                }
                other => break other,
            }
        };
        let mut current = lock_status(&thread_status);
        match result {
            Ok(report) => {
                current.phase = LiveConnectionPhase::Stopped;
                current.lifecycle_state = GatewayState::Dormant;
                current.decisions = report.decisions;
                current.credentials_loaded = false;
                current.gateway_attached = false;
                current.coordinator_attached = false;
                current.new_risk_allowed = false;
                current.reduction_allowed = false;
                current.writes_attached = false;
                current.finished = true;
                current.last_error = None;
            }
            Err(error) => {
                current.phase = LiveConnectionPhase::Faulted;
                current.lifecycle_state = GatewayState::Faulted;
                current.credentials_loaded = false;
                current.gateway_attached = false;
                current.coordinator_attached = false;
                current.new_risk_allowed = false;
                current.reduction_allowed = false;
                current.writes_attached = false;
                current.finished = true;
                current.last_error = Some(error.to_string());
            }
        }
    });
    LiveSessionHandle {
        command_tx,
        status,
        process_control,
    }
}

fn rollover_error_is_retryable(error: &LiveModeError) -> bool {
    match error {
        LiveModeError::Gateway(dms_core::execution::GatewayError::Transport(_)) => true,
        LiveModeError::Gateway(dms_core::execution::GatewayError::Rejected(message)) => {
            message.contains("HTTP 429")
        }
        LiveModeError::Gateway(dms_core::execution::GatewayError::Schema(message)) => {
            message.starts_with("no active, fully bound market exists for series")
                || message.starts_with("active market is still the retired rollover contract")
        }
        _ => false,
    }
}

fn require_distinct_rollover_market(
    discovered_market_ticker: &str,
    retired_market_ticker: Option<&str>,
) -> Result<(), dms_core::execution::GatewayError> {
    if retired_market_ticker == Some(discovered_market_ticker) {
        return Err(dms_core::execution::GatewayError::Schema(format!(
            "active market is still the retired rollover contract {discovered_market_ticker}"
        )));
    }
    Ok(())
}

fn live_journal_run_id_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos())
}

fn live_journal_run_directory(journal_root_directory: &Path, journal_run_id_ns: u128) -> PathBuf {
    journal_root_directory.join(format!("run-{journal_run_id_ns}-{}", std::process::id()))
}

fn live_journal_segment_directory(
    journal_run_directory: &Path,
    market_ticker: &str,
    live_attempt_sequence: u64,
) -> PathBuf {
    journal_run_directory.join(format!(
        "segment-{live_attempt_sequence:04}-{}",
        sanitize(market_ticker)
    ))
}

fn critical_journal_inventory(journal_directory: &Path) -> (Vec<serde_json::Value>, Vec<String>) {
    let mut errors = Vec::new();
    let mut paths = match fs::read_dir(journal_directory) {
        Ok(entries) => entries
            .filter_map(|entry| match entry {
                Ok(value) => Some(value.path()),
                Err(error) => {
                    errors.push(error.to_string());
                    None
                }
            })
            .collect::<Vec<_>>(),
        Err(error) => return (Vec::new(), vec![error.to_string()]),
    };
    paths.sort();
    let mut inventory = Vec::new();
    for path in paths {
        let Some(file_name) = path.file_name().and_then(|value| value.to_str()) else {
            continue;
        };
        if path.extension().and_then(|value| value.to_str()) != Some("jsonl")
            || file_name.starts_with("engine-events-")
        {
            continue;
        }
        match read_terminal_evidence(&path) {
            Ok(terminal) => inventory.push(serde_json::json!({
                "file_name": file_name,
                "record_count": terminal.record_count,
                "terminal_hash": terminal.terminal_hash,
                "hash_scope": "terminal_envelope",
            })),
            Err(error) => errors.push(format!("{file_name}: {error}")),
        }
    }
    (inventory, errors)
}

fn record_run_terminal(report: &LiveRunReport, event: &str) -> Result<(), LiveModeError> {
    let mut index = FileCriticalRecorder::open(
        report.critical_journal_directory.join("segments.jsonl"),
        true,
    )?;
    index.append(
        now_timestamp()?,
        JournalPayload::Manifest(serde_json::json!({
            "event": event,
            "market_ticker": report.market_ticker,
            "lifecycle_state": report.lifecycle_state,
            "decisions": report.decisions,
            "stop_reason": report.stop_reason,
            "was_started": report.was_started,
        })),
    )?;
    Ok(())
}

fn take_kill_confirmation(control: &LiveProcessControl) -> Option<String> {
    match control.kill_confirmation.lock() {
        Ok(mut pending) => pending.take(),
        Err(error) => error.into_inner().take(),
    }
}

fn take_recovery_code(control: &LiveProcessControl) -> Option<String> {
    match control.recovery_code.lock() {
        Ok(mut pending) => pending.take(),
        Err(error) => error.into_inner().take(),
    }
}

fn rollover_lead_ns(configured: u64, rest_timeout_ns: u64) -> i64 {
    const HANDOFF_BUFFER_NS: u64 = 1_000_000_000;
    let bounded_exchange_round_trip = rest_timeout_ns
        .saturating_mul(2)
        .saturating_add(HANDOFF_BUFFER_NS);
    configured
        .max(bounded_exchange_round_trip)
        .min(i64::MAX as u64) as i64
}

fn engage_rollover_kill(request: &LiveRunRequest, confirmation: &str) -> Result<(), LiveModeError> {
    let (config, _) = match request.bound_runtime_config.clone() {
        Some(config) => validate_bound_config(config, request.runtime_config_path.clone())?,
        None => validate_config(&request.runtime_config_path)?,
    };
    if confirmation != config.operator_acknowledgements.engage_kill {
        return Err(LiveModeError::AcknowledgementMismatch);
    }
    let config_directory = request
        .runtime_config_path
        .parent()
        .unwrap_or_else(|| Path::new("."));
    let kill_path = resolve_relative(config_directory, &config.kill_switch_config.file_path);
    engage_kill_file(&kill_path)
}

#[allow(clippy::too_many_lines)]
fn run_live_with_commands(
    request: &LiveRunRequest,
    command_rx: &mpsc::Receiver<String>,
    status: &Arc<Mutex<LiveSessionStatus>>,
    resume_live: bool,
    process_control: &LiveProcessControl,
    retired_market_ticker: Option<&str>,
    journal_run_id_ns: u128,
    live_attempt_sequence: u64,
) -> Result<LiveRunReport, LiveModeError> {
    validate_live_request(request)?;
    let (config, config_report) = match request.bound_runtime_config.clone() {
        Some(config) => validate_bound_config(config, request.runtime_config_path.clone())?,
        None => validate_config(&request.runtime_config_path)?,
    };
    if config.mode != EngineMode::Live {
        return Err(LiveModeError::WrongMode);
    }
    if request.arm_acknowledgement != config.operator_acknowledgements.arm
        || request.start_acknowledgement != config.operator_acknowledgements.start
    {
        return Err(LiveModeError::AcknowledgementMismatch);
    }
    if !config
        .market_series_filters
        .iter()
        .any(|series| series == &request.series_ticker)
    {
        return Err(LiveModeError::Prerequisite(
            "selected series is absent from the reviewed exact-match series allowlist".to_owned(),
        ));
    }
    let live_clock = now_timestamp()?.raw();
    let math_binding = resolve_live_math_binding(request, live_clock)?;
    let (math_config, math_report) = math_binding.into_parts();
    let math_config_sha256 = math_report.sha256;
    validate_operator_grids(&config, &math_config)?;
    let kalshi_public_recovery_window_ns = math_config
        .public_trade
        .as_ref()
        .map_or(1_000_000_000, |public_trade| public_trade.feature_window_ns);
    // Finish pure mathematical construction before acquiring a writer lease,
    // reading credentials, or attaching any exchange authority.
    let model = FlagshipMathEngine::new(math_config)?;
    let config_directory = request
        .runtime_config_path
        .parent()
        .unwrap_or_else(|| Path::new("."));
    let journal_root_directory =
        resolve_relative(config_directory, &config.critical_journal_config.directory);
    fs::create_dir_all(&journal_root_directory)?;

    let lease_path = resolve_relative(
        config_directory,
        &config.kalshi_execution_policy.writer_lease_path,
    );
    let kill_path = resolve_relative(config_directory, &config.kill_switch_config.file_path);
    if kill_path.exists() {
        return Err(LiveModeError::Prerequisite(format!(
            "kill file is engaged at {}",
            kill_path.display()
        )));
    }
    let lease = FleetWriteLease::acquire(&lease_path)?;
    let write_guard = lease.owned_kill_guard(&kill_path);
    let credentials =
        load_credentials(config_directory, &config.kalshi_credentials_source, &lease)?;
    let gateway = LiveKalshiGateway::activate_after_lease(
        config.kalshi_rest_endpoint.url.clone(),
        config.kalshi_execution_policy.approved_rest_host.clone(),
        lease,
        credentials.clone(),
        SystemMillisClock,
        Duration::from_nanos(config.kalshi_execution_policy.rest_timeout_ns.get()),
        config.kalshi_execution_policy.subaccount,
        config.kalshi_execution_policy.exchange_index,
        SelfTradePrevention::from(config.kalshi_execution_policy.self_trade_prevention),
    )?;
    let discovered = gateway.discover_active_market(&request.series_ticker)?;
    require_distinct_rollover_market(&discovered.market_ticker, retired_market_ticker)?;
    lock_status(status).resolved_contract = Some(discovered.clone());
    let mut resolved_request = request.clone();
    resolved_request
        .market_ticker
        .clone_from(&discovered.market_ticker);
    resolved_request
        .series_ticker
        .clone_from(&discovered.series_ticker);
    resolved_request.market_end_ns = discovered.market_close_ns;
    resolved_request.final_averaging_window_ns = discovered.final_averaging_window_ns;
    resolved_request.target_micros = discovered.target_micros;
    resolved_request.final_observation_count = discovered.final_observation_count;
    resolved_request.settlement_comparison = discovered.comparison;
    let request = &resolved_request;
    let journal_run_directory =
        live_journal_run_directory(&journal_root_directory, journal_run_id_ns);
    {
        let mut current = lock_status(status);
        current.market_ticker.clone_from(&request.market_ticker);
    }
    let bootstrap = gateway.bootstrap_snapshot(&request.market_ticker, &request.series_ticker)?;
    let bootstrap_at = now_timestamp()?;
    validate_bootstrap(&config, &bootstrap, bootstrap_at, request.market_end_ns)?;
    fs::create_dir_all(&journal_run_directory)?;
    let journal_directory = live_journal_segment_directory(
        &journal_run_directory,
        &request.market_ticker,
        live_attempt_sequence,
    );
    fs::create_dir(&journal_directory)?;
    let mut live_run_index = FileCriticalRecorder::open(
        journal_run_directory.join("segments.jsonl"),
        config.critical_journal_config.sync_each_record,
    )?;

    let endpoint_costs = bootstrap.endpoint_costs;
    let budget = WriteBudget::token_bucket(
        bootstrap.api_limits.write.refill_rate,
        bootstrap.api_limits.write.bucket_capacity,
        config
            .cancel_reserve_policy
            .reserved_write_tokens
            .get()
            .max(endpoint_costs.cancel),
    )?;
    let execution_recorder = FileCriticalRecorder::open(
        journal_directory.join("execution.jsonl"),
        config.critical_journal_config.sync_each_record,
    )?;
    let mut sink = LiveDecisionSink::new(
        gateway,
        execution_recorder,
        write_guard,
        budget,
        endpoint_costs,
        bootstrap.market_rules.clone(),
        fee_schedule(&config),
        config.aggregate_exposure_limits.maximum_open_and_pending,
        config.position_limits.maximum_yes,
        config.position_limits.maximum_no,
        config.order_size_policy.minimum,
        config.order_size_policy.maximum,
        config.order_size_policy.increment,
        config.order_size_policy.preferred_full_scale_funds_micros,
        // Q_op is the strategy scale dial. The only cash boundary at the final
        // sink is the exchange-reported available account balance, refreshed
        // at bootstrap; the profile's capital field is not a second cap.
        bootstrap.balance.available_balance_micros,
        i64::try_from(config.maker_quote_lifecycle_config.maximum_rest_ns.get())
            .map_err(|_| LiveModeError::Prerequisite("maximum rest time exceeds i64".to_owned()))?,
        i64::try_from(config.exit_continuation_config.maximum_holding_ns.get()).map_err(|_| {
            LiveModeError::Prerequisite("maximum holding time exceeds i64".to_owned())
        })?,
        i64::try_from(
            config
                .maker_quote_lifecycle_config
                .cancel_before_valid_until_ns
                .get(),
        )
        .map_err(|_| {
            LiveModeError::Prerequisite("maker cancellation lead exceeds i64".to_owned())
        })?,
        config.maker_quote_lifecycle_config.cancel_on_impulse_change,
        bootstrap_at,
        config.loss_and_drawdown_limits.maximum_loss_micros,
        config.loss_and_drawdown_limits.maximum_drawdown_micros,
        bootstrap.position.signed_position_micros,
        bootstrap.position.position_cost_micros,
        bootstrap.position.fees_paid_micros,
        bootstrap.position.realized_pnl_micros,
    )?;
    let now = now_timestamp()?;
    let coordinator_recorder = CompressedDecisionRecorder::open(
        journal_directory.join("decisions.jsonl"),
        DERIVED_JOURNAL_SYNC_EACH_RECORD,
    )?;
    let mut assembler = MarketStateAssembler::new(
        config.strategy_id.clone(),
        request.market_ticker.clone(),
        request.series_ticker.clone(),
        source_manifest_id(&config_report.manifests),
    );
    let mut feature_age_limits = config
        .source_age_limits
        .nanoseconds_by_source
        .iter()
        .map(|(source, limit)| (source.clone(), limit.get()))
        .collect::<BTreeMap<_, _>>();
    feature_age_limits.extend(
        config
            .optional_leader_adapter_config_by_source
            .iter()
            .map(|(source, adapter)| (source.clone(), adapter.maximum_age_ns.get())),
    );
    feature_age_limits.extend(
        config
            .public_trade_adapter_config_by_source
            .iter()
            .map(|(source, adapter)| (source.clone(), adapter.maximum_transport_age_ns.get())),
    );
    if let Some(kalshi_age) = feature_age_limits.get("kalshi").copied() {
        feature_age_limits.insert("kalshi-public".to_owned(), kalshi_age);
        feature_age_limits.insert("kalshi-pyth:Crypto.BTC/USD".to_owned(), kalshi_age);
    }
    assembler.configure_freshness(
        feature_age_limits,
        config.relay_alignment_config.maximum_age_ns.get(),
    );
    assembler.queue_discovered_market_contract(&discovered);
    let prerequisite_truth = LivePrerequisiteTruth {
        market_selected: true,
        market_rules_valid: true,
        fee_schedule_resolved: true,
        position_reconciled: true,
        gateway_can_manage_exposure: true,
        critical_recorder_usable: true,
        write_credentials_available: true,
        kalshi_critical_subscriptions_ready: false,
    };
    let initial_prerequisites = prerequisites(
        prerequisite_truth,
        false,
        false,
        sink.orders_reconciled(),
        sink.orders_reconciled(),
        sink.cancel_capacity_available(),
    );
    let lifecycle = LifecycleController::new(
        initial_prerequisites,
        config.operator_acknowledgements.arm.clone(),
        config.operator_acknowledgements.start.clone(),
        config.operator_acknowledgements.engage_kill.clone(),
        now,
    );
    let lifecycle_recorder = FileCriticalRecorder::open(
        journal_directory.join("lifecycle.jsonl"),
        config.critical_journal_config.sync_each_record,
    )?;
    let normalized_recorder = FileCriticalRecorder::open(
        journal_directory.join("normalized-events.jsonl"),
        DERIVED_JOURNAL_SYNC_EACH_RECORD,
    )?;
    let next_normalized_sequence = normalized_recorder.next_sequence();
    let engine_event_writer = EngineEventWriter::create_new(
        journal_directory.join(format!("engine-events-{}.jsonl", now.raw())),
        DERIVED_JOURNAL_SYNC_EACH_RECORD,
    )?;
    let coordinator = FlagshipCoordinator::new_with_sources(
        config.strategy_id.clone(),
        EngineMode::Live,
        config_report.config_fingerprint.clone(),
        model,
        coordinator_recorder,
        sink,
        flat_position(&config),
        TargetSizing {
            preferred_full_scale_funds_micros: config
                .order_size_policy
                .preferred_full_scale_funds_micros,
            minimum_order: config.order_size_policy.minimum,
            maximum_order: config.order_size_policy.maximum,
            quantity_increment: config.order_size_policy.increment,
        },
        config.flagship_source_ids(),
    );
    let shared = Arc::new(Mutex::new(SharedRuntime {
        assembler,
        coordinator,
        lifecycle,
        lifecycle_recorder,
        normalized_recorder,
        next_normalized_sequence,
        engine_event_writer,
        prerequisite_truth,
        kalshi_subscription_acknowledgements: BTreeSet::new(),
        risk_reduction_authorized: false,
        decision_count: 0,
        last_decision: None,
        transport_health_by_connection: BTreeMap::new(),
        kalshi_public_recovery_started_at_ns: None,
        kalshi_public_valid_frames_since_failure: 0,
        kalshi_public_recovery_window_ns,
    }));
    live_run_index.append(
        bootstrap_at,
        JournalPayload::Manifest(serde_json::json!({
            "event": "segment_started",
            "attempt_sequence": live_attempt_sequence,
            "market_ticker": request.market_ticker,
            "predecessor_market_ticker": retired_market_ticker,
            "segment_directory": journal_directory,
        })),
    )?;
    {
        let mut current = lock_status(status);
        current.phase = LiveConnectionPhase::Connected;
        current.credentials_loaded = true;
        current.gateway_attached = true;
        current.coordinator_attached = true;
        current.writes_attached = true;
        current.config_fingerprint = Some(config_report.config_fingerprint.clone());
    }
    let stop = Arc::new(AtomicBool::new(false));
    let mut worker_guard = LiveWorkerGuard {
        stop: Arc::clone(&stop),
        shared: Arc::clone(&shared),
        shutdown_attempted: false,
    };
    let processing_gate = frame_processing_gate();
    let (fatal_tx, fatal_rx) = mpsc::channel::<String>();
    let outcome = (|| {
        spawn_constituents(
            &config,
            &journal_directory,
            &shared,
            &stop,
            &fatal_tx,
            &processing_gate,
            now,
        )?;
        spawn_public_trades(
            &config,
            &journal_directory,
            &shared,
            &stop,
            &fatal_tx,
            &processing_gate,
        )?;
        spawn_leaders(
            &config,
            config_directory,
            &journal_directory,
            &shared,
            &stop,
            &fatal_tx,
            &processing_gate,
            now,
        )?;
        spawn_gemini_prediction_reference(
            &config,
            &journal_directory,
            &shared,
            &stop,
            &fatal_tx,
            &processing_gate,
        );
        spawn_kalshi(
            &config,
            &request.market_ticker,
            credentials,
            &journal_directory,
            &shared,
            &stop,
            fatal_tx,
            &processing_gate,
        )?;
        supervise(
            &config,
            request,
            &journal_directory,
            &kill_path,
            &shared,
            &processing_gate,
            &stop,
            &fatal_rx,
            command_rx,
            config_report.config_fingerprint,
            math_config_sha256,
            status,
            resume_live,
            process_control,
        )
    })();
    let outcome = match worker_guard.shutdown_and_wait() {
        Ok(()) => outcome,
        Err(error) => Err(error),
    };
    let terminal_at = now_timestamp()?;
    let (mut journal_inventory, mut inventory_errors) =
        critical_journal_inventory(&journal_directory);
    match lock_runtime(&shared) {
        Ok(runtime) => {
            let engine_events = &runtime.engine_event_writer;
            let file_name = engine_events
                .path()
                .file_name()
                .and_then(|value| value.to_str())
                .unwrap_or("engine-events.jsonl");
            journal_inventory.push(serde_json::json!({
                "file_name": file_name,
                "record_count": engine_events.record_count(),
                "terminal_hash": engine_events.sha256(),
                "hash_scope": "whole_file_sha256",
            }));
        }
        Err(error) => inventory_errors.push(error.to_string()),
    }
    if !inventory_errors.is_empty() {
        let outcome_error = outcome.as_ref().err().map_or_else(
            || "critical journal inventory failed".to_owned(),
            ToString::to_string,
        );
        live_run_index.append(
            terminal_at,
            JournalPayload::Manifest(serde_json::json!({
                "event": "segment_failed",
                "attempt_sequence": live_attempt_sequence,
                "market_ticker": request.market_ticker,
                "segment_directory": journal_directory,
                "error": outcome_error,
                "critical_journals": journal_inventory,
                "inventory_errors": inventory_errors,
            })),
        )?;
        return Err(LiveModeError::Prerequisite(
            "critical journal inventory could not be finalized".to_owned(),
        ));
    }
    match outcome {
        Ok(mut report) => {
            live_run_index.append(
                terminal_at,
                JournalPayload::Manifest(serde_json::json!({
                    "event": "segment_completed",
                    "attempt_sequence": live_attempt_sequence,
                    "market_ticker": report.market_ticker,
                    "segment_directory": journal_directory,
                    "lifecycle_state": report.lifecycle_state,
                    "decisions": report.decisions,
                    "stop_reason": report.stop_reason,
                    "was_started": report.was_started,
                    "critical_journals": journal_inventory,
                })),
            )?;
            report.critical_journal_directory = journal_run_directory;
            Ok(report)
        }
        Err(error) => {
            live_run_index.append(
                terminal_at,
                JournalPayload::Manifest(serde_json::json!({
                    "event": "segment_failed",
                    "attempt_sequence": live_attempt_sequence,
                    "market_ticker": request.market_ticker,
                    "segment_directory": journal_directory,
                    "error": error.to_string(),
                    "critical_journals": journal_inventory,
                })),
            )?;
            Err(error)
        }
    }
}

fn resolve_live_math_binding(
    request: &LiveRunRequest,
    live_clock_ns: i64,
) -> Result<BoundMathConfig, LiveModeError> {
    let binding = match request.bound_math_config.clone() {
        Some(binding) => binding,
        None => validate_math_config_at(&request.math_config_path, Some(live_clock_ns))?,
    };
    validate_live_math_binding_identity(&request.math_config_path, &binding.report().config_path)?;
    Ok(binding)
}

fn validate_live_math_binding_identity(
    requested_path: &Path,
    bound_path: &Path,
) -> Result<(), LiveModeError> {
    if requested_path != bound_path {
        return Err(LiveModeError::BoundMathPathMismatch {
            requested: requested_path.to_path_buf(),
            bound: bound_path.to_path_buf(),
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn supervise(
    config: &RuntimeConfig,
    request: &LiveRunRequest,
    journal_directory: &Path,
    kill_path: &Path,
    shared: &Arc<Mutex<SharedRuntime>>,
    processing_gate: &FrameProcessingGate,
    stop: &Arc<AtomicBool>,
    fatal_rx: &mpsc::Receiver<String>,
    command_rx: &mpsc::Receiver<String>,
    config_fingerprint: String,
    math_config_sha256: String,
    status: &Arc<Mutex<LiveSessionStatus>>,
    resume_live: bool,
    process_control: &LiveProcessControl,
) -> Result<LiveRunReport, LiveModeError> {
    let mut started = false;
    let mut shutdown_reason: Option<String> = None;
    let mut next_flatten_attempt_ns = 0_i64;
    let mut market_closed_while_nonflat = false;
    let rollover_at_ns = request.market_end_ns.saturating_sub(rollover_lead_ns(
        config
            .settlement_carry_config
            .force_reduce_before_close_ns
            .get(),
        config.kalshi_execution_policy.rest_timeout_ns.get(),
    ));
    let stop_reason;
    loop {
        if shutdown_reason.is_none() && kill_path.exists() {
            let now = now_timestamp()?;
            let mut runtime = lock_runtime(shared)?;
            runtime.coordinator.sink_mut().disable_new_writes();
            let transition = runtime.lifecycle.engage_hard_fault(
                HardFaultKind::OperatorKill,
                now,
                "operator kill file was observed by the supervisor",
            );
            record_transition(&mut runtime, &transition)?;
            shutdown_reason = Some("operator kill file".to_owned());
        }
        if shutdown_reason.is_none()
            && let Ok(error) = fatal_rx.try_recv()
        {
            let now = now_timestamp()?;
            let mut runtime = lock_runtime(shared)?;
            runtime.coordinator.sink_mut().disable_new_writes();
            runtime.prerequisite_truth.gateway_can_manage_exposure = false;
            runtime.prerequisite_truth.critical_recorder_usable = false;
            let transition = runtime.lifecycle.engage_hard_fault(
                HardFaultKind::GatewayUnavailableForExposure,
                now,
                &format!("transport task failed: {error}"),
            );
            record_transition(&mut runtime, &transition)?;
            shutdown_reason = Some(format!("fatal transport: {error}"));
        }
        let now = now_timestamp()?;
        if let Some(confirmation) = take_kill_confirmation(process_control) {
            process_control
                .halt_requested
                .store(false, Ordering::Release);
            let mut runtime = lock_runtime(shared)?;
            match runtime
                .lifecycle
                .command(&OperatorCommand::EngageKill { confirmation }, now)
            {
                Ok(Some(transition)) => {
                    runtime.coordinator.sink_mut().disable_new_writes();
                    record_transition(&mut runtime, &transition)?;
                    if !kill_path.exists() {
                        engage_kill_file(kill_path)?;
                    }
                    shutdown_reason = Some("operator KILL".to_owned());
                    synchronize_sink_entitlements(&mut runtime);
                    clear_status_error(status);
                }
                Ok(None) => {}
                Err(error) => {
                    synchronize_sink_entitlements(&mut runtime);
                    set_status_error(status, format!("KILL declined: {error}"));
                }
            }
        } else if shutdown_reason.is_none()
            && process_control.halt_requested.swap(false, Ordering::AcqRel)
        {
            let mut runtime = lock_runtime(shared)?;
            runtime.coordinator.sink_mut().disable_new_writes();
            if started
                && let Some(transition) = runtime.lifecycle.command(&OperatorCommand::Stop, now)?
            {
                record_transition(&mut runtime, &transition)?;
            }
            shutdown_reason = Some("operator STOP".to_owned());
            synchronize_sink_entitlements(&mut runtime);
            clear_status_error(status);
        }
        if let Some(code) = take_recovery_code(process_control) {
            attempt_live_recovery(
                config,
                request,
                shared,
                status,
                &code,
                &mut started,
                &mut shutdown_reason,
            )?;
        }
        {
            let (_processing_guard, mut runtime) =
                lock_supervisor_runtime(processing_gate, shared)?;
            let snapshot = runtime.assembler.snapshot(now);
            runtime
                .coordinator
                .sink_mut()
                .update_executable_quotes(snapshot.quotes.as_ref());
            let clock_valid =
                clock_within_envelope(config, snapshot.last_kalshi_matching_engine_ts_ms, now);
            let book_valid = snapshot.quotes.is_some();
            let orders_reconciled = runtime.coordinator.sink().orders_reconciled();
            let cancel_capacity_reserved =
                runtime.coordinator.sink_mut().cancel_capacity_available();
            let prerequisite = prerequisites(
                runtime.prerequisite_truth,
                book_valid,
                clock_valid,
                orders_reconciled,
                orders_reconciled,
                cancel_capacity_reserved,
            );
            if !started {
                if let Some(transition) = runtime
                    .lifecycle
                    .evaluate_prerequisites(prerequisite.clone(), now)
                {
                    record_transition(&mut runtime, &transition)?;
                }
            }
            synchronize_sink_entitlements(&mut runtime);
            publish_runtime_status(status, &runtime, prerequisite.clone(), &snapshot);
            if resume_live
                && !started
                && shutdown_reason.is_none()
                && runtime.lifecycle.snapshot().state == GatewayState::PrerequisitesReady
            {
                if let Some(armed) = runtime.lifecycle.command(
                    &OperatorCommand::Arm {
                        acknowledgement: request.arm_acknowledgement.clone(),
                    },
                    now,
                )? {
                    record_transition(&mut runtime, &armed)?;
                }
                runtime.risk_reduction_authorized = true;
                if let Some(starting) = runtime.lifecycle.command(
                    &OperatorCommand::Start {
                        acknowledgement: request.start_acknowledgement.clone(),
                    },
                    now,
                )? {
                    record_transition(&mut runtime, &starting)?;
                }
                let live = runtime.lifecycle.mark_started(now)?;
                record_transition(&mut runtime, &live)?;
                synchronize_sink_entitlements(&mut runtime);
                started = true;
                clear_status_error(status);
            }
            let lifecycle_snapshot = runtime.lifecycle.snapshot();
            if shutdown_reason.is_none() && now.raw() >= rollover_at_ns {
                runtime.coordinator.sink_mut().disable_new_writes();
                if started
                    && let Some(transition) =
                        runtime.lifecycle.command(&OperatorCommand::Stop, now)?
                {
                    record_transition(&mut runtime, &transition)?;
                }
                synchronize_sink_entitlements(&mut runtime);
                shutdown_reason = Some("market end rollover boundary".to_owned());
            }
            if shutdown_reason.is_none() {
                match runtime.coordinator.sink_mut().cancel_due_maker_quotes(now) {
                    Ok(true) => {
                        let execution_at = now_timestamp()?;
                        if let Some(event) = runtime
                            .assembler
                            .on_execution_update(execution_at, "maker-expiry-cancel")
                            .map_err(|error| LiveModeError::Handler(error.to_string()))?
                        {
                            commit_engine_event(&mut runtime, &event)
                                .map_err(|error| LiveModeError::Handler(error.to_string()))?;
                        }
                    }
                    Ok(false) => {}
                    Err(error) => {
                        runtime.coordinator.sink_mut().disable_new_writes();
                        let transition = runtime.lifecycle.engage_hard_fault(
                            HardFaultKind::UnreconciledOrders,
                            now,
                            &format!("due maker quote could not be cancelled: {error}"),
                        );
                        record_transition(&mut runtime, &transition)?;
                        shutdown_reason = Some("maker quote cancellation failure".to_owned());
                    }
                }
            }
            if shutdown_reason.is_none()
                && started
                && lifecycle_snapshot.state == dms_domain::GatewayState::Faulted
            {
                shutdown_reason = Some("hard prerequisite fault".to_owned());
            }
            if let Some(reason) = shutdown_reason.as_ref()
                && now.raw() >= next_flatten_attempt_ns
            {
                next_flatten_attempt_ns = now.raw().saturating_add(1_000_000_000);
                if !runtime.coordinator.sink().risk_reduction_entitled() {
                    stop.store(true, Ordering::Release);
                    stop_reason = format!("{reason}; stopped before ARM without exchange writes");
                    break;
                }
                if let Err(error) = runtime
                    .coordinator
                    .sink_mut()
                    .reconcile_position_from_rest(&request.market_ticker, now)
                {
                    eprintln!(
                        "position reconciliation retry pending before risk reduction ({reason}): {error}"
                    );
                }
                if let Err(error) = runtime.coordinator.sink_mut().flatten_once(now) {
                    eprintln!("risk-reduction retry pending ({reason}): {error}");
                }
                if !market_closed_while_nonflat
                    && now.raw() >= request.market_end_ns
                    && !runtime.coordinator.sink().is_flat()
                {
                    market_closed_while_nonflat = true;
                    let transition = runtime.lifecycle.engage_hard_fault(
                        HardFaultKind::ExposureLimit,
                        now,
                        "market closed while strategy-owned exposure remained non-flat",
                    );
                    record_transition(&mut runtime, &transition)?;
                    eprintln!("MARKET CLOSED WHILE NON-FLAT; risk-reduction retry remains active");
                }
                if runtime.coordinator.sink().is_flat()
                    && runtime.coordinator.sink().orders_reconciled()
                {
                    if runtime.lifecycle.snapshot().state == dms_domain::GatewayState::Stopping {
                        let stopped = runtime.lifecycle.mark_stopped(now)?;
                        record_transition(&mut runtime, &stopped)?;
                    }
                    publish_runtime_status(status, &runtime, prerequisite.clone(), &snapshot);
                    stop.store(true, Ordering::Release);
                    stop_reason = reason.clone();
                    break;
                }
            }
        }
        if let Ok(command) = command_rx.try_recv() {
            let normalized = command.trim();
            if shutdown_reason.is_none()
                && !started
                && let Some(acknowledgement) = command_argument(normalized, "ARM")
            {
                let now = now_timestamp()?;
                let mut runtime = lock_runtime(shared)?;
                match runtime.lifecycle.command(
                    &OperatorCommand::Arm {
                        acknowledgement: acknowledgement.to_owned(),
                    },
                    now,
                ) {
                    Ok(Some(transition)) => {
                        record_transition(&mut runtime, &transition)?;
                        runtime.risk_reduction_authorized = true;
                        synchronize_sink_entitlements(&mut runtime);
                        clear_status_error(status);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        set_status_error(status, format!("ARM declined: {error}"));
                        eprintln!("ARM declined: {error}");
                    }
                }
            }
            if shutdown_reason.is_none()
                && !started
                && let Some(acknowledgement) = command_argument(normalized, "START")
            {
                let now = now_timestamp()?;
                let mut runtime = lock_runtime(shared)?;
                match runtime.lifecycle.command(
                    &OperatorCommand::Start {
                        acknowledgement: acknowledgement.to_owned(),
                    },
                    now,
                ) {
                    Ok(Some(starting)) => {
                        record_transition(&mut runtime, &starting)?;
                        let live = runtime.lifecycle.mark_started(now)?;
                        record_transition(&mut runtime, &live)?;
                        synchronize_sink_entitlements(&mut runtime);
                        started = true;
                        clear_status_error(status);
                    }
                    Ok(None) => {}
                    Err(error) => {
                        set_status_error(status, format!("START declined: {error}"));
                        eprintln!("START declined: {error}");
                    }
                }
            }
            if shutdown_reason.is_none() && normalized.eq_ignore_ascii_case("STOP") {
                let now = now_timestamp()?;
                let mut runtime = lock_runtime(shared)?;
                runtime.coordinator.sink_mut().disable_new_writes();
                if started
                    && let Some(transition) =
                        runtime.lifecycle.command(&OperatorCommand::Stop, now)?
                {
                    record_transition(&mut runtime, &transition)?;
                    synchronize_sink_entitlements(&mut runtime);
                }
                clear_status_error(status);
                shutdown_reason = Some("operator STOP".to_owned());
            }
            if let Some(confirmation) = command_argument(normalized, "KILL") {
                let now = now_timestamp()?;
                let mut runtime = lock_runtime(shared)?;
                runtime.coordinator.sink_mut().disable_new_writes();
                match runtime.lifecycle.command(
                    &OperatorCommand::EngageKill {
                        confirmation: confirmation.to_owned(),
                    },
                    now,
                ) {
                    Ok(Some(transition)) => {
                        record_transition(&mut runtime, &transition)?;
                        synchronize_sink_entitlements(&mut runtime);
                        if !kill_path.exists() {
                            engage_kill_file(kill_path)?;
                        }
                        clear_status_error(status);
                        shutdown_reason = Some("operator KILL".to_owned());
                    }
                    Ok(None) => {}
                    Err(error) => {
                        set_status_error(status, format!("KILL declined: {error}"));
                        eprintln!("KILL declined: {error}");
                    }
                }
            }
            if let Some(code) = command_argument(normalized, "RECOVER") {
                attempt_live_recovery(
                    config,
                    request,
                    shared,
                    status,
                    code,
                    &mut started,
                    &mut shutdown_reason,
                )?;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let runtime = lock_runtime(shared)?;
    Ok(LiveRunReport {
        strategy_id: config.strategy_id.clone(),
        market_ticker: request.market_ticker.clone(),
        config_fingerprint,
        math_config_sha256,
        lifecycle_state: format!("{:?}", runtime.lifecycle.snapshot().state).to_ascii_lowercase(),
        decisions: runtime.decision_count,
        stop_reason,
        critical_journal_directory: journal_directory.to_path_buf(),
        was_started: started,
    })
}

fn attempt_live_recovery(
    config: &RuntimeConfig,
    request: &LiveRunRequest,
    shared: &Arc<Mutex<SharedRuntime>>,
    status: &Arc<Mutex<LiveSessionStatus>>,
    code: &str,
    started: &mut bool,
    shutdown_reason: &mut Option<String>,
) -> Result<(), LiveModeError> {
    let now = now_timestamp()?;
    let mut runtime = lock_runtime(shared)?;
    runtime.coordinator.sink_mut().disable_new_writes();
    match runtime
        .coordinator
        .sink_mut()
        .reconcile_exchange_truth_from_rest(&request.market_ticker, now)
    {
        Ok(())
            if runtime.coordinator.sink().is_flat()
                && runtime.coordinator.sink().orders_reconciled() =>
        {
            for fault in [
                HardFaultKind::UnreconciledOrders,
                HardFaultKind::UnreconciledPosition,
                HardFaultKind::UnknownOrderDisposition,
                HardFaultKind::ExposureLimit,
            ] {
                runtime
                    .lifecycle
                    .clear_fault_after_reconciliation(fault, now);
            }
            runtime.prerequisite_truth.position_reconciled = true;
            let recovery_snapshot = runtime.assembler.snapshot(now);
            let recovery_clock_valid = clock_within_envelope(
                config,
                recovery_snapshot.last_kalshi_matching_engine_ts_ms,
                now,
            );
            let recovery_book_valid = recovery_snapshot.quotes.is_some();
            let recovery_cancel_capacity =
                runtime.coordinator.sink_mut().cancel_capacity_available();
            let recovery_prerequisites = prerequisites(
                runtime.prerequisite_truth,
                recovery_book_valid,
                recovery_clock_valid,
                true,
                true,
                recovery_cancel_capacity,
            );
            let _ = runtime
                .lifecycle
                .evaluate_prerequisites(recovery_prerequisites, now);
            let recovery_lifecycle = runtime.lifecycle.snapshot();
            if recovery_lifecycle.state == GatewayState::Faulted
                && recovery_lifecycle.hard_faults.is_empty()
            {
                if let Some(transition) = runtime.lifecycle.command(
                    &OperatorCommand::RequestRecovery {
                        code: code.to_owned(),
                    },
                    now,
                )? {
                    record_transition(&mut runtime, &transition)?;
                }
                runtime.risk_reduction_authorized = false;
                synchronize_sink_entitlements(&mut runtime);
                *started = false;
                *shutdown_reason = None;
                clear_status_error(status);
            } else {
                set_status_error(
                    status,
                    "recovery remains blocked because the lifecycle is not faulted or a non-reconcilable hard fault remains"
                        .to_owned(),
                );
            }
        }
        Ok(()) => set_status_error(
            status,
            "recovery remains pending until the position is flat and every order is reconciled"
                .to_owned(),
        ),
        Err(error) => set_status_error(status, format!("recovery reconciliation failed: {error}")),
    }
    Ok(())
}

fn spawn_gemini_prediction_reference(
    config: &RuntimeConfig,
    journal_directory: &Path,
    shared: &Arc<Mutex<SharedRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
) {
    let Some(reference_config) = config.gemini_prediction_reference_config.clone() else {
        return;
    };
    let recorder = match FileCriticalRecorder::open(
        journal_directory.join("raw-gemini-predictions-btc-public.jsonl"),
        config.critical_journal_config.sync_each_record,
    ) {
        Ok(recorder) => recorder,
        Err(error) => {
            eprintln!("optional Gemini prediction journal unavailable: {error}");
            mark_prediction_unavailable(shared, &error.to_string());
            return;
        }
    };
    let mut supervisor = match GeminiPredictionReferenceSupervisor::new(
        reference_config.clone(),
        recorder,
        PredictionHandler {
            shared: Arc::clone(shared),
        },
    )
    .map(|supervisor| supervisor.with_processing_gate(Arc::clone(processing_gate)))
    {
        Ok(supervisor) => supervisor,
        Err(error) => {
            eprintln!("optional Gemini prediction lane unavailable: {error}");
            mark_prediction_unavailable(shared, &error.to_string());
            return;
        }
    };
    let local_stop = Arc::clone(stop);
    let worker_shared = Arc::clone(shared);
    let worker_fatal_tx = fatal_tx.clone();
    let backoff = Duration::from_nanos(reference_config.reconnect_backoff_ns.get());
    std::thread::spawn(move || {
        while !local_stop.load(Ordering::Acquire) {
            match supervisor.run_once(&local_stop) {
                Err(PredictionStreamError::Recorder(error)) => {
                    eprintln!("optional Gemini prediction journal failed: {error}");
                    mark_prediction_unavailable(&worker_shared, &error.to_string());
                    break;
                }
                Err(PredictionStreamError::Handler(error)) => {
                    let detail = format!("Gemini prediction handler failed: {error}");
                    eprintln!("{detail}");
                    let _ = worker_fatal_tx.send(detail);
                    break;
                }
                Err(error) => {
                    eprintln!("Gemini prediction reference stream reconnecting: {error}");
                    mark_prediction_unavailable(&worker_shared, &error.to_string());
                }
                Ok(disposition) => {
                    mark_prediction_unavailable(
                        &worker_shared,
                        &format!("prediction stream ended: {disposition:?}"),
                    );
                }
            }
            if !local_stop.load(Ordering::Acquire) {
                std::thread::sleep(backoff);
            }
        }
    });
}

fn mark_prediction_unavailable(shared: &Arc<Mutex<SharedRuntime>>, detail: &str) {
    let Ok(at) = now_timestamp() else {
        return;
    };
    let Ok(mut runtime) = shared.lock() else {
        return;
    };
    update_transport_health(
        &mut runtime,
        "gemini-predictions-btc-public",
        LaneHealth {
            lane: dms_domain::LaneKind::PredictionMarket,
            source_id: Some("gemini-predictions-btc-public".to_owned()),
            status: HealthStatus::Recovering,
            age_ns: None,
            uncertainty: 1.0,
            reasons: vec![leader_reason(
                "prediction_stream_unavailable",
                "gemini-predictions-btc-public",
                at,
                None,
                None,
                &format!("reconnect after: {detail}"),
                0,
                1,
            )],
        },
    );
}

#[allow(clippy::too_many_lines)]
fn spawn_constituents(
    config: &RuntimeConfig,
    journal_directory: &Path,
    shared: &Arc<Mutex<SharedRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    now: TimestampNs,
) -> Result<(), LiveModeError> {
    for (source_id, adapter) in &config.venue_adapter_config_by_constituent {
        let connection_count = config
            .source_connection_counts
            .by_source
            .get(source_id)
            .map_or(1, |count| count.get());
        for pair in &adapter.pairs {
            for connection in 0..connection_count {
                let identity = SourceIdentity {
                    source_id: source_id.clone(),
                    connection_id: format!("{}-{connection}", sanitize(source_id)),
                    protocol: adapter.protocol,
                    pair: pair.clone(),
                };
                let recorder = FileCriticalRecorder::open(
                    journal_directory.join(format!(
                        "raw-{}-{}-{connection}.jsonl",
                        sanitize(source_id),
                        sanitize(pair)
                    )),
                    config.critical_journal_config.sync_each_record,
                )?;
                let connection_key = identity.connection_id.clone();
                let connection_state = Arc::new(Mutex::new(ConstituentConnectionState::new(
                    now,
                    u64::from(adapter.recovery_valid_frames.get()),
                )));
                let handler = ConstituentHandler {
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
                let local_shared = Arc::clone(shared);
                let local_source = source_id.clone();
                let local_tx = fatal_tx.clone();
                let backoff = Duration::from_nanos(adapter.reconnect_backoff_ns.get());
                let maximum_age_ns = config
                    .source_age_limits
                    .nanoseconds_by_source
                    .get(source_id)
                    .map_or(u64::MAX, |limit| limit.get());
                std::thread::spawn(move || {
                    while !global_stop.load(Ordering::Acquire) {
                        worker_lane_stop.store(false, Ordering::Release);
                        let recovery_result = worker_gate
                            .lock()
                            .map_err(|_| "frame processing gate was poisoned".to_owned())
                            .and_then(|_guard| {
                                let at = now_timestamp().map_err(|error| error.to_string())?;
                                worker_connection_state
                                    .lock()
                                    .map_err(|_| {
                                        "constituent connection state lock was poisoned".to_owned()
                                    })?
                                    .mark_transport_failed(at);
                                let mut runtime = local_shared
                                    .lock()
                                    .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                                update_transport_health(
                                    &mut runtime,
                                    &connection_key,
                                    supervisor.lane_health(at),
                                );
                                invalidate_constituent_if_no_healthy_connection(
                                    &mut runtime,
                                    &local_source,
                                    at,
                                );
                                Ok(())
                            });
                        if let Err(error) = recovery_result {
                            let _ = local_tx.send(error);
                            break;
                        }
                        let outcome = supervisor.run_once(&worker_lane_stop);
                        if !global_stop.load(Ordering::Acquire) {
                            let reason = match &outcome {
                                Ok(disposition) => {
                                    format!("constituent session ended: {disposition:?}")
                                }
                                Err(error) => {
                                    format!("constituent session failed: {error}")
                                }
                            };
                            let result = worker_gate
                                .lock()
                                .map_err(|_| "frame processing gate was poisoned".to_owned())
                                .and_then(|_guard| {
                                    let at = now_timestamp().map_err(|error| error.to_string())?;
                                    supervisor.observe_transport_failure(at, &reason);
                                    worker_connection_state
                                        .lock()
                                        .map_err(|_| {
                                            "constituent connection state lock was poisoned"
                                                .to_owned()
                                        })?
                                        .mark_transport_failed(at);
                                    let health = supervisor.lane_health(at);
                                    let mut runtime = local_shared
                                        .lock()
                                        .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                                    mark_constituent_transport_failure(
                                        &mut runtime,
                                        &connection_key,
                                        &local_source,
                                        at,
                                        health,
                                        &reason,
                                    )
                                    .map_err(|error| error.to_string())
                                });
                            if let Err(error) = result {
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
                            Ok(_) | Err(_) => {}
                        }
                        if !global_stop.load(Ordering::Acquire) {
                            std::thread::sleep(backoff);
                        }
                    }
                });
                let monitor_stop = Arc::clone(stop);
                let monitor_lane_stop = lane_stop;
                let monitor_shared = Arc::clone(shared);
                let monitor_state = connection_state;
                let monitor_gate = Arc::clone(processing_gate);
                let monitor_source = source_id.clone();
                let monitor_connection_key = format!("{}-{connection}", sanitize(source_id));
                let monitor_tx = fatal_tx.clone();
                let monitor_interval = Duration::from_nanos(
                    maximum_age_ns
                        .saturating_div(4)
                        .clamp(25_000_000, 1_000_000_000),
                );
                std::thread::spawn(move || {
                    while !monitor_stop.load(Ordering::Acquire) {
                        if monitor_stop.load(Ordering::Acquire) {
                            monitor_lane_stop.store(true, Ordering::Release);
                            break;
                        }
                        let evaluation = monitor_gate
                            .lock()
                            .map_err(|_| "frame processing gate was poisoned".to_owned())
                            .and_then(|_guard| {
                                let at = now_timestamp().map_err(|error| error.to_string())?;
                                let mut state = monitor_state.lock().map_err(|_| {
                                    "constituent connection state lock was poisoned".to_owned()
                                })?;
                                let age_ns =
                                    at.raw().saturating_sub(state.last_frame_at_ns).max(0);
                                if u64::try_from(age_ns)
                                    .is_ok_and(|age| age <= maximum_age_ns)
                                {
                                    return Ok(false);
                                }
                                monitor_lane_stop.store(true, Ordering::Release);
                                state.mark_transport_failed(at);
                                drop(state);
                                let health = LaneHealth {
                                    lane: dms_domain::LaneKind::ConstituentVenue,
                                    source_id: Some(monitor_source.clone()),
                                    status: HealthStatus::Degraded,
                                    age_ns: Some(age_ns),
                                    uncertainty: 1.0,
                                    reasons: vec![leader_reason(
                                        "constituent_stale",
                                        &monitor_source,
                                        at,
                                        Some(
                                            Duration::from_nanos(
                                                u64::try_from(age_ns).unwrap_or(u64::MAX),
                                            )
                                            .as_secs_f64(),
                                        ),
                                        Some(Duration::from_nanos(maximum_age_ns).as_secs_f64()),
                                        "receive a fresh valid frame and satisfy the source recovery gate",
                                        0,
                                        1,
                                    )],
                                };
                                let mut runtime = monitor_shared
                                    .lock()
                                    .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                                mark_constituent_transport_failure(
                                    &mut runtime,
                                    &monitor_connection_key,
                                    &monitor_source,
                                    at,
                                    health,
                                    "constituent receive age exceeded its configured limit",
                                )
                                .map_err(|error| error.to_string())?;
                                Ok(true)
                            });
                        if let Err(error) = evaluation {
                            monitor_lane_stop.store(true, Ordering::Release);
                            let _ = monitor_tx.send(error);
                            break;
                        }
                        std::thread::sleep(monitor_interval);
                    }
                    monitor_lane_stop.store(true, Ordering::Release);
                });
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn mark_live_public_trade_unavailable(
    shared: &Arc<Mutex<SharedRuntime>>,
    processing_gate: &FrameProcessingGate,
    source_id: &str,
    connection_key: &str,
) -> Result<(), String> {
    let _processing_guard = processing_gate
        .lock()
        .map_err(|_| "frame processing gate was poisoned".to_owned())?;
    let received_at = now_timestamp().map_err(|error| error.to_string())?;
    let mut runtime = shared
        .lock()
        .map_err(|_| "live runtime lock was poisoned".to_owned())?;
    update_transport_health(
        &mut runtime,
        connection_key,
        LaneHealth {
            lane: dms_domain::LaneKind::PublicTrade,
            source_id: Some(source_id.to_owned()),
            status: HealthStatus::Recovering,
            age_ns: Some(0),
            uncertainty: 1.0,
            reasons: Vec::new(),
        },
    );
    let event = runtime
        .assembler
        .on_public_trade_status(source_id, false, received_at)
        .map_err(|error| error.to_string())?;
    record_assembler_journal_facts(&mut runtime, received_at).map_err(|error| error.to_string())?;
    if let Some(event) = event {
        commit_engine_event(&mut runtime, &event).map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn spawn_public_trades(
    config: &RuntimeConfig,
    journal_directory: &Path,
    shared: &Arc<Mutex<SharedRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
) -> Result<(), LiveModeError> {
    for (source_id, adapter) in &config.public_trade_adapter_config_by_source {
        spawn_public_trade_source(
            source_id,
            adapter,
            config.critical_journal_config.sync_each_record,
            journal_directory,
            shared,
            stop,
            fatal_tx,
            processing_gate,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn spawn_public_trade_source(
    source_id: &str,
    adapter: &PublicTradeAdapterConfig,
    sync_each_record: bool,
    journal_directory: &Path,
    shared: &Arc<Mutex<SharedRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
) -> Result<(), LiveModeError> {
    let connection_key = format!("public-trade-{}", sanitize(source_id));
    let recorder = FileCriticalRecorder::open(
        journal_directory.join(format!("raw-trades-{}.jsonl", sanitize(source_id))),
        sync_each_record,
    )?;
    let handler = TradeHandler {
        shared: Arc::clone(shared),
        connection_key: connection_key.clone(),
    };
    let mut supervisor = PublicTradeSupervisor::from_config(
        source_id.to_owned(),
        connection_key.clone(),
        adapter.clone(),
        recorder,
        handler,
    )?
    .with_processing_gate(Arc::clone(processing_gate));
    let global_stop = Arc::clone(stop);
    let local_shared = Arc::clone(shared);
    let local_gate = Arc::clone(processing_gate);
    let local_source = source_id.to_owned();
    let local_connection_key = connection_key;
    let local_tx = fatal_tx.clone();
    let backoff = Duration::from_nanos(adapter.reconnect_backoff_ns.get());
    std::thread::spawn(move || {
        while !global_stop.load(Ordering::Acquire) {
            let outcome = supervisor.run_once(&global_stop);
            if global_stop.load(Ordering::Acquire) {
                break;
            }
            if let Err(error) = mark_live_public_trade_unavailable(
                &local_shared,
                &local_gate,
                &local_source,
                &local_connection_key,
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
            if !global_stop.load(Ordering::Acquire) {
                std::thread::sleep(backoff);
            }
        }
    });
    Ok(())
}

fn spawn_leaders(
    config: &RuntimeConfig,
    config_directory: &Path,
    journal_directory: &Path,
    shared: &Arc<Mutex<SharedRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: &mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
    now: TimestampNs,
) -> Result<(), LiveModeError> {
    for (source_id, adapter) in &config.optional_leader_adapter_config_by_source {
        if adapter
            .access_expires_at_ns
            .is_some_and(|expires_at| now.raw() >= expires_at)
        {
            register_excluded_leader(
                shared,
                source_id,
                now,
                "leader_access_expired",
                "renew qualifying access or remove the optional source",
            );
            continue;
        }
        let authentication =
            match load_leader_authentication(config_directory, &adapter.authentication) {
                Ok(authentication) => authentication,
                Err(_reason) => {
                    register_excluded_leader(
                        shared,
                        source_id,
                        now,
                        "leader_credential_unavailable",
                        "restore the credential file or remove the optional source",
                    );
                    continue;
                }
            };
        for (connection, endpoint) in adapter.websocket_urls.iter().enumerate() {
            let connection_key = format!("leader-{}-{connection}", sanitize(source_id));
            let connection_state = Arc::new(Mutex::new(LeaderConnectionState::new(now)));
            let lane_stop = Arc::new(AtomicBool::new(false));
            let recovery_valid_frames = u64::from(adapter.recovery_valid_frames.get());
            let maximum_age_ns = adapter.maximum_age_ns.get();
            let access_expires_at_ns = adapter.access_expires_at_ns;
            let Ok(recorder) = FileCriticalRecorder::open(
                journal_directory.join(format!(
                    "raw-leader-{}-{connection}.jsonl",
                    sanitize(source_id)
                )),
                config.critical_journal_config.sync_each_record,
            ) else {
                register_excluded_leader(
                    shared,
                    source_id,
                    now,
                    "leader_recorder_unavailable",
                    "restore the optional lane journal path or remove the source",
                );
                continue;
            };
            let handler = LeaderHandler {
                shared: Arc::clone(shared),
                connection_key: connection_key.clone(),
                connection_state: Arc::clone(&connection_state),
                recovery_valid_frames,
                access_expires_at_ns,
                lane_stop: Arc::clone(&lane_stop),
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
                    .expect("u32 frame size fits usize"),
                recovery_valid_frames,
                recorder,
                handler,
                now,
            )?
            .with_processing_gate(Arc::clone(processing_gate));
            let global_stop = Arc::clone(stop);
            let connection_stop = Arc::clone(&lane_stop);
            let local_shared = Arc::clone(shared);
            let local_tx = fatal_tx.clone();
            let local_source = source_id.clone();
            let thread_connection_key = connection_key.clone();
            let thread_connection_state = Arc::clone(&connection_state);
            let thread_processing_gate = Arc::clone(processing_gate);
            let backoff = Duration::from_nanos(adapter.reconnect_backoff_ns.get());
            std::thread::spawn(move || {
                while !global_stop.load(Ordering::Acquire) {
                    let access_expired = thread_processing_gate
                        .lock()
                        .map_err(|_| "frame processing gate was poisoned".to_owned())
                        .and_then(|_guard| {
                            let at = now_timestamp().map_err(|error| error.to_string())?;
                            if access_expires_at_ns.is_none_or(|expires_at| at.raw() < expires_at) {
                                return Ok(false);
                            }
                            thread_connection_state
                                .lock()
                                .map_err(|_| {
                                    "leader connection state lock was poisoned".to_owned()
                                })?
                                .mark_transport_failed();
                            let mut runtime = local_shared
                                .lock()
                                .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                            update_transport_health(
                                &mut runtime,
                                &thread_connection_key,
                                excluded_leader_health(
                                    &local_source,
                                    at,
                                    "leader_access_expired",
                                    "renew qualifying access or remove the optional source",
                                ),
                            );
                            invalidate_leader_if_no_healthy_connection(&mut runtime, &local_source);
                            Ok(true)
                        });
                    match access_expired {
                        Ok(true) => {
                            connection_stop.store(true, Ordering::Release);
                            break;
                        }
                        Ok(false) => {}
                        Err(error) => {
                            let _ = local_tx.send(error);
                            break;
                        }
                    }
                    connection_stop.store(false, Ordering::Release);
                    let recovery_result = thread_processing_gate
                        .lock()
                        .map_err(|_| "frame processing gate was poisoned".to_owned())
                        .and_then(|_guard| {
                            let at = now_timestamp().map_err(|error| error.to_string())?;
                            let mut state = thread_connection_state.lock().map_err(|_| {
                                "leader connection state lock was poisoned".to_owned()
                            })?;
                            state.mark_transport_failed();
                            state.last_frame_at_ns = at.raw();
                            Ok(())
                        });
                    if let Err(error) = recovery_result {
                        let _ = local_tx.send(error);
                        break;
                    }
                    let outcome = supervisor.run_once(&connection_stop);
                    if global_stop.load(Ordering::Acquire) {
                        break;
                    }
                    let failure_result = thread_processing_gate
                        .lock()
                        .map_err(|_| "frame processing gate was poisoned".to_owned())
                        .and_then(|_guard| {
                            let at = now_timestamp().map_err(|error| error.to_string())?;
                            thread_connection_state
                                .lock()
                                .map_err(|_| {
                                    "leader connection state lock was poisoned".to_owned()
                                })?
                                .mark_transport_failed();
                            let mut runtime = local_shared
                                .lock()
                                .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                                update_transport_health(
                                    &mut runtime,
                                    &thread_connection_key,
                                    degraded_leader_health(
                                        &local_source,
                                        at,
                                        None,
                                        "leader_transport_unavailable",
                                        "reconnect and receive the configured valid-frame recovery count",
                                    ),
                                );
                                invalidate_leader_if_no_healthy_connection(
                                    &mut runtime,
                                    &local_source,
                                );
                            Ok(())
                        });
                    if let Err(error) = failure_result {
                        let _ = local_tx.send(error);
                        break;
                    }
                    match outcome {
                        Err(LeaderStreamError::Recorder(error)) => {
                            let exclusion_result = thread_processing_gate
                                .lock()
                                .map_err(|_| "frame processing gate was poisoned".to_owned())
                                .and_then(|_guard| {
                                    let at =
                                        now_timestamp().map_err(|error| error.to_string())?;
                                    let mut runtime = local_shared
                                        .lock()
                                        .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                                    update_transport_health(
                                        &mut runtime,
                                        &thread_connection_key,
                                        excluded_leader_health(
                                            &local_source,
                                            at,
                                            "leader_recorder_failed",
                                            "restore the optional lane journal before re-enabling it",
                                        ),
                                    );
                                    invalidate_leader_if_no_healthy_connection(
                                        &mut runtime,
                                        &local_source,
                                    );
                                    Ok(())
                                });
                            if let Err(failure) = exclusion_result {
                                let _ = local_tx.send(failure);
                            }
                            eprintln!("optional leader journal failed: {error}");
                            break;
                        }
                        Err(LeaderStreamError::Handler(error)) => {
                            let _ = local_tx.send(error);
                            break;
                        }
                        Err(LeaderStreamError::Clock(error)) => {
                            eprintln!("optional leader clock failed: {error}");
                        }
                        Ok(_) | Err(_) => {}
                    }
                    if !global_stop.load(Ordering::Acquire)
                        && !connection_stop.load(Ordering::Acquire)
                    {
                        std::thread::sleep(backoff);
                    }
                }
            });

            let monitor_global_stop = Arc::clone(stop);
            let monitor_lane_stop = Arc::clone(&lane_stop);
            let monitor_shared = Arc::clone(shared);
            let monitor_processing_gate = Arc::clone(processing_gate);
            let monitor_source = source_id.clone();
            let monitor_connection_key = connection_key;
            let monitor_connection_state = connection_state;
            let monitor_tx = fatal_tx.clone();
            let monitor_interval = Duration::from_nanos(
                maximum_age_ns
                    .saturating_div(4)
                    .clamp(25_000_000, 1_000_000_000),
            );
            std::thread::spawn(move || {
                while !monitor_global_stop.load(Ordering::Acquire) {
                    let evaluation = monitor_processing_gate
                        .lock()
                        .map_err(|_| "frame processing gate was poisoned".to_owned())
                        .and_then(|_guard| {
                            let at = now_timestamp().map_err(|error| error.to_string())?;
                            let mut connection_state =
                                monitor_connection_state.lock().map_err(|_| {
                                    "leader connection state lock was poisoned".to_owned()
                                })?;
                            let evaluation = evaluate_leader_watchdog(
                                &monitor_source,
                                at,
                                connection_state.last_frame_at_ns,
                                connection_state.valid_frames_since_failure,
                                connection_state.transport_failed,
                                recovery_valid_frames,
                                maximum_age_ns,
                                access_expires_at_ns,
                            );
                            if evaluation.expired || evaluation.stale {
                                monitor_lane_stop.store(true, Ordering::Release);
                                connection_state.mark_transport_failed();
                            }
                            let expired = evaluation.expired;
                            let stale = evaluation.stale;
                            drop(connection_state);
                            let mut runtime = monitor_shared
                                .lock()
                                .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                            update_transport_health(
                                &mut runtime,
                                &monitor_connection_key,
                                evaluation.health,
                            );
                            if evaluation.expired || evaluation.stale {
                                invalidate_leader_if_no_healthy_connection(
                                    &mut runtime,
                                    &monitor_source,
                                );
                            }
                            Ok((expired, stale))
                        });
                    match evaluation {
                        Ok((true, _)) => break,
                        Ok((false, _)) => {}
                        Err(error) => {
                            monitor_lane_stop.store(true, Ordering::Release);
                            let _ = monitor_tx.send(error);
                            break;
                        }
                    }
                    std::thread::sleep(monitor_interval);
                }
                if monitor_global_stop.load(Ordering::Acquire) {
                    monitor_lane_stop.store(true, Ordering::Release);
                }
            });
        }
    }
    Ok(())
}

fn load_leader_authentication(
    config_directory: &Path,
    authentication: &LeaderAuthentication,
) -> Result<LeaderConnectionAuthentication, String> {
    let load = |path: &Path| -> Result<String, String> {
        let path = resolve_relative(config_directory, path);
        let token = fs::read_to_string(&path).map_err(|error| {
            format!("credential file {} is unavailable: {error}", path.display())
        })?;
        let token = token.trim().to_owned();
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

fn register_excluded_leader(
    shared: &Arc<Mutex<SharedRuntime>>,
    source_id: &str,
    observed_at: TimestampNs,
    code: &str,
    recovery_condition: &str,
) {
    if let Ok(mut runtime) = shared.lock() {
        update_transport_health(
            &mut runtime,
            &format!("leader-{}-excluded", sanitize(source_id)),
            excluded_leader_health(source_id, observed_at, code, recovery_condition),
        );
        invalidate_leader_if_no_healthy_connection(&mut runtime, source_id);
    }
}

fn excluded_leader_health(
    source_id: &str,
    observed_at: TimestampNs,
    code: &str,
    recovery_condition: &str,
) -> LaneHealth {
    LaneHealth {
        lane: dms_domain::LaneKind::Leader,
        source_id: Some(source_id.to_owned()),
        status: HealthStatus::Excluded,
        age_ns: None,
        uncertainty: 1.0,
        reasons: vec![leader_reason(
            code,
            source_id,
            observed_at,
            None,
            None,
            recovery_condition,
            0,
            1,
        )],
    }
}

fn degraded_leader_health(
    source_id: &str,
    observed_at: TimestampNs,
    age_ns: Option<i64>,
    code: &str,
    recovery_condition: &str,
) -> LaneHealth {
    LaneHealth {
        lane: dms_domain::LaneKind::Leader,
        source_id: Some(source_id.to_owned()),
        status: HealthStatus::Degraded,
        age_ns,
        uncertainty: 1.0,
        reasons: vec![leader_reason(
            code,
            source_id,
            observed_at,
            age_ns
                .and_then(|age| u64::try_from(age).ok())
                .map(|age| Duration::from_nanos(age).as_secs_f64()),
            None,
            recovery_condition,
            0,
            1,
        )],
    }
}

#[allow(clippy::too_many_arguments)]
fn evaluate_leader_watchdog(
    source_id: &str,
    observed_at: TimestampNs,
    last_frame_at_ns: i64,
    valid_frames: u64,
    transport_failed: bool,
    recovery_valid_frames: u64,
    maximum_age_ns: u64,
    access_expires_at_ns: Option<i64>,
) -> LeaderWatchdogEvaluation {
    if access_expires_at_ns.is_some_and(|expires_at| observed_at.raw() >= expires_at) {
        return LeaderWatchdogEvaluation {
            health: excluded_leader_health(
                source_id,
                observed_at,
                "leader_access_expired",
                "renew qualifying access or remove the optional source",
            ),
            expired: true,
            stale: false,
        };
    }
    let age_ns = observed_at.raw().saturating_sub(last_frame_at_ns).max(0);
    if u64::try_from(age_ns).map_or(true, |age| age > maximum_age_ns) {
        return LeaderWatchdogEvaluation {
            health: degraded_leader_health(
                source_id,
                observed_at,
                Some(age_ns),
                "leader_stale",
                "receive a current frame and satisfy the recovery count",
            ),
            expired: false,
            stale: true,
        };
    }
    if transport_failed || valid_frames < recovery_valid_frames {
        return LeaderWatchdogEvaluation {
            health: LaneHealth {
                lane: dms_domain::LaneKind::Leader,
                source_id: Some(source_id.to_owned()),
                status: if valid_frames == 0 {
                    HealthStatus::Degraded
                } else {
                    HealthStatus::Recovering
                },
                age_ns: Some(age_ns),
                uncertainty: 0.5,
                reasons: vec![leader_reason(
                    "leader_recovering",
                    source_id,
                    observed_at,
                    None,
                    None,
                    "receive the configured number of consecutive valid frames",
                    valid_frames,
                    1,
                )],
            },
            expired: false,
            stale: false,
        };
    }
    LeaderWatchdogEvaluation {
        health: LaneHealth {
            lane: dms_domain::LaneKind::Leader,
            source_id: Some(source_id.to_owned()),
            status: HealthStatus::Healthy,
            age_ns: Some(age_ns),
            uncertainty: 0.0,
            reasons: Vec::new(),
        },
        expired: false,
        stale: false,
    }
}

#[allow(clippy::too_many_arguments)]
fn leader_reason(
    code: &str,
    source_id: &str,
    observed_at: TimestampNs,
    measured_value: Option<f64>,
    threshold_or_margin: Option<f64>,
    recovery_condition: &str,
    pass_count: u64,
    fail_count: u64,
) -> ReasonFact {
    let total = pass_count.saturating_add(fail_count);
    let rate = if total == 0 {
        0
    } else {
        u32::try_from(
            u128::from(pass_count)
                .saturating_mul(1_000_000)
                .saturating_div(u128::from(total)),
        )
        .unwrap_or(1_000_000)
    };
    ReasonFact {
        code: code.to_owned(),
        scope: ReasonScope::Source(source_id.to_owned()),
        observed_at,
        measured_value,
        threshold_or_margin,
        recovery_condition: recovery_condition.to_owned(),
        pass_count,
        fail_count,
        recent_pass_rate: ProbabilityPpm::new(rate).expect("computed rate is bounded"),
    }
}

fn update_transport_health(runtime: &mut SharedRuntime, connection_key: &str, health: LaneHealth) {
    runtime
        .transport_health_by_connection
        .insert(connection_key.to_owned(), health);
    runtime
        .assembler
        .set_lane_health(aggregate_transport_health(
            &runtime.transport_health_by_connection,
        ));
}

fn invalidate_leader_if_no_healthy_connection(runtime: &mut SharedRuntime, source_id: &str) {
    let source_still_healthy = runtime
        .transport_health_by_connection
        .values()
        .any(|health| {
            health.source_id.as_deref() == Some(source_id) && health.status == HealthStatus::Healthy
        });
    if !source_still_healthy {
        runtime.assembler.invalidate_leader(source_id);
    }
}

fn invalidate_constituent_if_no_healthy_connection(
    runtime: &mut SharedRuntime,
    source_id: &str,
    received_at: TimestampNs,
) {
    let source_still_healthy = runtime
        .transport_health_by_connection
        .values()
        .any(|health| {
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

fn mark_constituent_transport_failure(
    runtime: &mut SharedRuntime,
    connection_key: &str,
    source_id: &str,
    observed_at: TimestampNs,
    health: LaneHealth,
    reason: &str,
) -> Result<(), HandlerError> {
    runtime.normalized_recorder.append(
        observed_at,
        JournalPayload::HealthChange(serde_json::json!({
            "source_id": source_id,
            "connection_id": connection_key,
            "received_at": observed_at,
            "status": health.status,
            "reason": reason,
        })),
    )?;
    update_transport_health(runtime, connection_key, health);
    invalidate_constituent_if_no_healthy_connection(runtime, source_id, observed_at);
    Ok(())
}

fn aggregate_transport_health(
    health_by_connection: &BTreeMap<String, LaneHealth>,
) -> Vec<LaneHealth> {
    let mut by_source: BTreeMap<String, LaneHealth> = BTreeMap::new();
    for connection in health_by_connection.values() {
        let Some(source_id) = connection.source_id.as_ref() else {
            continue;
        };
        by_source
            .entry(source_id.clone())
            .and_modify(|current| {
                if health_rank(connection.status) < health_rank(current.status) {
                    current.clone_from(connection);
                } else if health_rank(connection.status) == health_rank(current.status) {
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
    by_source.into_values().collect()
}

const fn health_rank(status: HealthStatus) -> u8 {
    match status {
        HealthStatus::Healthy => 0,
        HealthStatus::Recovering => 1,
        HealthStatus::Degraded => 2,
        HealthStatus::Excluded => 3,
        HealthStatus::HardFault => 4,
    }
}

fn fail_closed_kalshi(
    runtime: &mut SharedRuntime,
    observed_at: TimestampNs,
    reason: &str,
) -> Result<(), HandlerError> {
    runtime.normalized_recorder.append(
        observed_at,
        JournalPayload::HealthChange(serde_json::json!({
            "source_id": "kalshi",
            "connection_id": "kalshi",
            "received_at": observed_at,
            "status": HealthStatus::Degraded,
            "reason": reason,
        })),
    )?;
    runtime.assembler.invalidate_kalshi();
    runtime.prerequisite_truth.position_reconciled = false;
    runtime.prerequisite_truth.gateway_can_manage_exposure = false;
    runtime
        .prerequisite_truth
        .kalshi_critical_subscriptions_ready = false;
    runtime.coordinator.sink_mut().disable_new_writes();
    update_transport_health(
        runtime,
        "kalshi",
        LaneHealth {
            lane: dms_domain::LaneKind::KalshiBook,
            source_id: Some("kalshi".to_owned()),
            status: HealthStatus::Degraded,
            age_ns: Some(0),
            uncertainty: 1.0,
            reasons: vec![leader_reason(
                "kalshi_book_unavailable",
                "kalshi",
                observed_at,
                None,
                None,
                "reconnect the private stream and receive a fresh selected-market snapshot",
                0,
                1,
            )],
        },
    );
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn spawn_kalshi(
    config: &RuntimeConfig,
    market_ticker: &str,
    credentials: KalshiCredentials,
    journal_directory: &Path,
    shared: &Arc<Mutex<SharedRuntime>>,
    stop: &Arc<AtomicBool>,
    fatal_tx: mpsc::Sender<String>,
    processing_gate: &FrameProcessingGate,
) -> Result<(), LiveModeError> {
    let recorder = FileCriticalRecorder::open_periodic(
        journal_directory.join("raw-kalshi.jsonl"),
        KALSHI_RAW_SYNC_INTERVAL,
    )?;
    let observed_at = now_timestamp()?;
    let transport_activity_ns = Arc::new(AtomicI64::new(observed_at.raw()));
    let handler = KalshiHandler {
        shared: Arc::clone(shared),
        market_ticker: market_ticker.to_owned(),
        expected_subaccount: config.kalshi_execution_policy.subaccount.unwrap_or(0),
        transport_activity_ns: Arc::clone(&transport_activity_ns),
    };
    let mut stream = AuthenticatedKalshiStream::new(
        config.kalshi_ws_endpoint.url.clone(),
        market_ticker,
        credentials,
        SystemMillisClock,
        usize::try_from(config.kalshi_ws_transport_policy.maximum_frame_bytes.get())
            .expect("u32 frame size fits usize"),
        recorder,
        handler,
    )?
    .with_processing_gate(Arc::clone(processing_gate))
    .with_transport_activity(Arc::clone(&transport_activity_ns));
    let global_stop = Arc::clone(stop);
    let lane_stop = Arc::new(AtomicBool::new(false));
    let worker_lane_stop = Arc::clone(&lane_stop);
    let worker_shared = Arc::clone(shared);
    let worker_gate = Arc::clone(processing_gate);
    let worker_fatal_tx = fatal_tx.clone();
    let worker_market_ticker = market_ticker.to_owned();
    let worker_activity = Arc::clone(&transport_activity_ns);
    let stale_reconnect = Arc::new(AtomicBool::new(false));
    let worker_stale_reconnect = Arc::clone(&stale_reconnect);
    std::thread::spawn(move || {
        let mut reconnect_backoff = Duration::from_secs(1);
        while !global_stop.load(Ordering::Acquire) {
            worker_lane_stop.store(false, Ordering::Release);
            let preparation = worker_gate
                .lock()
                .map_err(|_| "Kalshi processing gate was poisoned".to_owned())
                .and_then(|_guard| {
                    let at = now_timestamp().map_err(|error| error.to_string())?;
                    worker_activity.store(at.raw(), Ordering::Release);
                    let mut runtime = worker_shared
                        .lock()
                        .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                    runtime.kalshi_subscription_acknowledgements.clear();
                    runtime
                        .prerequisite_truth
                        .kalshi_critical_subscriptions_ready = false;
                    runtime.coordinator.sink_mut().disable_new_writes();
                    runtime.assembler.invalidate_kalshi();
                    let reconciliation = {
                        let sink = runtime.coordinator.sink_mut();
                        sink.reconcile_exchange_truth_from_rest(&worker_market_ticker, at)
                    };
                    match reconciliation {
                        Ok(()) => {
                            // This establishes a baseline only. The final truth
                            // reconciliation runs after all critical WebSocket
                            // subscriptions acknowledge, closing the REST-to-WS gap.
                            runtime.prerequisite_truth.position_reconciled = false;
                            runtime.prerequisite_truth.gateway_can_manage_exposure = true;
                            Ok(())
                        }
                        Err(error) => {
                            let reason = format!("Kalshi reconnect reconciliation failed: {error}");
                            fail_closed_kalshi(&mut runtime, at, &reason)
                                .map_err(|error| error.to_string())?;
                            Err(reason)
                        }
                    }
                });
            if let Err(error) = preparation {
                eprintln!("{error}; retrying private stream");
                if stop_aware_wait(&global_stop, reconnect_backoff) {
                    return;
                }
                reconnect_backoff = next_kalshi_reconnect_backoff(reconnect_backoff);
                continue;
            }

            let outcome = stream.run_once(&worker_lane_stop);
            if global_stop.load(Ordering::Acquire) {
                return;
            }
            let stale = worker_stale_reconnect.swap(false, Ordering::AcqRel);
            let reason = if stale {
                "Kalshi transport activity exceeded its liveness limit; reconnecting for a fresh snapshot"
                    .to_owned()
            } else {
                match &outcome {
                    Ok(disposition) => {
                        format!("private stream ended unexpectedly: {disposition:?}")
                    }
                    Err(KalshiStreamError::Recorder(error)) => {
                        format!("private-stream recorder failed: {error}")
                    }
                    Err(KalshiStreamError::Handler(error)) => {
                        format!("private-stream handler failed: {error}")
                    }
                    Err(error) => format!("private stream failed: {error}"),
                }
            };
            let fatal = matches!(&outcome, Err(KalshiStreamError::Recorder(_)))
                || matches!(&outcome, Err(KalshiStreamError::Handler(error)) if
                    error.contains("poisoned") || error.contains("recording failed"));
            let fail_closed = worker_gate
                .lock()
                .map_err(|_| "Kalshi processing gate was poisoned".to_owned())
                .and_then(|_guard| {
                    let at = now_timestamp().map_err(|error| error.to_string())?;
                    let mut runtime = worker_shared
                        .lock()
                        .map_err(|_| "live runtime lock was poisoned".to_owned())?;
                    let was_ready = runtime
                        .prerequisite_truth
                        .kalshi_critical_subscriptions_ready;
                    fail_closed_kalshi(&mut runtime, at, &reason)
                        .map_err(|error| error.to_string())?;
                    Ok(was_ready)
                });
            let was_ready = match fail_closed {
                Ok(was_ready) => was_ready,
                Err(error) => {
                    let _ = worker_fatal_tx.send(error);
                    return;
                }
            };
            if fatal {
                let _ = worker_fatal_tx.send(reason);
                return;
            }
            if was_ready {
                reconnect_backoff = Duration::from_secs(1);
            }
            eprintln!("{reason}");
            if stop_aware_wait(&global_stop, reconnect_backoff) {
                return;
            }
            reconnect_backoff = next_kalshi_reconnect_backoff(reconnect_backoff);
        }
    });
    let maximum_age_ns = config
        .source_age_limits
        .nanoseconds_by_source
        .get("kalshi")
        .expect("validated Kalshi freshness limit")
        .get()
        .max(15_000_000_000);
    let monitor_global_stop = Arc::clone(stop);
    let monitor_lane_stop = lane_stop;
    let monitor_activity = transport_activity_ns;
    let monitor_stale_reconnect = stale_reconnect;
    let monitor_interval = Duration::from_nanos(
        maximum_age_ns
            .saturating_div(4)
            .clamp(25_000_000, 1_000_000_000),
    );
    std::thread::spawn(move || {
        while !monitor_global_stop.load(Ordering::Acquire) {
            if !monitor_lane_stop.load(Ordering::Acquire) {
                let at = match now_timestamp() {
                    Ok(at) => at,
                    Err(error) => {
                        monitor_lane_stop.store(true, Ordering::Release);
                        let _ = fatal_tx.send(error.to_string());
                        break;
                    }
                };
                let age_ns = at
                    .raw()
                    .saturating_sub(monitor_activity.load(Ordering::Acquire))
                    .max(0);
                if u64::try_from(age_ns).is_ok_and(|age| age > maximum_age_ns) {
                    monitor_stale_reconnect.store(true, Ordering::Release);
                    monitor_lane_stop.store(true, Ordering::Release);
                }
            }
            std::thread::sleep(monitor_interval);
        }
        monitor_lane_stop.store(true, Ordering::Release);
    });
    Ok(())
}

#[allow(clippy::fn_params_excessive_bools)]
fn prerequisites(
    truth: LivePrerequisiteTruth,
    book_valid: bool,
    clock_valid: bool,
    orders_reconciled: bool,
    unknown_creates_resolved: bool,
    cancel_capacity_reserved: bool,
) -> PrerequisiteSnapshot {
    PrerequisiteSnapshot {
        market_selected: truth.market_selected,
        clock_valid,
        market_rules_valid: truth.market_rules_valid && truth.kalshi_critical_subscriptions_ready,
        fee_schedule_resolved: truth.fee_schedule_resolved,
        kalshi_book_synchronized: book_valid,
        orders_reconciled,
        position_reconciled: truth.position_reconciled && truth.kalshi_critical_subscriptions_ready,
        unknown_creates_resolved,
        cancel_capacity_reserved,
        gateway_can_manage_exposure: truth.gateway_can_manage_exposure
            && truth.kalshi_critical_subscriptions_ready,
        critical_recorder_usable: truth.critical_recorder_usable,
        write_credentials_available: truth.write_credentials_available,
    }
}

fn kalshi_subscription_id(value: &serde_json::Value) -> Option<u64> {
    value
        .get("id")
        .or_else(|| value.pointer("/msg/id"))
        .and_then(serde_json::Value::as_u64)
}

fn kalshi_subscription_identity(value: &serde_json::Value) -> Option<(u64, String)> {
    let id = kalshi_subscription_id(value)?;
    let channel = value
        .pointer("/msg/channel")
        .and_then(serde_json::Value::as_str)?
        .to_owned();
    Some((id, channel))
}

fn private_subaccount_matches(observed: Option<u32>, expected: u32) -> Result<bool, HandlerError> {
    match observed {
        Some(observed) => Ok(observed == expected),
        None if expected == 0 => Ok(true),
        None => Err(HandlerError::PrivateSubaccountMissing { expected }),
    }
}

fn advance_kalshi_public_recovery(
    started_at_ns: Option<i64>,
    valid_frames_since_failure: &mut u64,
    received_at_ns: i64,
    recovery_window_ns: i64,
) -> bool {
    let Some(started_at_ns) = started_at_ns else {
        return true;
    };
    *valid_frames_since_failure = valid_frames_since_failure.saturating_add(1);
    *valid_frames_since_failure > 0
        && received_at_ns.saturating_sub(started_at_ns) >= recovery_window_ns
}

fn critical_kalshi_subscriptions_ready(acknowledgements: &BTreeSet<(u64, String)>) -> bool {
    [
        (1_u64, "orderbook_delta"),
        (1, "fill"),
        (1, "user_orders"),
        (1, "market_positions"),
        (2, "cfbenchmarks_value"),
        (3, "market_lifecycle_v2"),
    ]
    .into_iter()
    .all(|(id, channel)| acknowledgements.contains(&(id, channel.to_owned())))
}

fn next_kalshi_reconnect_backoff(current: Duration) -> Duration {
    std::cmp::min(current.saturating_mul(2), Duration::from_secs(30))
}

fn stop_aware_wait(stop: &AtomicBool, duration: Duration) -> bool {
    let deadline = Instant::now() + duration;
    while !stop.load(Ordering::Acquire) {
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        std::thread::sleep(
            deadline
                .saturating_duration_since(now)
                .min(Duration::from_millis(100)),
        );
    }
    true
}

fn command_argument<'a>(command: &'a str, expected: &str) -> Option<&'a str> {
    let (verb, argument) = command.split_once(' ')?;
    verb.eq_ignore_ascii_case(expected)
        .then_some(argument.trim())
        .filter(|value| !value.is_empty())
}

fn validate_live_request(request: &LiveRunRequest) -> Result<(), LiveModeError> {
    if request.market_ticker.trim().is_empty() || request.series_ticker.trim().is_empty() {
        return Err(LiveModeError::Prerequisite(
            "market and series tickers must be non-empty".to_owned(),
        ));
    }
    if request.market_end_ns <= 0
        || request.final_averaging_window_ns <= 0
        || request
            .market_end_ns
            .checked_sub(request.final_averaging_window_ns)
            .is_none_or(|start| start <= 0)
        || request.target_micros <= 0
        || request.final_observation_count == 0
    {
        return Err(LiveModeError::Prerequisite(
            "market close, final averaging window, positive target, and observation count must define a valid positive market window"
                .to_owned(),
        ));
    }
    Ok(())
}

fn validate_operator_grids(
    config: &RuntimeConfig,
    math: &dms_math::MathConfig,
) -> Result<(), LiveModeError> {
    if math.quantities.iter().any(|quantity| {
        *quantity < config.order_size_policy.minimum
            || *quantity > config.order_size_policy.maximum
            || quantity.raw() % config.order_size_policy.increment.raw() != 0
    }) {
        return Err(LiveModeError::Prerequisite(
            "math quantity grid is outside the operator order-size grid".to_owned(),
        ));
    }
    if math.costs.entry_fee_micros != 0 || math.costs.exit_fee_micros != 0 {
        return Err(LiveModeError::Prerequisite(
            "live math entry and exit fees must be zero because the reviewed runtime fee schedule is authoritative"
                .to_owned(),
        ));
    }
    Ok(())
}

fn validate_bootstrap(
    config: &RuntimeConfig,
    bootstrap: &dms_core::kalshi::LiveBootstrapSnapshot,
    now: TimestampNs,
    market_end_ns: i64,
) -> Result<(), LiveModeError> {
    if bootstrap.fee.fee_type != config.kalshi_execution_policy.expected_fee_type
        || bootstrap.fee.fee_multiplier != config.kalshi_execution_policy.expected_fee_multiplier
    {
        return Err(LiveModeError::Prerequisite(
            "live series fee descriptor differs from the reviewed operator configuration"
                .to_owned(),
        ));
    }
    if bootstrap.market_rules.market_close_ns != market_end_ns {
        return Err(LiveModeError::Prerequisite(
            "operator market close differs from the current exchange market response".to_owned(),
        ));
    }
    if config.kalshi_execution_policy.fee_schedule_effective_at_ns > now.raw()
        || config
            .kalshi_execution_policy
            .fee_schedule_expires_at_ns
            .is_some_and(|expires| expires <= market_end_ns)
    {
        return Err(LiveModeError::Prerequisite(
            "reviewed fee schedule does not cover the complete selected market window".to_owned(),
        ));
    }
    if bootstrap
        .fee_changes
        .iter()
        .any(|change| change.scheduled_at_ns > now.raw() && change.scheduled_at_ns <= market_end_ns)
    {
        return Err(LiveModeError::Prerequisite(
            "a scheduled series fee change falls inside the selected market window".to_owned(),
        ));
    }
    if bootstrap.api_limits.write.refill_rate
        < config.order_rate_policy.write_tokens_per_second.get()
        || bootstrap.api_limits.write.bucket_capacity < config.order_rate_policy.burst_tokens.get()
    {
        return Err(LiveModeError::Prerequisite(
            "account token budget is below configured order-rate policy".to_owned(),
        ));
    }
    if bootstrap
        .position
        .resting_orders_count
        .is_some_and(|count| count as usize != bootstrap.orders.len())
    {
        return Err(LiveModeError::Prerequisite(
            "resting-order reconciliation is incomplete".to_owned(),
        ));
    }
    if !bootstrap.orders.is_empty()
        || bootstrap
            .position
            .resting_orders_count
            .is_some_and(|count| count != 0)
    {
        return Err(LiveModeError::Prerequisite(
            "startup contains resting orders not yet owned by this process; cancel them before attaching this prototype"
                .to_owned(),
        ));
    }
    Ok(())
}

fn load_credentials(
    config_directory: &Path,
    source: &CredentialsSource,
    lease: &FleetWriteLease,
) -> Result<KalshiCredentials, LiveModeError> {
    match source {
        CredentialsSource::Environment {
            key_id_variable,
            private_key_path_variable,
        } => {
            let key_id = std::env::var(key_id_variable)
                .map_err(|error| LiveModeError::CredentialDescriptor(error.to_string()))?;
            let private_key_path =
                std::env::var_os(private_key_path_variable).ok_or_else(|| {
                    LiveModeError::CredentialDescriptor(format!(
                        "environment variable {private_key_path_variable} is absent"
                    ))
                })?;
            KalshiCredentials::load_after_lease(lease, key_id, PathBuf::from(private_key_path))
                .map_err(Into::into)
        }
        CredentialsSource::OperatorFile { descriptor_path } => {
            let descriptor_path = resolve_relative(config_directory, descriptor_path);
            let file = File::open(&descriptor_path)
                .map_err(|error| LiveModeError::CredentialDescriptor(error.to_string()))?;
            let descriptor: CredentialDescriptor = serde_json::from_reader(BufReader::new(file))
                .map_err(|error| LiveModeError::CredentialDescriptor(error.to_string()))?;
            let descriptor_directory = descriptor_path.parent().unwrap_or(config_directory);
            let private_key_path =
                resolve_relative(descriptor_directory, &descriptor.private_key_path);
            KalshiCredentials::load_after_lease(lease, descriptor.key_id, private_key_path)
                .map_err(Into::into)
        }
    }
}

fn clock_within_envelope(
    config: &RuntimeConfig,
    matching_engine_ts_ms: Option<i64>,
    now: TimestampNs,
) -> bool {
    // A valid orderbook snapshot has no exchange timestamp in Kalshi's wire
    // schema. Absence is therefore unknown, not evidence that the local clock
    // is invalid; the next timestamped delta still enforces the configured
    // offset envelope.
    let Some(exchange_ms) = matching_engine_ts_ms else {
        return true;
    };
    let local_ms = now.raw() / 1_000_000;
    let Some(offset_ns) = u64::try_from(local_ms.saturating_sub(exchange_ms).saturating_abs())
        .ok()
        .and_then(|offset_ms| offset_ms.checked_mul(1_000_000))
    else {
        return false;
    };
    let limit = config
        .clock_discipline_config
        .maximum_offset_ns
        .get()
        .saturating_add(config.clock_discipline_config.maximum_uncertainty_ns.get());
    offset_ns <= limit
}

fn record_transition(
    runtime: &mut SharedRuntime,
    transition: &LifecycleTransition,
) -> Result<(), LiveModeError> {
    runtime.lifecycle_recorder.append(
        transition.at,
        JournalPayload::Lifecycle(
            serde_json::to_value(transition)
                .map_err(|error| LiveModeError::Handler(error.to_string()))?,
        ),
    )?;
    Ok(())
}

fn synchronize_sink_entitlements(runtime: &mut SharedRuntime) {
    let lifecycle = runtime.lifecycle.snapshot();
    let entitlements = &lifecycle.entitlements;
    let transport_ready = runtime
        .prerequisite_truth
        .kalshi_critical_subscriptions_ready
        && runtime.prerequisite_truth.position_reconciled
        && runtime.prerequisite_truth.gateway_can_manage_exposure;
    let new_risk = entitlements.contains(&Capability::SubmitNewRisk) && transport_ready;
    let risk_reduction = runtime.risk_reduction_authorized
        && entitlements.contains(&Capability::Cancel)
        && entitlements.contains(&Capability::DecreaseRisk);
    runtime
        .coordinator
        .sink_mut()
        .set_write_entitlements(new_risk, risk_reduction);
}

fn publish_runtime_status(
    status: &Arc<Mutex<LiveSessionStatus>>,
    runtime: &SharedRuntime,
    prerequisites: PrerequisiteSnapshot,
    market_snapshot: &AssemblerSnapshot,
) {
    let lifecycle = runtime.lifecycle.snapshot();
    let mut current = lock_status(status);
    current.phase = match lifecycle.state {
        GatewayState::Dormant if prerequisites.ready_for_arm() => {
            LiveConnectionPhase::PrerequisitesReady
        }
        GatewayState::Dormant => LiveConnectionPhase::Connected,
        GatewayState::PrerequisitesReady => LiveConnectionPhase::PrerequisitesReady,
        GatewayState::Armed => LiveConnectionPhase::Armed,
        GatewayState::Starting | GatewayState::Live => LiveConnectionPhase::Live,
        GatewayState::Stopping => LiveConnectionPhase::Stopping,
        GatewayState::Faulted => LiveConnectionPhase::Faulted,
    };
    current.lifecycle_state = lifecycle.state;
    current.prerequisites = Some(prerequisites);
    current.new_risk_allowed = lifecycle.entitlements.contains(&Capability::SubmitNewRisk)
        && runtime
            .prerequisite_truth
            .kalshi_critical_subscriptions_ready
        && runtime.prerequisite_truth.position_reconciled
        && runtime.prerequisite_truth.gateway_can_manage_exposure;
    current.reduction_allowed = runtime.risk_reduction_authorized
        && lifecycle.entitlements.contains(&Capability::Cancel)
        && lifecycle.entitlements.contains(&Capability::DecreaseRisk);
    current.decisions = runtime.decision_count;
    current.operational = Some(runtime.coordinator.sink().operational_snapshot());
    current.market_telemetry = Some(live_market_telemetry(market_snapshot));
    current.transport_health = aggregate_transport_health(&runtime.transport_health_by_connection);
    current.last_decision.clone_from(&runtime.last_decision);
}

fn live_market_telemetry(snapshot: &AssemblerSnapshot) -> LiveMarketTelemetry {
    let feature_micros = |name: &str| {
        snapshot
            .feature_values
            .iter()
            .find_map(|(candidate, value)| (candidate == name).then_some(*value))
            .and_then(decimal_price_to_micros)
    };
    let feature_count = |name: &str| {
        snapshot
            .feature_values
            .iter()
            .find_map(|(candidate, value)| (candidate == name).then_some(*value))
            .filter(|value| value.is_finite() && *value >= 0.0 && *value <= f64::from(u32::MAX))
            .map(|value| value.round() as u32)
    };
    let kalshi_pyth = feature_micros("kalshi_pyth_btc_usd");
    let public_mesh = feature_micros("public_mesh_simple_mid");
    let official = feature_micros("official_brti");
    let (instant_btc_price_micros, instant_btc_source) = if let Some(value) = kalshi_pyth {
        (Some(value), Some(LiveBtcPriceSource::KalshiPyth))
    } else if let Some(value) = public_mesh {
        (Some(value), Some(LiveBtcPriceSource::PublicMesh))
    } else if let Some(value) = official {
        (Some(value), Some(LiveBtcPriceSource::OfficialRelay))
    } else {
        (None, None)
    };
    LiveMarketTelemetry {
        observed_at_ns: snapshot.received_at.raw(),
        receive_sequence: snapshot.receive_sequence,
        instant_btc_price_micros,
        instant_btc_source,
        kalshi_pyth_btc_price_micros: kalshi_pyth,
        public_mesh_btc_price_micros: public_mesh,
        official_btc_price_micros: official,
        kalshi_yes_bid_micros: snapshot.quotes.as_ref().map(|quotes| quotes.yes_bid.raw()),
        kalshi_yes_ask_micros: snapshot.quotes.as_ref().map(|quotes| quotes.yes_ask.raw()),
        healthy_constituents: feature_count("public_mesh_healthy_constituents"),
    }
}

fn decimal_price_to_micros(value: f64) -> Option<i64> {
    let scaled = value * 1_000_000.0;
    (scaled.is_finite() && scaled >= i64::MIN as f64 && scaled <= i64::MAX as f64)
        .then(|| scaled.round() as i64)
}

fn set_status_error(status: &Arc<Mutex<LiveSessionStatus>>, error: impl Into<String>) {
    lock_status(status).last_error = Some(error.into());
}

fn clear_status_error(status: &Arc<Mutex<LiveSessionStatus>>) {
    lock_status(status).last_error = None;
}

fn lock_status(
    status: &Arc<Mutex<LiveSessionStatus>>,
) -> std::sync::MutexGuard<'_, LiveSessionStatus> {
    status
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn engage_kill_file(path: &Path) -> Result<(), LiveModeError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
    file.write_all(b"operator kill engaged\n")?;
    file.sync_data()?;
    Ok(())
}

fn spawn_operator_input() -> mpsc::Receiver<String> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            match line {
                Ok(line) => {
                    if tx.send(line).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    rx
}

fn now_timestamp() -> Result<TimestampNs, LiveModeError> {
    SystemReceiveClock
        .now()
        .map_err(|error| LiveModeError::Clock(error.to_string()))
}

fn lock_runtime(
    shared: &Arc<Mutex<SharedRuntime>>,
) -> Result<std::sync::MutexGuard<'_, SharedRuntime>, LiveModeError> {
    shared
        .lock()
        .map_err(|_| LiveModeError::Handler("shared runtime lock was poisoned".to_owned()))
}

fn lock_supervisor_runtime<'a, T>(
    processing_gate: &'a FrameProcessingGate,
    shared: &'a Arc<Mutex<T>>,
) -> Result<(std::sync::MutexGuard<'a, ()>, std::sync::MutexGuard<'a, T>), LiveModeError> {
    let processing_guard = processing_gate
        .lock()
        .map_err(|_| LiveModeError::Handler("frame processing gate was poisoned".to_owned()))?;
    let runtime = shared
        .lock()
        .map_err(|_| LiveModeError::Handler("shared runtime lock was poisoned".to_owned()))?;
    Ok((processing_guard, runtime))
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
    use super::*;

    fn validated_truth() -> LivePrerequisiteTruth {
        LivePrerequisiteTruth {
            market_selected: true,
            market_rules_valid: true,
            fee_schedule_resolved: true,
            position_reconciled: true,
            gateway_can_manage_exposure: true,
            critical_recorder_usable: true,
            write_credentials_available: true,
            kalshi_critical_subscriptions_ready: true,
        }
    }

    #[test]
    fn runtime_prerequisites_propagate_reconciliation_and_gateway_truth() {
        let mut truth = validated_truth();
        truth.position_reconciled = false;
        truth.gateway_can_manage_exposure = false;
        let snapshot = prerequisites(truth, true, true, false, false, false);
        assert!(!snapshot.orders_reconciled);
        assert!(!snapshot.position_reconciled);
        assert!(!snapshot.unknown_creates_resolved);
        assert!(!snapshot.cancel_capacity_reserved);
        assert!(!snapshot.gateway_can_manage_exposure);
        assert!(!snapshot.ready_for_arm());
    }

    #[test]
    fn critical_kalshi_subscriptions_gate_arm_readiness() {
        let mut truth = validated_truth();
        truth.kalshi_critical_subscriptions_ready = false;
        let snapshot = prerequisites(truth, true, true, true, true, true);
        assert!(!snapshot.market_rules_valid);
        assert!(!snapshot.position_reconciled);
        assert!(!snapshot.gateway_can_manage_exposure);
        assert!(!snapshot.ready_for_arm());

        let mut acknowledgements = BTreeSet::from([
            (1, "orderbook_delta".to_owned()),
            (2, "cfbenchmarks_value".to_owned()),
            (3, "market_lifecycle_v2".to_owned()),
        ]);
        assert!(!critical_kalshi_subscriptions_ready(&acknowledgements));
        for channel in ["fill", "user_orders", "market_positions"] {
            acknowledgements.insert((1, channel.to_owned()));
        }
        assert!(critical_kalshi_subscriptions_ready(&acknowledgements));
        assert_eq!(
            kalshi_subscription_id(&serde_json::json!({"msg":{"id":2}})),
            Some(2)
        );
        assert_eq!(
            kalshi_subscription_identity(&serde_json::json!({"id":1,"msg":{"channel":"fill"}})),
            Some((1, "fill".to_owned()))
        );
    }

    #[test]
    fn arm_and_start_commands_require_an_explicit_argument() {
        assert_eq!(
            command_argument("ARM reviewed-arm", "ARM"),
            Some("reviewed-arm")
        );
        assert_eq!(
            command_argument("start reviewed-start", "START"),
            Some("reviewed-start")
        );
        assert_eq!(command_argument("ARM", "ARM"), None);
        assert_eq!(command_argument("STOP", "ARM"), None);
    }

    #[test]
    fn private_frames_are_scoped_to_the_selected_subaccount() {
        assert!(private_subaccount_matches(Some(1), 1).unwrap());
        assert!(!private_subaccount_matches(Some(2), 1).unwrap());
        assert!(private_subaccount_matches(None, 0).unwrap());
        assert!(matches!(
            private_subaccount_matches(None, 1),
            Err(HandlerError::PrivateSubaccountMissing { expected: 1 })
        ));
    }

    #[test]
    fn kalshi_public_recovery_requires_a_clean_feature_window() {
        let mut valid_frames = 0;
        assert!(!advance_kalshi_public_recovery(
            Some(100),
            &mut valid_frames,
            101,
            1_000_000_000,
        ));
        assert_eq!(valid_frames, 1);
        assert!(advance_kalshi_public_recovery(
            Some(100),
            &mut valid_frames,
            1_000_000_100,
            1_000_000_000,
        ));
        assert_eq!(valid_frames, 2);
        assert!(advance_kalshi_public_recovery(
            None,
            &mut valid_frames,
            1_000_000_101,
            1_000_000_000,
        ));
    }

    #[test]
    fn display_telemetry_copies_existing_market_facts_without_inventing_values() {
        let snapshot = AssemblerSnapshot {
            market_ticker: "KXBTC-TEST".to_owned(),
            receive_sequence: 41,
            received_at: TimestampNs::new(123).unwrap(),
            quotes: Some(dms_core::coordinator::ExecutableQuotes {
                yes_bid: dms_domain::PriceMicros::new(470_000).unwrap(),
                yes_ask: dms_domain::PriceMicros::new(490_000).unwrap(),
                no_bid: dms_domain::PriceMicros::new(510_000).unwrap(),
                no_ask: dms_domain::PriceMicros::new(530_000).unwrap(),
            }),
            feature_values: vec![
                ("official_brti".to_owned(), 65_000.25),
                ("public_mesh_simple_mid".to_owned(), 65_001.5),
                ("kalshi_pyth_btc_usd".to_owned(), 65_002.75),
                ("public_mesh_healthy_constituents".to_owned(), 5.0),
            ],
            synchronized_constituents: BTreeSet::new(),
            official_relay_present: true,
            official_relay_frontier: None,
            active_observation_suppressions: Vec::new(),
            last_kalshi_matching_engine_ts_ms: Some(1),
        };
        let telemetry = live_market_telemetry(&snapshot);
        assert_eq!(telemetry.observed_at_ns, 123);
        assert_eq!(telemetry.receive_sequence, 41);
        assert_eq!(telemetry.instant_btc_price_micros, Some(65_002_750_000));
        assert_eq!(
            telemetry.instant_btc_source,
            Some(LiveBtcPriceSource::KalshiPyth)
        );
        assert_eq!(telemetry.public_mesh_btc_price_micros, Some(65_001_500_000));
        assert_eq!(telemetry.official_btc_price_micros, Some(65_000_250_000));
        assert_eq!(telemetry.kalshi_yes_bid_micros, Some(470_000));
        assert_eq!(telemetry.kalshi_yes_ask_micros, Some(490_000));
        assert_eq!(telemetry.healthy_constituents, Some(5));
        assert_eq!(decimal_price_to_micros(f64::NAN), None);
    }

    #[test]
    fn redundant_transport_health_uses_the_best_connection_truth() {
        let healthy = LaneHealth {
            lane: dms_domain::LaneKind::ConstituentVenue,
            source_id: Some("venue-a".to_owned()),
            status: HealthStatus::Healthy,
            age_ns: Some(20),
            uncertainty: 0.1,
            reasons: Vec::new(),
        };
        let excluded = LaneHealth {
            lane: dms_domain::LaneKind::ConstituentVenue,
            source_id: Some("venue-a".to_owned()),
            status: HealthStatus::Excluded,
            age_ns: Some(1),
            uncertainty: 0.0,
            reasons: Vec::new(),
        };
        let health = BTreeMap::from([
            ("a-healthy".to_owned(), healthy.clone()),
            ("b-excluded".to_owned(), excluded),
        ]);
        let aggregated = aggregate_transport_health(&health);
        assert_eq!(aggregated, vec![healthy]);
    }

    #[test]
    fn leader_watchdog_enforces_recovery_staleness_and_expiry() {
        let at = TimestampNs::new(1_000).unwrap();
        let recovering = evaluate_leader_watchdog("leader", at, 900, 2, true, 3, 200, Some(2_000));
        assert_eq!(recovering.health.status, HealthStatus::Recovering);
        assert!(recovering.health.reasons[0].validate().is_ok());

        let healthy = evaluate_leader_watchdog("leader", at, 900, 3, false, 3, 200, Some(2_000));
        assert_eq!(healthy.health.status, HealthStatus::Healthy);

        let stale = evaluate_leader_watchdog("leader", at, 700, 3, false, 3, 200, Some(2_000));
        assert_eq!(stale.health.status, HealthStatus::Degraded);
        assert!(stale.stale);
        assert_eq!(stale.health.reasons[0].code, "leader_stale");

        let expired = evaluate_leader_watchdog("leader", at, 999, 3, false, 3, 200, Some(1_000));
        assert_eq!(expired.health.status, HealthStatus::Excluded);
        assert!(expired.expired);
        assert_eq!(expired.health.reasons[0].code, "leader_access_expired");
        assert!(expired.health.reasons[0].validate().is_ok());
    }

    #[test]
    fn leader_recovery_counts_only_strict_source_progress() {
        let received_at = TimestampNs::new(1_000).unwrap();
        let mut state = LeaderConnectionState::new(TimestampNs::new(1).unwrap());
        let mut frame = LeaderQuoteFrame {
            source_id: "leader".to_owned(),
            pair: "BTCUSD".to_owned(),
            connection_id: "connection".to_owned(),
            receive_sequence: 1,
            received_at,
            source_sequence: Some(10),
            source_time_ns: Some(900),
            bid_price_micros: Some(1),
            ask_price_micros: Some(3),
            bid_quantity_micros: None,
            ask_quantity_micros: None,
            mid_price_micros: 2,
        };
        assert_eq!(state.observe_unique_frame(&frame), Some(1));
        frame.receive_sequence = 2;
        frame.received_at = TimestampNs::new(1_100).unwrap();
        assert_eq!(state.observe_unique_frame(&frame), None);
        assert_eq!(state.valid_frames_since_failure, 1);
        assert_eq!(state.last_frame_at_ns, 1_000);

        frame.source_sequence = Some(9);
        assert_eq!(state.observe_unique_frame(&frame), None);
        frame.source_sequence = Some(11);
        assert_eq!(state.observe_unique_frame(&frame), Some(2));
        assert_eq!(state.last_frame_at_ns, 1_100);
    }

    #[test]
    fn live_request_rejects_nonpositive_market_window_inputs() {
        let mut request = LiveRunRequest {
            runtime_config_path: PathBuf::from("runtime.json"),
            bound_runtime_config: None,
            math_config_path: PathBuf::from("math.json"),
            bound_math_config: None,
            market_ticker: "KXBTC-TEST".to_owned(),
            series_ticker: "KXBTC".to_owned(),
            market_end_ns: 2_000,
            final_averaging_window_ns: 1_000,
            target_micros: 1,
            final_observation_count: 1,
            settlement_comparison: dms_math::settlement::SettlementComparison::GreaterOrEqual,
            arm_acknowledgement: "arm".to_owned(),
            start_acknowledgement: "start".to_owned(),
        };
        assert!(validate_live_request(&request).is_ok());

        request.final_averaging_window_ns = request.market_end_ns;
        assert!(matches!(
            validate_live_request(&request),
            Err(LiveModeError::Prerequisite(_))
        ));
    }

    #[test]
    fn live_binding_rejects_a_different_post_connect_math_path() {
        let error = validate_live_math_binding_identity(
            Path::new("selected.json"),
            Path::new("bound.json"),
        )
        .expect_err("path mismatch");
        assert!(matches!(error, LiveModeError::BoundMathPathMismatch { .. }));
    }

    #[test]
    fn desktop_control_commands_reach_the_same_supervisor_channel() {
        let (command_tx, command_rx) = mpsc::channel();
        let status = Arc::new(Mutex::new(LiveSessionStatus::connecting(
            "KXBTC-TEST".to_owned(),
        )));
        let handle = LiveSessionHandle {
            command_tx,
            status,
            process_control: Arc::new(LiveProcessControl::default()),
        };
        handle
            .command(LiveControlCommand::Arm {
                acknowledgement: "reviewed arm".to_owned(),
            })
            .expect("arm");
        handle
            .command(LiveControlCommand::Start {
                acknowledgement: "reviewed start".to_owned(),
            })
            .expect("start");
        handle.command(LiveControlCommand::Stop).expect("stop");
        handle
            .command(LiveControlCommand::EngageKill {
                confirmation: "reviewed kill".to_owned(),
            })
            .expect("kill");
        handle
            .command(LiveControlCommand::RequestRecovery {
                code: "UNRECONCILED_ORDER".to_owned(),
            })
            .expect("recovery");

        assert_eq!(command_rx.recv().expect("arm command"), "ARM reviewed arm");
        assert_eq!(
            command_rx.recv().expect("start command"),
            "START reviewed start"
        );
        assert_eq!(command_rx.recv().expect("stop command"), "STOP");
        assert!(
            handle
                .process_control
                .halt_requested
                .load(Ordering::Acquire)
        );
        assert_eq!(
            take_kill_confirmation(&handle.process_control).as_deref(),
            Some("reviewed kill")
        );
        assert_eq!(
            command_rx.recv().expect("kill command"),
            "KILL reviewed kill"
        );
        assert_eq!(
            take_recovery_code(&handle.process_control).as_deref(),
            Some("UNRECONCILED_ORDER")
        );
        assert!(matches!(
            command_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
    }

    #[test]
    fn rollover_lead_covers_two_exchange_round_trips_and_a_handoff_buffer() {
        assert_eq!(rollover_lead_ns(1, 5_000_000_000), 11_000_000_000);
        assert_eq!(
            rollover_lead_ns(20_000_000_000, 5_000_000_000),
            20_000_000_000
        );
    }

    #[test]
    fn rollover_refuses_to_rebind_the_retired_contract() {
        assert!(require_distinct_rollover_market("NEW", Some("OLD")).is_ok());
        assert!(require_distinct_rollover_market("NEW", None).is_ok());
        assert!(require_distinct_rollover_market("OLD", Some("OLD")).is_err());
    }

    #[test]
    fn each_live_market_uses_a_fresh_journal_directory() {
        let root = Path::new("journal-root");
        let run = live_journal_run_directory(root, 123);
        assert_eq!(run, root.join(format!("run-123-{}", std::process::id())));
        assert_eq!(
            live_journal_segment_directory(&run, "KXBTC15M/NEW", 1),
            run.join("segment-0001-kxbtc15m-new")
        );
        assert_ne!(
            live_journal_segment_directory(&run, "KXBTC15M/NEW", 1),
            live_journal_segment_directory(&run, "KXBTC15M/NEW", 2)
        );
    }

    #[test]
    fn rollover_retry_policy_retries_only_transient_exchange_failures() {
        use dms_core::execution::GatewayError;

        assert!(rollover_error_is_retryable(&LiveModeError::Gateway(
            GatewayError::Transport("temporary disconnect".to_owned())
        )));
        assert!(rollover_error_is_retryable(&LiveModeError::Gateway(
            GatewayError::Rejected("HTTP 429 Too Many Requests".to_owned())
        )));
        assert!(rollover_error_is_retryable(&LiveModeError::Gateway(
            GatewayError::Schema(
                "no active, fully bound market exists for series KXBTC15M".to_owned()
            )
        )));
        assert!(rollover_error_is_retryable(&LiveModeError::Gateway(
            GatewayError::Schema(
                "active market is still the retired rollover contract KXBTC15M-OLD".to_owned()
            )
        )));
        assert!(!rollover_error_is_retryable(&LiveModeError::Gateway(
            GatewayError::Schema("invalid market duration".to_owned())
        )));
        assert!(!rollover_error_is_retryable(&LiveModeError::Gateway(
            GatewayError::Rejected("HTTP 500 Internal Server Error".to_owned())
        )));
    }

    #[test]
    fn kalshi_reconnect_backoff_doubles_and_caps_at_thirty_seconds() {
        let mut backoff = Duration::from_secs(1);
        for expected in [2, 4, 8, 16, 30, 30] {
            backoff = next_kalshi_reconnect_backoff(backoff);
            assert_eq!(backoff, Duration::from_secs(expected));
        }
    }

    #[test]
    fn kalshi_reconnect_wait_observes_shutdown_during_long_backoff() {
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            worker_stop.store(true, Ordering::Release);
        });
        let started = Instant::now();
        assert!(stop_aware_wait(&stop, Duration::from_secs(30)));
        setter.join().expect("stop setter");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn supervisor_runtime_waits_for_the_global_gate_before_committing() {
        let processing_gate = frame_processing_gate();
        let runtime = Arc::new(Mutex::new(Vec::new()));
        let transport_guard = processing_gate.lock().expect("transport gate");
        let worker_gate = Arc::clone(&processing_gate);
        let worker_runtime = Arc::clone(&runtime);
        let (attempt_tx, attempt_rx) = mpsc::channel();
        let supervisor = std::thread::spawn(move || {
            attempt_tx.send(()).expect("attempt signal");
            let (_processing_guard, mut runtime) =
                lock_supervisor_runtime(&worker_gate, &worker_runtime).expect("ordered lock");
            runtime.push("maker-expiry");
        });

        attempt_rx.recv().expect("supervisor attempt");
        runtime
            .try_lock()
            .expect("supervisor must wait on the gate before taking runtime")
            .push("transport");
        drop(transport_guard);
        supervisor.join().expect("supervisor join");

        assert_eq!(
            runtime.lock().expect("final runtime").as_slice(),
            ["transport", "maker-expiry"]
        );
    }
}
