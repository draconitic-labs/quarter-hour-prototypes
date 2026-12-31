//! Desktop-facing asynchronous replay and shadow sessions.
//!
//! The desktop needs replay and shadow runs it can start, observe, and stop
//! without owning the live lifecycle. This module is a typed wrapper around the
//! existing [`execute_replay`] and [`execute_shadow`] production paths: it adds
//! a worker thread, an observable phase, a bounded stop request, and one typed
//! status the webview can render. It publishes the exact
//! [`ReplayExecutionReport`] those paths produce rather than a parallel summary,
//! so there is one replay/shadow/live coordinator and selector path and one
//! decision-report shape.
//!
//! # Authority
//!
//! A session has no live authority by construction. [`execute_replay`] and
//! [`execute_shadow`] attach `NoWriteSink`, so the session builds no gateway, no
//! credential source, no feed, and no writer lease, and the handle exposes no
//! ARM, START, or order-write entry point. The published
//! [`DesktopSessionAuthority`] carries the production path's own witnesses
//! instead of restating them.
//!
//! # Mathematics
//!
//! Nothing here evaluates, reinterprets, or asserts mathematics. The model
//! artifact identity published in the summary is copied from the supplied
//! `MathConfig`; `crates/dms-math` owns mathematical correctness.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use dms_core::config::RuntimeConfig;
use dms_domain::EngineMode;
use serde::Serialize;
use thiserror::Error;

use crate::preflight::BoundMathConfig;
use crate::replay_mode::{
    ReplayExecutionReport, ReplayMarketContract, ReplayModeError, execute_replay,
    execute_replay_bound, execute_shadow, execute_shadow_bound,
};

/// The two modes a desktop session may run. Live is deliberately absent: it
/// requires the credential-owning supervised path, not this wrapper.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DesktopSessionMode {
    Replay,
    Shadow,
}

impl DesktopSessionMode {
    /// The engine mode the runtime configuration must declare for this session.
    pub const fn engine_mode(self) -> EngineMode {
        match self {
            Self::Replay => EngineMode::Replay,
            Self::Shadow => EngineMode::Shadow,
        }
    }
}

impl TryFrom<EngineMode> for DesktopSessionMode {
    type Error = DesktopSessionError;

    fn try_from(mode: EngineMode) -> Result<Self, Self::Error> {
        match mode {
            EngineMode::Replay => Ok(Self::Replay),
            EngineMode::Shadow => Ok(Self::Shadow),
            EngineMode::Live => Err(DesktopSessionError::UnsupportedMode(mode)),
        }
    }
}

/// Where a session is in its bounded lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DesktopSessionPhase {
    /// Spawned; no file has been opened.
    Queued,
    /// Request, runtime configuration, deployment manifests, and mathematical
    /// configuration are being validated. No output exists yet.
    Validating,
    /// The deterministic file replay is running through the production
    /// coordinator. Journal and decision outputs are being written.
    Evaluating,
    /// The replay finished and the terminal summary is published.
    Completed,
    /// The session failed closed. No summary is published.
    Failed,
    /// A stop request arrived before evaluation began, so no evaluation ran and
    /// no journal or decision artifact was created.
    StoppedBeforeEvaluation,
}

impl DesktopSessionPhase {
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::StoppedBeforeEvaluation
        )
    }
}

/// What a session may do to the exchange, as witnessed by the production path
/// it ran. Every field is expected to stay false or zero for replay and shadow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct DesktopSessionAuthority {
    pub credentials_loaded: bool,
    pub feed_connected: bool,
    pub writer_lease_acquired: bool,
    pub arm_or_start_available: bool,
    pub exchange_write_authority: bool,
    pub order_writes: u64,
}

impl DesktopSessionAuthority {
    /// The only authority a desktop replay or shadow session ever holds.
    pub const NONE: Self = Self {
        credentials_loaded: false,
        feed_connected: false,
        writer_lease_acquired: false,
        arm_or_start_available: false,
        exchange_write_authority: false,
        order_writes: 0,
    };

    /// Carries the production report's own authority witnesses. The writer
    /// lease and ARM/START remain false because only `live_mode` constructs
    /// them; this path attaches `NoWriteSink`.
    fn from_report(report: &ReplayExecutionReport) -> Self {
        Self {
            credentials_loaded: report.credentials_read,
            feed_connected: report.network_connected,
            writer_lease_acquired: false,
            arm_or_start_available: false,
            exchange_write_authority: report.order_writes > 0,
            order_writes: report.order_writes,
        }
    }
}

/// What a stop request actually achieved. Never claims an interruption that did
/// not happen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StopAcknowledgement {
    /// Evaluation had not begun. It will not begin: no journal record, no
    /// decision artifact, and no exchange-visible work exists or will exist.
    UnstartedWorkPrevented,
    /// The deterministic file replay is already running and cannot be
    /// interrupted safely, so it completes atomically and then publishes its
    /// terminal summary. The stop is recorded but changes nothing.
    RunningReplayCompletesAtomically,
    /// The session already reached a terminal phase, so the stop changes
    /// nothing.
    AlreadyFinished,
}

/// The exact inputs and outputs of one bounded session.
#[derive(Debug, Clone)]
pub struct DesktopSessionRequest {
    pub mode: DesktopSessionMode,
    pub runtime_config_path: PathBuf,
    /// Exact in-memory profile binding used by the desktop. `None` preserves
    /// the CLI/file-backed path for callers that do not own a bound profile.
    pub bound_runtime_config: Option<RuntimeConfig>,
    /// Exact parsed-and-hashed math configuration authorized by the desktop.
    pub bound_math_config: Option<BoundMathConfig>,
    /// Market/series and settlement contract the recording must prove.
    pub market_contract: Option<ReplayMarketContract>,
    pub math_config_path: PathBuf,
    pub events_path: PathBuf,
    pub journal_path: PathBuf,
    pub decisions_path: PathBuf,
    pub fail_on_sequence_gap: bool,
}

#[derive(Debug, Error)]
pub enum DesktopSessionError {
    #[error(
        "desktop replay and shadow sessions refuse engine mode {0:?}: a live run requires the supervised credential-owning path"
    )]
    UnsupportedMode(EngineMode),
    #[error("{field} must be a non-empty path")]
    EmptyPath { field: &'static str },
    #[error("{field} is not an existing file: {path}")]
    MissingInputFile { field: &'static str, path: PathBuf },
    #[error(
        "desktop binding must supply runtime config, math config, and market contract together"
    )]
    IncompleteDesktopBinding,
    #[error("{0}")]
    Execution(#[from] ReplayModeError),
    #[error("session mode {expected:?} does not match the evaluated report mode {actual:?}")]
    ModeMismatch {
        expected: EngineMode,
        actual: EngineMode,
    },
}

/// Everything the desktop can observe about a session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DesktopSessionStatus {
    pub mode: DesktopSessionMode,
    pub phase: DesktopSessionPhase,
    pub finished: bool,
    pub stop_requested: bool,
    pub authority: DesktopSessionAuthority,
    /// The production replay report: strategy and configuration identity,
    /// receive-time input manifest and hash, event and decision totals,
    /// first/last decision identity, decision artifact path and hash, and the
    /// supplied model artifact identity. Present only on
    /// [`DesktopSessionPhase::Completed`].
    pub summary: Option<ReplayExecutionReport>,
    pub error: Option<String>,
}

/// The observable state shared by the handle and its worker.
struct SessionState {
    status: Mutex<DesktopSessionStatus>,
}

impl SessionState {
    fn new(mode: DesktopSessionMode) -> Self {
        Self {
            status: Mutex::new(DesktopSessionStatus {
                mode,
                phase: DesktopSessionPhase::Queued,
                finished: false,
                stop_requested: false,
                authority: DesktopSessionAuthority::NONE,
                summary: None,
                error: None,
            }),
        }
    }

    /// A poisoned status mutex must not hide the session's truth from the
    /// desktop, so the recovered value is used.
    fn lock(&self) -> MutexGuard<'_, DesktopSessionStatus> {
        self.status.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn status(&self) -> DesktopSessionStatus {
        self.lock().clone()
    }

    /// Enters `phase` unless a stop request won the race. Returning `false`
    /// means the session is already terminal and the caller must not start the
    /// work `phase` describes.
    fn begin(&self, phase: DesktopSessionPhase) -> bool {
        let mut status = self.lock();
        if status.finished {
            return false;
        }
        if status.stop_requested {
            status.phase = DesktopSessionPhase::StoppedBeforeEvaluation;
            status.finished = true;
            return false;
        }
        status.phase = phase;
        true
    }

    fn fail(&self, error: &DesktopSessionError) {
        let mut status = self.lock();
        status.phase = DesktopSessionPhase::Failed;
        status.finished = true;
        status.authority = DesktopSessionAuthority::NONE;
        status.summary = None;
        status.error = Some(error.to_string());
    }

    fn complete(&self, report: ReplayExecutionReport) {
        let expected = {
            let status = self.lock();
            status.mode.engine_mode()
        };
        if report.mode != expected {
            // Unreachable through the production paths, which stamp the mode
            // they enforced. Refuse rather than publish a mismatched summary.
            self.fail(&DesktopSessionError::ModeMismatch {
                expected,
                actual: report.mode,
            });
            return;
        }
        let mut status = self.lock();
        status.authority = DesktopSessionAuthority::from_report(&report);
        status.phase = DesktopSessionPhase::Completed;
        status.finished = true;
        status.summary = Some(report);
        status.error = None;
    }

    fn request_stop(&self) -> StopAcknowledgement {
        let mut status = self.lock();
        if status.finished || status.phase.is_terminal() {
            return StopAcknowledgement::AlreadyFinished;
        }
        status.stop_requested = true;
        match status.phase {
            DesktopSessionPhase::Queued | DesktopSessionPhase::Validating => {
                StopAcknowledgement::UnstartedWorkPrevented
            }
            DesktopSessionPhase::Evaluating => {
                StopAcknowledgement::RunningReplayCompletesAtomically
            }
            DesktopSessionPhase::Completed
            | DesktopSessionPhase::Failed
            | DesktopSessionPhase::StoppedBeforeEvaluation => StopAcknowledgement::AlreadyFinished,
        }
    }
}

/// A running desktop replay or shadow session.
///
/// The handle deliberately exposes only observation and a bounded stop. There is
/// no ARM, START, order, or credential entry point.
pub struct DesktopSessionHandle {
    state: Arc<SessionState>,
    worker: JoinHandle<()>,
}

impl DesktopSessionHandle {
    /// The current observable status. Never blocks on the replay.
    pub fn status(&self) -> DesktopSessionStatus {
        self.state.status()
    }

    /// Requests a bounded stop and reports exactly what it achieved.
    pub fn request_stop(&self) -> StopAcknowledgement {
        self.state.request_stop()
    }

    /// Waits for the terminal status.
    pub fn join(self) -> DesktopSessionStatus {
        let worker_result = self.worker.join();
        if worker_result.is_err() {
            let mut status = self.state.lock();
            if !status.finished {
                status.phase = DesktopSessionPhase::Failed;
                status.finished = true;
                status.authority = DesktopSessionAuthority::NONE;
                status.summary = None;
                status.error = Some("the desktop session worker panicked".to_owned());
            }
        }
        self.state.status()
    }
}

/// Spawns a replay or shadow session on its own thread.
///
/// The session validates first and fails closed on a mode mismatch, an invalid
/// or missing input, or an existing output. It never loads credentials, never
/// connects a feed, never acquires the live writer lease, and never gains
/// exchange-write authority.
pub fn spawn_desktop_session(request: DesktopSessionRequest) -> DesktopSessionHandle {
    let state = Arc::new(SessionState::new(request.mode));
    let worker_state = Arc::clone(&state);
    let worker = std::thread::spawn(move || run_session(&request, &worker_state));
    DesktopSessionHandle { state, worker }
}

fn run_session(request: &DesktopSessionRequest, state: &SessionState) {
    if !state.begin(DesktopSessionPhase::Validating) {
        return;
    }
    if let Err(error) = validate_request(request) {
        state.fail(&error);
        return;
    }
    if !state.begin(DesktopSessionPhase::Evaluating) {
        return;
    }
    let evaluated = match (
        request.mode,
        request.bound_runtime_config.clone(),
        request.bound_math_config.clone(),
        request.market_contract.clone(),
    ) {
        (DesktopSessionMode::Replay, Some(config), Some(math), Some(contract)) => {
            execute_replay_bound(
                config,
                math,
                contract,
                &request.runtime_config_path,
                &request.math_config_path,
                &request.events_path,
                &request.journal_path,
                &request.decisions_path,
                request.fail_on_sequence_gap,
            )
        }
        (DesktopSessionMode::Shadow, Some(config), Some(math), Some(contract)) => {
            execute_shadow_bound(
                config,
                math,
                contract,
                &request.runtime_config_path,
                &request.math_config_path,
                &request.events_path,
                &request.journal_path,
                &request.decisions_path,
                request.fail_on_sequence_gap,
            )
        }
        (DesktopSessionMode::Replay, None, None, None) => execute_replay(
            &request.runtime_config_path,
            &request.math_config_path,
            &request.events_path,
            &request.journal_path,
            &request.decisions_path,
            request.fail_on_sequence_gap,
        ),
        (DesktopSessionMode::Shadow, None, None, None) => execute_shadow(
            &request.runtime_config_path,
            &request.math_config_path,
            &request.events_path,
            &request.journal_path,
            &request.decisions_path,
            request.fail_on_sequence_gap,
        ),
        _ => return state.fail(&DesktopSessionError::IncompleteDesktopBinding),
    };
    match evaluated {
        Ok(report) => state.complete(report),
        Err(error) => state.fail(&DesktopSessionError::Execution(error)),
    }
}

fn validate_request(request: &DesktopSessionRequest) -> Result<(), DesktopSessionError> {
    let bound_count = usize::from(request.bound_runtime_config.is_some())
        + usize::from(request.bound_math_config.is_some())
        + usize::from(request.market_contract.is_some());
    if bound_count != 0 && bound_count != 3 {
        return Err(DesktopSessionError::IncompleteDesktopBinding);
    }
    for (field, path) in [
        ("runtime_config_path", &request.runtime_config_path),
        ("math_config_path", &request.math_config_path),
        ("events_path", &request.events_path),
    ] {
        require_existing_file(field, path)?;
    }
    for (field, path) in [
        ("journal_path", &request.journal_path),
        ("decisions_path", &request.decisions_path),
    ] {
        require_non_empty(field, path)?;
    }
    Ok(())
}

fn require_existing_file(field: &'static str, path: &Path) -> Result<(), DesktopSessionError> {
    require_non_empty(field, path)?;
    if !path.is_file() {
        return Err(DesktopSessionError::MissingInputFile {
            field,
            path: path.to_path_buf(),
        });
    }
    Ok(())
}

fn require_non_empty(field: &'static str, path: &Path) -> Result<(), DesktopSessionError> {
    if path.as_os_str().is_empty() {
        return Err(DesktopSessionError::EmptyPath { field });
    }
    Ok(())
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use dms_core::coordinator::{EngineEvent, EventMarketIdentity, ExecutableQuotes};
    use dms_domain::{CountMicros, DecisionRecord, PriceMicros, TimestampNs};
    use dms_math::settlement::SettlementComparison;
    use dms_math::{BandConfig, MathConfig, ModelArtifact, Observation};
    use serde_json::json;
    use sha2::{Digest, Sha256};

    use super::*;

    const SECOND: i64 = 1_000_000_000;
    /// The fixture capture's exact receive sequence.
    const EVENT_SEQUENCES: [i64; 4] = [1, 2, 3, 4];
    const EVENT_COUNT: usize = EVENT_SEQUENCES.len();

    static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

    /// A fresh directory holding one session's inputs and outputs. Every path a
    /// session touches stays inside it, so the tests can prove which files were
    /// created and which were not.
    fn session_directory(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let ordinal = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        let directory =
            std::env::temp_dir().join(format!("dms-desktop-{name}-{nanos}-{ordinal:04}"));
        fs::create_dir_all(&directory).expect("session directory");
        directory
    }

    /// The reviewed runtime template, bound to test-only values, with `mode`
    /// selected by the caller. The live-only paths are absolute and inside the
    /// session directory so a test can assert they were never created.
    #[allow(clippy::too_many_lines)]
    fn runtime_config(directory: &Path, mode: &str) -> PathBuf {
        let manifest_path = directory.join("deployment-manifest.json");
        fs::write(&manifest_path, b"{\"reviewed\":true}\n").expect("manifest");
        let manifest_sha256 = format!(
            "{:x}",
            Sha256::digest(fs::read(&manifest_path).expect("manifest bytes"))
        );
        let mut encoded =
            include_str!("../../../config/runtime.operator-required.template.json").to_owned();
        for (token, replacement) in [
            ("OPERATOR_REQUIRED_live_shadow_or_replay", "\"replay\""),
            ("OPERATOR_REQUIRED_SERIES_FILTER", "\"KXBTC\""),
            ("OPERATOR_REQUIRED_HTTPS_URL", "\"https://example.invalid\""),
            ("OPERATOR_REQUIRED_WSS_URL", "\"wss://example.invalid\""),
            ("OPERATOR_REQUIRED_SCHEMA_VERSION", "\"test-v1\""),
            (
                "OPERATOR_REQUIRED_ENVIRONMENT_VARIABLE_NAME",
                "\"DMS_TEST_NEVER_READ\"",
            ),
            ("OPERATOR_REQUIRED_HOST", "\"example.invalid\""),
            ("OPERATOR_REQUIRED_CURRENT_SERIES_FEE_TYPE", "\"quadratic\""),
            ("OPERATOR_REQUIRED_CURRENT_FEE_SCHEDULE_ID", "\"test-fee\""),
            ("OPERATOR_REQUIRED_EXACT_ARM_TEXT", "\"arm-test\""),
            ("OPERATOR_REQUIRED_EXACT_START_TEXT", "\"start-test\""),
            ("OPERATOR_REQUIRED_EXACT_KILL_TEXT", "\"kill-test\""),
            ("OPERATOR_REQUIRED_LOCAL_PATH", "\"test-path\""),
            (
                "OPERATOR_REQUIRED_SHA256",
                "\"0000000000000000000000000000000000000000000000000000000000000000\"",
            ),
            ("OPERATOR_REQUIRED_SOURCE_ID", "\"coinbase\""),
            ("OPERATOR_REQUIRED_PAIR", "\"btcusd\""),
            ("OPERATOR_REQUIRED_JSON_VALUE", "{}"),
            (
                "OPERATOR_REQUIRED_bitstamp_coinbase_paxos_kraken_gemini_bullish_crypto_com_or_lmax_digital",
                "\"coinbase\"",
            ),
            (
                "OPERATOR_REQUIRED_snapshot_each_message_or_snapshot_then_delta",
                "\"snapshot_each_message\"",
            ),
            (
                "OPERATOR_REQUIRED_taker_at_cross_or_maker",
                "\"taker_at_cross\"",
            ),
            ("OPERATOR_REQUIRED_BOOL", "true"),
            ("OPERATOR_REQUIRED_CURRENT_FEE_EFFECTIVE_I64", "1"),
            ("OPERATOR_REQUIRED_CURRENT_FEE_EXPIRY_I64_OR_NULL", "null"),
            ("OPERATOR_REQUIRED_CURRENT_NONNEGATIVE_I64", "0"),
            ("OPERATOR_REQUIRED_CURRENT_NONZERO_U32", "1"),
            ("OPERATOR_REQUIRED_CURRENT_POSITIVE_I64", "1"),
            ("OPERATOR_REQUIRED_CURRENT_RESOLVED_U32", "0"),
            ("OPERATOR_REQUIRED_NONNEGATIVE_I64", "0"),
            ("OPERATOR_REQUIRED_NONZERO_U16", "1"),
            ("OPERATOR_REQUIRED_NONZERO_U32", "2"),
            ("OPERATOR_REQUIRED_NONZERO_U64", "2"),
            ("OPERATOR_REQUIRED_POSITIVE_I64", "10000"),
            ("OPERATOR_REQUIRED_COUNT_MICROS", "10000"),
            ("OPERATOR_REQUIRED_I32", "0"),
            ("OPERATOR_REQUIRED_I64", "1"),
            ("OPERATOR_REQUIRED_U32", "1"),
            (
                "OPERATOR_REQUIRED_U32_BELOW_1000000_ZERO_DISABLES_RUNNERS",
                "0",
            ),
            ("OPERATOR_REQUIRED_U32_IN_1_TO_1000000", "500000"),
            ("OPERATOR_REQUIRED_U32_PPM_ZERO_DISABLES", "0"),
            ("OPERATOR_REQUIRED_U32_ZERO_DISABLES", "0"),
        ] {
            encoded = encoded.replace(&format!("\"{token}\""), replacement);
        }
        assert!(!encoded.contains("OPERATOR_REQUIRED"));
        let mut value: serde_json::Value = serde_json::from_str(&encoded).expect("template JSON");
        value["mode"] = json!(mode);
        for role in [
            "constituent_manifest_source",
            "constituent_pair_manifest_source",
            "accepted_asset_manifest_source",
            "exchange_terms_manifest_policy",
        ] {
            value[role]["path"] = json!(manifest_path);
            value[role]["expected_sha256"] = json!(manifest_sha256);
        }
        value["kalshi_execution_policy"]["writer_lease_path"] = json!(writer_lease(directory));
        value["kill_switch_config"]["file_path"] = json!(kill_switch(directory));
        value["critical_journal_config"]["directory"] = json!(live_journal_directory(directory));
        value["maker_quote_lifecycle_config"]["maximum_rest_ns"] = json!(2);
        value["maker_quote_lifecycle_config"]["cancel_before_valid_until_ns"] = json!(1);
        value["order_rate_policy"]["burst_tokens"] = json!(2);
        value["cancel_reserve_policy"]["reserved_write_tokens"] = json!(1);
        let path = directory.join("runtime.json");
        fs::write(
            &path,
            serde_json::to_vec_pretty(&value).expect("runtime JSON"),
        )
        .expect("write runtime config");
        path
    }

    fn writer_lease(directory: &Path) -> PathBuf {
        directory.join("writer-lease")
    }

    fn kill_switch(directory: &Path) -> PathBuf {
        directory.join("kill-switch")
    }

    fn live_journal_directory(directory: &Path) -> PathBuf {
        directory.join("live-journal")
    }

    fn jet() -> dms_math::jets::JetConfig {
        dms_math::jets::JetConfig {
            order: 1,
            span_ns: 60 * SECOND,
            half_life_ns: 2 * SECOND,
            ridge: 1e-9,
            minimum_samples: 3,
            huber_delta: None,
        }
    }

    fn hazard(intercept: f64) -> dms_math::extremum::HazardModel {
        dms_math::extremum::HazardModel {
            intercept,
            coefficients: vec![0.0; dms_math::extremum::TurningFeatures::WIDTH],
            maximum_intensity: 50.0,
        }
    }

    /// A structurally valid, deliberately uncalibrated mathematical
    /// configuration. Its numbers are test inputs, not a mathematical claim.
    #[allow(clippy::too_many_lines)]
    fn math_config(directory: &Path) -> PathBuf {
        let config = MathConfig {
            model_version: "desktop-session-test-1".to_owned(),
            artifact: ModelArtifact {
                artifact_id: "desktop-session-artifact-1".to_owned(),
                feature_schema: "flagship-features-v3".to_owned(),
                calibration_method: "structural-uncalibrated".to_owned(),
                trained_through_ns: 0,
                valid_until_ns: None,
                source_data_sha256: String::new(),
                entry_calibration: None,
            },
            methodology: dms_math::brti::MethodologyParameters::brti_v16_8(),
            spacing: dms_math::mesh::SpacingStatus::CalibratedEnsemble {
                candidate_family: "depth-proportional".to_owned(),
                posterior_weights: vec![0.6, 0.4],
                fitted_through_sequence: 0,
                validation_window_ns: 60 * SECOND,
                uncertainty: 0.25,
            },
            spacing_hypotheses: vec![10.0, 20.0],
            ensemble_learning_rate: 0.2,
            ensemble_online_learning: false,
            constituent_manifest_id: "constituents-test".to_owned(),
            pair_manifest_id: "pairs-test".to_owned(),
            official_jet: jet(),
            fair_jet: jet(),
            market_jet: jet(),
            latent: dms_math::transport::LatentOddsConfig {
                reversion_per_second: 0.5,
                quote_gain: 0.4,
            },
            kernel: dms_math::transport::ResponseKernelConfig {
                lags: 4,
                step: 0.3,
                regularization: 1e-6,
            },
            kernel_step_ns: 100_000_000,
            bands: vec![BandConfig {
                angular_frequency: std::f64::consts::TAU / 16.0,
                decay: 0.9,
                smoothing: 0.05,
            }],
            minimum_coherence: 0.05,
            minimum_band_samples: 4,
            area_half_life_steps: 64.0,
            turning: dms_math::extremum::TurningModel {
                profit: hazard(-1.0),
                adverse: hazard(-1.0),
                driver_break: hazard(-2.0),
                quote_loss: hazard(-2.0),
            },
            explanation: dms_math::extremum::ExplanationModel {
                scores: (0..11)
                    .map(|_| dms_math::extremum::ExplanationScore {
                        intercept: 0.0,
                        coefficients: vec![0.0; dms_math::extremum::ExplanationFeatures::WIDTH],
                    })
                    .collect(),
            },
            explanation_floor: 0.2,
            explanation_cap: 3.0,
            book_hawkes: dms_math::extremum::HawkesConfig {
                background: 0.5,
                excitation_gain: 0.2,
                decay: 1.0,
            },
            benchmark_hawkes: dms_math::extremum::HawkesConfig {
                background: 0.2,
                excitation_gain: 0.1,
                decay: 1.0,
            },
            benchmark_innovation_threshold: 0.5,
            impulse_log_odds_threshold: 1e-6,
            envelope: dms_math::validity::ValidityEnvelope {
                model: "flagship-baseline".to_owned(),
                maximum_age_ns: 5 * SECOND,
                minimum_effective_sample_size: 1.0,
                maximum_condition_proxy: 1.0e9,
                bounds: Vec::new(),
                recovery_passes: 2,
                exclude_after_failures: 3,
                degraded_uncertainty_multiplier: 3.0,
            },
            lane_window: 16,
            horizons_ns: vec![SECOND, 3 * SECOND],
            quantities: vec![CountMicros::new(1_000_000).expect("quantity")],
            impulse_window_ns: SECOND,
            costs: dms_math::evidence::CostModel {
                entry_fee_micros: 0,
                exit_fee_micros: 0,
                slippage_micros: 500,
                latency_reserve_micros: 500,
            },
            expected_shortfall_alpha_ppm: 50_000,
            signal_validity_ns: 3 * SECOND,
            volatility_per_root_second: 5.0,
            dynamics: dms_math::dynamics::DynamicsConfig::default(),
            sequential: dms_math::dynamics::SequentialConfig::default(),
            latency_reserve_seconds: 0.05,
            adverse_excursion_micros: 20_000,
            adverse_sigma_multiplier: 2.0,
            family_reliability: dms_math::FamilyReliability {
                settlement_fair: 1.0,
                dual_momentum: 1.0,
                timing_transport: 1.0,
                extremum: 1.0,
                public_trade_flow: 1.0,
            },
            continuation_risk_lambda: 0.5,
            favorable_barrier_offset_micros: 30_000,
            thesis: dms_math::ThesisConfig {
                confirmations_required: 2,
                decay_retracement_sigma: 1.0,
                break_retracement_sigma: 2.5,
                opposing_mass_threshold: 0.75,
                maximum_drift_projection_log_odds: 0.5,
            },
            uncertainty: dms_math::mesh::UncertaintyInputs {
                feed: 0.01,
                retrieval: 0.01,
                pair: 0.005,
                active_set: 0.005,
                forecast: 0.02,
            },
            log_odds_variance_floor: 1e-4,
            alignment_initial_bias_levels: None,
            alignment_initial_residual_variance_levels: None,
            alignment_smoothing: 0.2,
            fidelity_minimum_observations: 8,
            fidelity_tolerance_levels: 50.0,
            microstructure_smoothing: 0.1,
            quote_maximum_age_ns: 5 * SECOND,
            benchmark_maximum_age_ns: 5 * SECOND,
            leader: None,
            predicted_official: None,
            prediction_market: None,
            public_trade: None,
            maker_fill_share: 0.3,
            touch_churn_share: 0.5,
            inventory_risk_aversion: Some(0.05),
            convergence_window_ns: 120 * SECOND,
            convergence_epsilon: 0.02,
        };
        let path = directory.join("math.json");
        fs::write(
            &path,
            serde_json::to_vec_pretty(&config).expect("math JSON"),
        )
        .expect("write math config");
        path
    }

    fn fitted_math_config(
        directory: &Path,
        _runtime_config_path: &Path,
        valid_until_ns: i64,
    ) -> PathBuf {
        let structural_path = math_config(directory);
        let mut config: MathConfig = serde_json::from_slice(
            &fs::read(&structural_path).expect("read structural math config"),
        )
        .expect("parse structural math config");
        config.public_trade = None;
        config.artifact.calibration_method = "replay-fit-test-v1".to_owned();
        config.artifact.trained_through_ns = 1;
        config.artifact.valid_until_ns = Some(valid_until_ns);
        config.artifact.source_data_sha256 = "a".repeat(64);
        config.artifact.entry_calibration = None;
        let path = directory.join("math-fitted.json");
        fs::write(
            &path,
            serde_json::to_vec_pretty(&config).expect("fitted math JSON"),
        )
        .expect("write fitted math config");
        path
    }

    fn market_contract() -> ReplayMarketContract {
        ReplayMarketContract {
            market_ticker: "KXBTC-TEST".to_owned(),
            series_ticker: "KXBTC".to_owned(),
            end_ns: 10 * SECOND,
            averaging_ns: SECOND,
            target_micros: 100_000_000_000,
            final_observation_count: 1,
            comparison: SettlementComparison::GreaterOrEqual,
        }
    }

    fn fully_bound_request(
        directory: &Path,
        mode: DesktopSessionMode,
        config_mode: &str,
        valid_until_ns: i64,
    ) -> DesktopSessionRequest {
        let mut request = request(directory, mode, config_mode);
        request.bound_runtime_config =
            Some(crate::preflight::load_config(&request.runtime_config_path).expect("runtime"));
        request.math_config_path =
            fitted_math_config(directory, &request.runtime_config_path, valid_until_ns);
        request.bound_math_config = Some(
            crate::preflight::validate_math_config_at(&request.math_config_path, None)
                .expect("bound math"),
        );
        request.market_contract = Some(market_contract());
        request
    }

    /// A fixture-authored ordered receive-time capture. It is not a real feed,
    /// fill, or order.
    fn events(directory: &Path, runtime_config_path: &Path) -> PathBuf {
        let (_, runtime_report) =
            crate::preflight::validate_config(runtime_config_path).expect("validated runtime");
        let source_manifest_id =
            crate::manifest_identity::source_manifest_id(&runtime_report.manifests);
        let mut encoded = String::new();
        for &ordinal in &EVENT_SEQUENCES {
            let sequence = ordinal as u64;
            let event = EngineEvent {
                event_id: format!("fixture-event-{sequence}"),
                receive_sequence: sequence,
                received_at: TimestampNs::new(ordinal * SECOND).expect("receive time"),
                execution_update: false,
                market_identity: Some(EventMarketIdentity {
                    market_ticker: "KXBTC-TEST".to_owned(),
                    series_ticker: "KXBTC".to_owned(),
                }),
                features: Vec::new(),
                math_observation: Some(if ordinal == 1 {
                    Observation::Batch {
                        observations: vec![
                            Observation::MarketWindow {
                                start_ns: Some(0),
                                end_ns: 10 * SECOND,
                                averaging_ns: SECOND,
                                expected_determination_ns: Some(10 * SECOND),
                                latest_determination_ns: None,
                                formal_expiration_ns: None,
                                settlement_timer_ns: None,
                                target_micros: 100_000_000_000,
                                final_observation_count: 1,
                                comparison: SettlementComparison::GreaterOrEqual,
                            },
                            Observation::OfficialRelay {
                                value_micros: 100_000_000_000 + ordinal * 1_000_000,
                                effective_time_ns: None,
                                accumulator: None,
                            },
                        ],
                    }
                } else {
                    Observation::OfficialRelay {
                        value_micros: 100_000_000_000 + ordinal * 1_000_000,
                        effective_time_ns: None,
                        accumulator: None,
                    }
                }),
                quotes: Some(ExecutableQuotes {
                    yes_bid: PriceMicros::new(480_000).expect("yes bid"),
                    yes_ask: PriceMicros::new(520_000).expect("yes ask"),
                    no_bid: PriceMicros::new(480_000).expect("no bid"),
                    no_ask: PriceMicros::new(520_000).expect("no ask"),
                }),
                lane_health: Vec::new(),
                source_manifest_id: source_manifest_id.clone(),
            };
            encoded.push_str(&serde_json::to_string(&event).expect("event JSON"));
            encoded.push('\n');
        }
        let path = directory.join("events.jsonl");
        fs::write(&path, encoded).expect("write events");
        path
    }

    fn request(
        directory: &Path,
        mode: DesktopSessionMode,
        config_mode: &str,
    ) -> DesktopSessionRequest {
        let runtime_config_path = runtime_config(directory, config_mode);
        let events_path = events(directory, &runtime_config_path);
        DesktopSessionRequest {
            mode,
            runtime_config_path,
            bound_runtime_config: None,
            bound_math_config: None,
            market_contract: None,
            math_config_path: math_config(directory),
            events_path,
            journal_path: directory.join("session-journal"),
            decisions_path: directory.join("decisions.jsonl"),
            fail_on_sequence_gap: true,
        }
    }

    fn run(request: DesktopSessionRequest) -> DesktopSessionStatus {
        spawn_desktop_session(request).join()
    }

    fn completed(status: &DesktopSessionStatus) -> &ReplayExecutionReport {
        assert_eq!(status.phase, DesktopSessionPhase::Completed, "{status:?}");
        assert!(status.finished);
        assert_eq!(status.error, None);
        status.summary.as_ref().expect("terminal summary")
    }

    fn file_sha256(path: &Path) -> String {
        format!(
            "{:x}",
            Sha256::digest(fs::read(path).expect("hash target bytes"))
        )
    }

    #[test]
    fn replay_and_shadow_stay_separate_modes_on_one_production_path() {
        let replay_directory = session_directory("replay-mode");
        let replay = run(request(
            &replay_directory,
            DesktopSessionMode::Replay,
            "replay",
        ));
        let replay_report = completed(&replay);
        assert_eq!(replay.mode, DesktopSessionMode::Replay);
        assert_eq!(replay_report.mode, EngineMode::Replay);

        let shadow_directory = session_directory("shadow-mode");
        let shadow = run(request(
            &shadow_directory,
            DesktopSessionMode::Shadow,
            "shadow",
        ));
        let shadow_report = completed(&shadow);
        assert_eq!(shadow.mode, DesktopSessionMode::Shadow);
        assert_eq!(shadow_report.mode, EngineMode::Shadow);

        // Every persisted decision carries the mode it was evaluated under, so
        // a shadow artifact can never be read back as a replay artifact.
        for (path, mode) in [
            (&replay_report.decisions_path, EngineMode::Replay),
            (&shadow_report.decisions_path, EngineMode::Shadow),
        ] {
            let decisions = fs::read_to_string(path).expect("decision artifact");
            let records = decisions
                .lines()
                .map(|line| serde_json::from_str::<DecisionRecord>(line).expect("decision record"))
                .collect::<Vec<_>>();
            assert_eq!(records.len(), EVENT_COUNT);
            assert!(records.iter().all(|record| record.mode == mode));
        }

        // A shadow-mode configuration cannot be run as a replay session.
        let mismatch_directory = session_directory("mode-mismatch");
        let mismatch = run(request(
            &mismatch_directory,
            DesktopSessionMode::Replay,
            "shadow",
        ));
        assert_eq!(mismatch.phase, DesktopSessionPhase::Failed);
        assert!(mismatch.summary.is_none());
        let message = mismatch.error.expect("mode mismatch error");
        assert!(message.contains("mode must be Replay"), "{message}");
        assert!(!mismatch_directory.join("decisions.jsonl").exists());
        assert!(!mismatch_directory.join("session-journal").exists());
    }

    #[test]
    fn desktop_session_uses_the_exact_bound_runtime_profile() {
        let directory = session_directory("bound-profile");
        let mut request = fully_bound_request(
            &directory,
            DesktopSessionMode::Replay,
            "shadow",
            20 * SECOND,
        );
        let mut bound = request
            .bound_runtime_config
            .take()
            .expect("bound runtime config");
        bound.mode = EngineMode::Replay;
        request.bound_runtime_config = Some(bound);
        let status = run(request);
        let report = completed(&status);
        assert_eq!(report.mode, EngineMode::Replay);
    }

    #[test]
    fn desktop_binding_executes_the_exact_parsed_math_after_file_mutation() {
        let directory = session_directory("bound-artifact-mutation");
        let request = fully_bound_request(
            &directory,
            DesktopSessionMode::Replay,
            "replay",
            20 * SECOND,
        );
        let bound_hash = request
            .bound_math_config
            .as_ref()
            .expect("bound math")
            .report()
            .sha256
            .clone();
        fs::write(&request.math_config_path, b"{\"changed\":true}\n")
            .expect("mutate math file after binding");

        let status = run(request);
        let report = completed(&status);
        assert_eq!(report.math_config.sha256, bound_hash);
        assert_eq!(
            report.math_config.artifact.artifact_id,
            "desktop-session-artifact-1"
        );
    }

    #[test]
    fn desktop_binding_rejects_market_and_settlement_identity_mismatch() {
        let market_directory = session_directory("bound-market-mismatch");
        let mut market_request = fully_bound_request(
            &market_directory,
            DesktopSessionMode::Replay,
            "replay",
            20 * SECOND,
        );
        market_request
            .market_contract
            .as_mut()
            .expect("contract")
            .market_ticker = "OTHER-MARKET".to_owned();
        let market_status = run(market_request);
        assert_eq!(market_status.phase, DesktopSessionPhase::Failed);
        assert!(
            market_status
                .error
                .expect("market mismatch")
                .contains("market identity mismatch")
        );
        assert!(!market_directory.join("session-journal").exists());

        let window_directory = session_directory("bound-window-mismatch");
        let mut window_request = fully_bound_request(
            &window_directory,
            DesktopSessionMode::Replay,
            "replay",
            20 * SECOND,
        );
        window_request
            .market_contract
            .as_mut()
            .expect("contract")
            .target_micros += 1;
        let window_status = run(window_request);
        assert_eq!(window_status.phase, DesktopSessionPhase::Failed);
        assert!(
            window_status
                .error
                .expect("window mismatch")
                .contains("MarketWindow")
        );
        assert!(!window_directory.join("session-journal").exists());
    }

    #[test]
    fn a_live_runtime_configuration_never_becomes_a_desktop_session() {
        assert!(matches!(
            DesktopSessionMode::try_from(EngineMode::Live),
            Err(DesktopSessionError::UnsupportedMode(EngineMode::Live))
        ));
        assert_eq!(
            DesktopSessionMode::try_from(EngineMode::Replay).expect("replay"),
            DesktopSessionMode::Replay
        );
        assert_eq!(
            DesktopSessionMode::try_from(EngineMode::Shadow).expect("shadow"),
            DesktopSessionMode::Shadow
        );

        for mode in [DesktopSessionMode::Replay, DesktopSessionMode::Shadow] {
            let directory = session_directory("live-config");
            let status = run(request(&directory, mode, "live"));
            assert_eq!(status.phase, DesktopSessionPhase::Failed);
            assert!(status.summary.is_none());
            assert_eq!(status.authority, DesktopSessionAuthority::NONE);
            assert!(!directory.join("decisions.jsonl").exists());
        }
    }

    #[test]
    fn a_completed_session_holds_no_live_authority() {
        let directory = session_directory("no-authority");
        let status = run(request(&directory, DesktopSessionMode::Replay, "replay"));
        let report = completed(&status);

        assert_eq!(status.authority, DesktopSessionAuthority::NONE);
        assert!(!report.credentials_read);
        assert!(!report.network_connected);
        assert_eq!(report.order_writes, 0);

        // The live writer lease, kill switch, and live journal directory are
        // configured but must never be created by a replay or shadow session.
        assert!(!writer_lease(&directory).exists());
        assert!(!kill_switch(&directory).exists());
        assert!(!live_journal_directory(&directory).exists());
    }

    #[test]
    fn the_terminal_summary_is_exact_and_its_hashes_are_stable() {
        let directory = session_directory("summary");
        let first_request = request(&directory, DesktopSessionMode::Replay, "replay");
        let first = run(first_request.clone());
        let first_report = completed(&first);

        assert_eq!(first_report.event_count, EVENT_COUNT);
        assert_eq!(first_report.decision_count, EVENT_COUNT);
        assert_eq!(first_report.events_manifest.event_count, EVENT_COUNT);
        assert_eq!(first_report.events_manifest.first_sequence, Some(1));
        assert_eq!(
            first_report.events_manifest.last_sequence,
            Some(EVENT_COUNT as u64)
        );
        assert!(first_report.events_manifest.gaps.is_empty());
        assert_eq!(
            first_report.events_manifest.sha256,
            file_sha256(&first_report.events_manifest.path)
        );

        let first_decision = first_report
            .first_decision_id
            .as_ref()
            .expect("first decision identity");
        let last_decision = first_report
            .last_decision_id
            .as_ref()
            .expect("last decision identity");
        assert_ne!(first_decision, last_decision);
        assert_eq!(
            first_report.first_decision_source_manifest_id.as_deref(),
            Some(first_report.deployment_manifest_id.as_str())
        );
        assert_eq!(
            first_report.last_decision_source_manifest_id.as_deref(),
            Some(first_report.deployment_manifest_id.as_str())
        );

        // The published decision hash is exactly the decision artifact's hash.
        assert_eq!(
            first_report.decisions_sha256,
            file_sha256(&first_report.decisions_path)
        );

        // The supplied artifact identity is published verbatim.
        let artifact = &first_report.math_config.artifact;
        assert_eq!(artifact.artifact_id, "desktop-session-artifact-1");
        assert_eq!(artifact.feature_schema, "flagship-features-v3");
        assert_eq!(artifact.calibration_method, "structural-uncalibrated");
        assert_eq!(artifact.source_data_sha256, None);
        assert_eq!(artifact.valid_until_ns, None);
        assert_eq!(
            first_report.math_config.model_version,
            "desktop-session-test-1"
        );

        // The identical inputs replayed into a second session reproduce the
        // identical identities and hashes in fresh output artifacts.
        let second_request = DesktopSessionRequest {
            journal_path: directory.join("second-journal"),
            decisions_path: directory.join("second-decisions.jsonl"),
            ..first_request
        };
        let second = run(second_request);
        let second_report = completed(&second);
        assert_ne!(second_report.decisions_path, first_report.decisions_path);
        assert_eq!(
            second_report.config_fingerprint,
            first_report.config_fingerprint
        );
        assert_eq!(
            second_report.deployment_manifest_id,
            first_report.deployment_manifest_id
        );
        assert_eq!(
            second_report.events_manifest.sha256,
            first_report.events_manifest.sha256
        );
        assert_eq!(
            second_report.first_decision_id,
            first_report.first_decision_id
        );
        assert_eq!(
            second_report.last_decision_id,
            first_report.last_decision_id
        );
        assert_eq!(
            second_report.decisions_sha256,
            first_report.decisions_sha256
        );
    }

    #[test]
    fn invalid_and_missing_input_fails_closed_before_evaluation() {
        let directory = session_directory("missing-input");
        let mut missing = request(&directory, DesktopSessionMode::Replay, "replay");
        missing.events_path = directory.join("absent-events.jsonl");
        let status = run(missing);
        assert_eq!(status.phase, DesktopSessionPhase::Failed);
        let message = status.error.expect("missing input error");
        assert!(
            message.contains("events_path is not an existing file"),
            "{message}"
        );
        assert!(!directory.join("decisions.jsonl").exists());

        let mut empty = request(
            &session_directory("empty-output"),
            DesktopSessionMode::Replay,
            "replay",
        );
        empty.decisions_path = PathBuf::new();
        let status = run(empty);
        assert_eq!(status.phase, DesktopSessionPhase::Failed);
        assert!(
            status
                .error
                .expect("empty path error")
                .contains("decisions_path must be a non-empty path")
        );
    }

    #[test]
    fn production_path_errors_propagate_to_the_terminal_status() {
        // A malformed event line is a replay error, not a silent empty run.
        let corrupt_directory = session_directory("corrupt-events");
        let corrupt = request(&corrupt_directory, DesktopSessionMode::Replay, "replay");
        fs::write(&corrupt.events_path, b"{\"event_id\":\n").expect("corrupt events");
        let status = run(corrupt);
        assert_eq!(status.phase, DesktopSessionPhase::Failed);
        assert!(status.summary.is_none());
        assert_eq!(status.authority, DesktopSessionAuthority::NONE);
        let message = status.error.expect("replay error");
        assert!(message.contains("replay failed"), "{message}");

        // An existing decision artifact is refused rather than overwritten.
        let existing_directory = session_directory("existing-output");
        let existing = request(&existing_directory, DesktopSessionMode::Replay, "replay");
        fs::write(&existing.decisions_path, b"previous evidence\n").expect("existing decisions");
        let preserved = fs::read(&existing.decisions_path).expect("preserved bytes");
        let status = run(existing.clone());
        assert_eq!(status.phase, DesktopSessionPhase::Failed);
        let message = status.error.expect("output exists error");
        assert!(
            message.contains("output path already contains data"),
            "{message}"
        );
        assert_eq!(
            fs::read(&existing.decisions_path).expect("unchanged bytes"),
            preserved
        );
    }

    #[test]
    fn a_stop_before_evaluation_prevents_unstarted_work() {
        let state = SessionState::new(DesktopSessionMode::Replay);
        assert_eq!(
            state.request_stop(),
            StopAcknowledgement::UnstartedWorkPrevented
        );
        assert!(!state.begin(DesktopSessionPhase::Validating));
        let status = state.status();
        assert_eq!(status.phase, DesktopSessionPhase::StoppedBeforeEvaluation);
        assert!(status.finished);
        assert!(status.stop_requested);
        assert!(status.summary.is_none());

        // A stop that arrives while validation is still running also prevents
        // the evaluation from starting.
        let state = SessionState::new(DesktopSessionMode::Shadow);
        assert!(state.begin(DesktopSessionPhase::Validating));
        assert_eq!(
            state.request_stop(),
            StopAcknowledgement::UnstartedWorkPrevented
        );
        assert!(!state.begin(DesktopSessionPhase::Evaluating));
        assert_eq!(
            state.status().phase,
            DesktopSessionPhase::StoppedBeforeEvaluation
        );
    }

    #[test]
    fn a_stop_during_evaluation_reports_atomic_completion_truthfully() {
        let state = SessionState::new(DesktopSessionMode::Replay);
        assert!(state.begin(DesktopSessionPhase::Validating));
        assert!(state.begin(DesktopSessionPhase::Evaluating));
        assert_eq!(
            state.request_stop(),
            StopAcknowledgement::RunningReplayCompletesAtomically
        );
        let status = state.status();
        assert!(status.stop_requested);
        assert!(!status.finished);
        assert_eq!(status.phase, DesktopSessionPhase::Evaluating);
    }

    #[test]
    fn a_stop_request_is_bounded_and_never_leaves_a_partial_artifact() {
        let directory = session_directory("stop-request");
        let session =
            spawn_desktop_session(request(&directory, DesktopSessionMode::Replay, "replay"));
        let acknowledgement = session.request_stop();
        let status = session.join();
        match acknowledgement {
            StopAcknowledgement::UnstartedWorkPrevented => {
                assert_eq!(status.phase, DesktopSessionPhase::StoppedBeforeEvaluation);
                assert!(status.summary.is_none());
                assert!(!directory.join("decisions.jsonl").exists());
                assert!(!directory.join("session-journal").exists());
            }
            StopAcknowledgement::RunningReplayCompletesAtomically => {
                // The already-running deterministic file replay completes.
                let report = completed(&status);
                assert_eq!(report.decision_count, EVENT_COUNT);
            }
            StopAcknowledgement::AlreadyFinished => {
                assert!(status.finished);
            }
        }
        assert!(status.finished);
        assert!(!writer_lease(&directory).exists());
    }

    #[test]
    fn a_stop_after_the_terminal_status_changes_nothing() {
        let directory = session_directory("stop-after");
        let session =
            spawn_desktop_session(request(&directory, DesktopSessionMode::Replay, "replay"));
        let before = session.join();
        completed(&before);
        let state = SessionState::new(DesktopSessionMode::Replay);
        assert!(state.begin(DesktopSessionPhase::Validating));
        assert!(state.begin(DesktopSessionPhase::Evaluating));
        state.complete(
            before
                .summary
                .clone()
                .expect("terminal summary to republish"),
        );
        assert_eq!(state.request_stop(), StopAcknowledgement::AlreadyFinished);
        assert_eq!(state.status(), before);
    }

    #[test]
    fn a_report_mode_mismatch_refuses_to_publish_a_summary() {
        let directory = session_directory("report-mismatch");
        let status = run(request(&directory, DesktopSessionMode::Replay, "replay"));
        let mut report = completed(&status).clone();
        report.mode = EngineMode::Shadow;

        let state = SessionState::new(DesktopSessionMode::Replay);
        assert!(state.begin(DesktopSessionPhase::Validating));
        assert!(state.begin(DesktopSessionPhase::Evaluating));
        state.complete(report);
        let refused = state.status();
        assert_eq!(refused.phase, DesktopSessionPhase::Failed);
        assert!(refused.summary.is_none());
        assert_eq!(refused.authority, DesktopSessionAuthority::NONE);
        let message = refused.error.expect("mismatch error");
        assert!(message.contains("does not match"), "{message}");
    }
}
