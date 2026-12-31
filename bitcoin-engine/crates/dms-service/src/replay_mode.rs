use std::fs::{self, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use dms_core::config::RuntimeConfig;
use dms_core::coordinator::{
    EngineEvent, EventMarketIdentity, FlagshipCoordinator, NoWriteSink, PositionSnapshot,
};
use dms_core::execution::FeeSchedule;
use dms_core::flagship_strategy::TargetSizing;
use dms_core::recorder::FileCriticalRecorder;
use dms_core::replay::{ReplayManifest, ReplayPolicy, load_events};
use dms_domain::{CountMicros, DecisionRecord, EngineMode, TimestampNs};
use dms_math::settlement::SettlementComparison;
use dms_math::{FlagshipMathEngine, Observation};
use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::manifest_identity::source_manifest_id;
use crate::preflight::{
    BoundMathConfig, MathConfigValidationReport, PreflightError, validate_bound_config,
    validate_config, validate_math_config_at,
};

#[derive(Debug, Error)]
pub enum ReplayModeError {
    #[error("preflight failed: {0}")]
    Preflight(#[from] PreflightError),
    #[error("runtime configuration mode must be {expected:?}, got {actual:?}")]
    WrongMode {
        expected: EngineMode,
        actual: EngineMode,
    },
    #[error("bound math configuration path mismatch: request {requested}, binding {bound}")]
    BoundMathPathMismatch { requested: PathBuf, bound: PathBuf },
    #[error("desktop replay/shadow requires at least one recorded event")]
    EmptyRecording,
    #[error("recorded event {event_id} has no explicit market/series identity")]
    MissingMarketIdentity { event_id: String },
    #[error(
        "recorded event {event_id} market identity mismatch: expected {expected_market}/{expected_series}, got {actual_market}/{actual_series}"
    )]
    MarketIdentityMismatch {
        event_id: String,
        expected_market: String,
        expected_series: String,
        actual_market: String,
        actual_series: String,
    },
    #[error("recording contains no MarketWindow observation")]
    MissingMarketWindow,
    #[error(
        "recorded event {event_id} carries a MarketWindow that does not match the bound operator profile"
    )]
    MarketWindowMismatch { event_id: String },
    #[error("output path already contains data: {0}")]
    OutputExists(PathBuf),
    #[error("replay failed: {0}")]
    Replay(#[from] dms_core::replay::ReplayError),
    #[error("critical recorder failed: {0}")]
    Recorder(#[from] dms_core::recorder::RecorderError),
    #[error("mathematical engine failed: {0}")]
    Math(#[from] dms_math::MathError),
    #[error("output I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("output serialization failed: {0}")]
    Json(#[from] serde_json::Error),
}

/// Market and settlement identity that a desktop replay/shadow recording must
/// prove from its own typed events before evaluation starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplayMarketContract {
    pub market_ticker: String,
    pub series_ticker: String,
    pub end_ns: i64,
    pub averaging_ns: i64,
    pub target_micros: i64,
    pub final_observation_count: u32,
    pub comparison: SettlementComparison,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplayExecutionReport {
    pub mode: EngineMode,
    pub strategy_id: String,
    pub config_fingerprint: String,
    pub math_config: MathConfigValidationReport,
    /// Hash-derived identity of the runtime deployment manifests.
    pub deployment_manifest_id: String,
    /// The receive-time input manifest: path, content hash, sequence span, and
    /// any tolerated gap in the evaluated event file.
    pub events_manifest: ReplayManifest,
    pub event_count: usize,
    pub decision_count: usize,
    pub first_decision_id: Option<String>,
    pub last_decision_id: Option<String>,
    pub first_decision_source_manifest_id: Option<String>,
    pub last_decision_source_manifest_id: Option<String>,
    /// Present only when a desktop-bound run proved every event's market/series
    /// identity and every `MarketWindow` against the operator profile.
    pub verified_market_contract: Option<ReplayMarketContract>,
    pub decisions_sha256: String,
    pub journal_path: PathBuf,
    pub decisions_path: PathBuf,
    pub credentials_read: bool,
    pub network_connected: bool,
    pub order_writes: u64,
}

#[allow(clippy::too_many_arguments)]
pub fn execute_replay(
    runtime_config_path: impl AsRef<Path>,
    math_config_path: impl AsRef<Path>,
    events_path: impl AsRef<Path>,
    journal_path: impl AsRef<Path>,
    decisions_path: impl AsRef<Path>,
    fail_on_sequence_gap: bool,
) -> Result<ReplayExecutionReport, ReplayModeError> {
    execute_event_file(
        EngineMode::Replay,
        None,
        None,
        None,
        runtime_config_path,
        math_config_path,
        events_path,
        journal_path,
        decisions_path,
        fail_on_sequence_gap,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn execute_shadow(
    runtime_config_path: impl AsRef<Path>,
    math_config_path: impl AsRef<Path>,
    events_path: impl AsRef<Path>,
    journal_path: impl AsRef<Path>,
    decisions_path: impl AsRef<Path>,
    fail_on_sequence_gap: bool,
) -> Result<ReplayExecutionReport, ReplayModeError> {
    execute_event_file(
        EngineMode::Shadow,
        None,
        None,
        None,
        runtime_config_path,
        math_config_path,
        events_path,
        journal_path,
        decisions_path,
        fail_on_sequence_gap,
    )
}

/// Execute replay with the exact operator-bound runtime configuration already
/// validated by the desktop profile. The path remains the reviewed origin for
/// relative deployment manifests and is included in the configuration report.
#[allow(clippy::too_many_arguments)]
pub fn execute_replay_bound(
    runtime_config: RuntimeConfig,
    math_config: BoundMathConfig,
    market_contract: ReplayMarketContract,
    runtime_config_path: impl AsRef<Path>,
    math_config_path: impl AsRef<Path>,
    events_path: impl AsRef<Path>,
    journal_path: impl AsRef<Path>,
    decisions_path: impl AsRef<Path>,
    fail_on_sequence_gap: bool,
) -> Result<ReplayExecutionReport, ReplayModeError> {
    execute_event_file(
        EngineMode::Replay,
        Some(runtime_config),
        Some(math_config),
        Some(market_contract),
        runtime_config_path,
        math_config_path,
        events_path,
        journal_path,
        decisions_path,
        fail_on_sequence_gap,
    )
}

/// Execute shadow with the exact operator-bound runtime configuration already
/// validated by the desktop profile.
#[allow(clippy::too_many_arguments)]
pub fn execute_shadow_bound(
    runtime_config: RuntimeConfig,
    math_config: BoundMathConfig,
    market_contract: ReplayMarketContract,
    runtime_config_path: impl AsRef<Path>,
    math_config_path: impl AsRef<Path>,
    events_path: impl AsRef<Path>,
    journal_path: impl AsRef<Path>,
    decisions_path: impl AsRef<Path>,
    fail_on_sequence_gap: bool,
) -> Result<ReplayExecutionReport, ReplayModeError> {
    execute_event_file(
        EngineMode::Shadow,
        Some(runtime_config),
        Some(math_config),
        Some(market_contract),
        runtime_config_path,
        math_config_path,
        events_path,
        journal_path,
        decisions_path,
        fail_on_sequence_gap,
    )
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn execute_event_file(
    expected_mode: EngineMode,
    bound_runtime_config: Option<RuntimeConfig>,
    bound_math_config: Option<BoundMathConfig>,
    market_contract: Option<ReplayMarketContract>,
    runtime_config_path: impl AsRef<Path>,
    math_config_path: impl AsRef<Path>,
    events_path: impl AsRef<Path>,
    journal_path: impl AsRef<Path>,
    decisions_path: impl AsRef<Path>,
    fail_on_sequence_gap: bool,
) -> Result<ReplayExecutionReport, ReplayModeError> {
    let runtime_config_path = runtime_config_path.as_ref();
    let (config, config_report) = if let Some(config) = bound_runtime_config {
        validate_bound_config(config, runtime_config_path.to_path_buf())?
    } else {
        validate_config(runtime_config_path)?
    };
    if config.mode != expected_mode {
        return Err(ReplayModeError::WrongMode {
            expected: expected_mode,
            actual: config.mode,
        });
    }

    let (events, events_manifest) = load_events(
        events_path,
        ReplayPolicy {
            fail_on_sequence_gap,
        },
    )?;
    let replay_clock = events_manifest.last_receive_time.map(TimestampNs::raw);
    let math_config_path = math_config_path.as_ref();
    let math_binding = match bound_math_config {
        Some(binding) => {
            if binding.report().config_path != math_config_path {
                return Err(ReplayModeError::BoundMathPathMismatch {
                    requested: math_config_path.to_path_buf(),
                    bound: binding.report().config_path.clone(),
                });
            }
            binding
        }
        None => validate_math_config_at(math_config_path, replay_clock)?,
    };
    if let Some(contract) = market_contract.as_ref() {
        validate_market_contract(&events, contract)?;
    }
    let (math_config, math_report) = math_binding.into_parts();
    refuse_nonempty(&journal_path)?;
    refuse_existing(&decisions_path)?;

    let deployment_manifest_id = source_manifest_id(&config_report.manifests);
    let recorder = FileCriticalRecorder::open(
        journal_path.as_ref(),
        config.critical_journal_config.sync_each_record,
    )?;
    let model = FlagshipMathEngine::new(math_config)?;
    let mut coordinator = FlagshipCoordinator::new_with_sources(
        config.strategy_id.clone(),
        expected_mode,
        config_report.config_fingerprint.clone(),
        model,
        recorder,
        NoWriteSink::default(),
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
    let decisions = events
        .iter()
        .map(|event| {
            coordinator
                .on_event(event)
                .map_err(|error| dms_core::replay::ReplayError::Consumer(error.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    write_decisions(decisions_path.as_ref(), &decisions)?;
    let decisions_sha256 = hash_decisions(&decisions)?;
    Ok(ReplayExecutionReport {
        mode: expected_mode,
        strategy_id: config.strategy_id,
        config_fingerprint: config_report.config_fingerprint,
        math_config: math_report,
        deployment_manifest_id,
        event_count: events_manifest.event_count,
        events_manifest,
        decision_count: decisions.len(),
        first_decision_id: decisions
            .first()
            .map(|decision| decision.decision_id.clone()),
        last_decision_id: decisions
            .last()
            .map(|decision| decision.decision_id.clone()),
        first_decision_source_manifest_id: decisions
            .first()
            .map(|decision| decision.source_manifest_id.clone()),
        last_decision_source_manifest_id: decisions
            .last()
            .map(|decision| decision.source_manifest_id.clone()),
        verified_market_contract: market_contract,
        decisions_sha256,
        journal_path: journal_path.as_ref().to_path_buf(),
        decisions_path: decisions_path.as_ref().to_path_buf(),
        credentials_read: false,
        network_connected: false,
        order_writes: 0,
    })
}

fn validate_market_contract(
    events: &[EngineEvent],
    contract: &ReplayMarketContract,
) -> Result<(), ReplayModeError> {
    if events.is_empty() {
        return Err(ReplayModeError::EmptyRecording);
    }
    let expected_identity = EventMarketIdentity {
        market_ticker: contract.market_ticker.clone(),
        series_ticker: contract.series_ticker.clone(),
    };
    let mut market_window_count = 0_usize;
    for event in events {
        let Some(actual_identity) = event.market_identity.as_ref() else {
            return Err(ReplayModeError::MissingMarketIdentity {
                event_id: event.event_id.clone(),
            });
        };
        if actual_identity != &expected_identity {
            return Err(ReplayModeError::MarketIdentityMismatch {
                event_id: event.event_id.clone(),
                expected_market: expected_identity.market_ticker.clone(),
                expected_series: expected_identity.series_ticker.clone(),
                actual_market: actual_identity.market_ticker.clone(),
                actual_series: actual_identity.series_ticker.clone(),
            });
        }
        if let Some(observation) = event.math_observation.as_ref() {
            market_window_count +=
                validate_market_window_observation(observation, contract, &event.event_id)?;
        }
    }
    if market_window_count == 0 {
        return Err(ReplayModeError::MissingMarketWindow);
    }
    Ok(())
}

fn validate_market_window_observation(
    observation: &Observation,
    contract: &ReplayMarketContract,
    event_id: &str,
) -> Result<usize, ReplayModeError> {
    match observation {
        Observation::Batch { observations } => {
            observations.iter().try_fold(0_usize, |count, observation| {
                validate_market_window_observation(observation, contract, event_id)
                    .map(|nested| count + nested)
            })
        }
        Observation::MarketWindow {
            end_ns,
            averaging_ns,
            target_micros,
            final_observation_count,
            comparison,
            ..
        } => {
            if *end_ns != contract.end_ns
                || *averaging_ns != contract.averaging_ns
                || *target_micros != contract.target_micros
                || *final_observation_count != contract.final_observation_count
                || *comparison != contract.comparison
            {
                return Err(ReplayModeError::MarketWindowMismatch {
                    event_id: event_id.to_owned(),
                });
            }
            Ok(1)
        }
        _ => Ok(0),
    }
}

pub(crate) fn fee_schedule(config: &dms_core::config::RuntimeConfig) -> FeeSchedule {
    FeeSchedule {
        schedule_id: config
            .kalshi_execution_policy
            .reviewed_fee_schedule_id
            .clone(),
        effective_at: TimestampNs::new(config.kalshi_execution_policy.fee_schedule_effective_at_ns)
            .expect("validated fee schedule effective time"),
        expires_at: config
            .kalshi_execution_policy
            .fee_schedule_expires_at_ns
            .map(|expires| TimestampNs::new(expires).expect("validated fee schedule expiry time")),
        maker_rate_ppm: config.kalshi_execution_policy.resolved_maker_rate_ppm,
        taker_rate_ppm: config.kalshi_execution_policy.resolved_taker_rate_ppm,
        rounding_increment_micros: config
            .kalshi_execution_policy
            .trade_fee_rounding_increment_micros,
        maximum_rounding_reserve_micros: config
            .kalshi_execution_policy
            .maximum_per_fill_rounding_reserve_micros,
    }
}

pub(crate) fn flat_position(config: &dms_core::config::RuntimeConfig) -> PositionSnapshot {
    PositionSnapshot {
        yes: CountMicros::ZERO,
        no: CountMicros::ZERO,
        pending_yes: CountMicros::ZERO,
        pending_no: CountMicros::ZERO,
        pending_yes_reduction: CountMicros::ZERO,
        pending_no_reduction: CountMicros::ZERO,
        maximum_yes: config.position_limits.maximum_yes,
        maximum_no: config.position_limits.maximum_no,
        maximum_aggregate: config.aggregate_exposure_limits.maximum_open_and_pending,
        remaining_capital_micros: config.capital_allocation_micros,
    }
}

fn refuse_nonempty(path: impl AsRef<Path>) -> Result<(), ReplayModeError> {
    let path = path.as_ref();
    if path.metadata().is_ok_and(|metadata| metadata.len() > 0) {
        return Err(ReplayModeError::OutputExists(path.to_path_buf()));
    }
    Ok(())
}

fn refuse_existing(path: impl AsRef<Path>) -> Result<(), ReplayModeError> {
    let path = path.as_ref();
    if path.exists() {
        return Err(ReplayModeError::OutputExists(path.to_path_buf()));
    }
    Ok(())
}

fn write_decisions(path: &Path, decisions: &[DecisionRecord]) -> Result<(), ReplayModeError> {
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new().create_new(true).write(true).open(path)?;
    let mut writer = BufWriter::new(file);
    for decision in decisions {
        serde_json::to_writer(&mut writer, decision)?;
        writer.write_all(b"\n")?;
    }
    writer.flush()?;
    Ok(())
}

fn hash_decisions(decisions: &[DecisionRecord]) -> Result<String, serde_json::Error> {
    let mut hasher = Sha256::new();
    for decision in decisions {
        hasher.update(serde_json::to_vec(decision)?);
        hasher.update(b"\n");
    }
    Ok(format!("{:x}", hasher.finalize()))
}
