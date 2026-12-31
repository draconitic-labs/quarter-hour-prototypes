use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use dms_math::settlement::SettlementComparison;
use dms_service::capture_mode::{CaptureRequest, run_capture};
use dms_service::live_mode::{LiveRunRequest, run_live};
use dms_service::preflight::{inspect_replay, validate_config, validate_math_config};
use dms_service::replay_mode::{execute_replay, execute_shadow};

/// The market's comparison operator, verified by the operator against the live
/// market descriptor before launch.
#[derive(Debug, Clone, Copy, ValueEnum)]
enum ComparisonArg {
    /// Settles YES when the statistic is greater than or equal to the target.
    Ge,
    /// Settles YES when the statistic is strictly greater than the target.
    Gt,
    /// Settles YES when the statistic is less than or equal to the target.
    Le,
    /// Settles YES when the statistic is strictly less than the target.
    Lt,
}

impl From<ComparisonArg> for SettlementComparison {
    fn from(value: ComparisonArg) -> Self {
        match value {
            ComparisonArg::Ge => Self::GreaterOrEqual,
            ComparisonArg::Gt => Self::Greater,
            ComparisonArg::Le => Self::LessOrEqual,
            ComparisonArg::Lt => Self::Less,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "dms-service",
    about = "Dual-Momentum Scalper operator service",
    version
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Strictly parse the runtime configuration and hash all deployment manifests.
    ValidateConfig {
        #[arg(long)]
        config: PathBuf,
    },
    /// Strictly parse and validate the mathematical engine configuration.
    ValidateMathConfig {
        #[arg(long)]
        config: PathBuf,
    },
    /// Inspect receive-time replay ordering, gaps, and content hash without evaluating it.
    InspectReplay {
        #[arg(long)]
        events: PathBuf,
        #[arg(long, default_value_t = true)]
        fail_on_sequence_gap: bool,
    },
    /// Run deterministic replay through the production math/coordinator path.
    Replay {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        math_config: PathBuf,
        #[arg(long)]
        events: PathBuf,
        #[arg(long)]
        journal: PathBuf,
        #[arg(long)]
        decisions: PathBuf,
        #[arg(long, default_value_t = true)]
        fail_on_sequence_gap: bool,
    },
    /// Evaluate an ordered event capture through the production path with no order writes.
    Shadow {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        math_config: PathBuf,
        #[arg(long)]
        events: PathBuf,
        #[arg(long)]
        journal: PathBuf,
        #[arg(long)]
        decisions: PathBuf,
        #[arg(long, default_value_t = true)]
        fail_on_sequence_gap: bool,
    },
    /// Start the credential-owning supervised live service after explicit ARM and START text.
    Live {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        math_config: PathBuf,
        #[arg(long)]
        market_ticker: String,
        #[arg(long)]
        series_ticker: String,
        #[arg(long)]
        market_end_ns: i64,
        #[arg(long)]
        final_averaging_window_ns: i64,
        #[arg(long)]
        target_micros: i64,
        #[arg(long)]
        final_observation_count: u32,
        /// Verified settlement comparison operator from the market descriptor.
        #[arg(long, value_enum)]
        settlement_comparison: ComparisonArg,
        #[arg(long)]
        arm_acknowledgement: String,
        #[arg(long)]
        start_acknowledgement: String,
    },
    /// Capture synchronized evidence with no exchange write gateway.
    Capture {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        output_directory: PathBuf,
        #[arg(long)]
        duration_ns: u64,
        #[arg(long)]
        market_ticker: String,
        #[arg(long)]
        sibling_market_ticker: Vec<String>,
        #[arg(long)]
        series_ticker: String,
        #[arg(long)]
        market_end_ns: i64,
        #[arg(long)]
        final_averaging_window_ns: i64,
        #[arg(long)]
        target_micros: i64,
        #[arg(long)]
        final_observation_count: u32,
        #[arg(long, value_enum)]
        settlement_comparison: ComparisonArg,
    },
}

#[allow(clippy::too_many_lines)]
fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let report = match cli.command {
        Command::ValidateConfig { config } => {
            let (_, report) = validate_config(&config)
                .with_context(|| format!("configuration preflight failed: {}", config.display()))?;
            serde_json::to_value(report)?
        }
        Command::ValidateMathConfig { config } => {
            let (_, report) = validate_math_config(&config).with_context(|| {
                format!(
                    "mathematical configuration preflight failed: {}",
                    config.display()
                )
            })?;
            serde_json::to_value(report)?
        }
        Command::InspectReplay {
            events,
            fail_on_sequence_gap,
        } => serde_json::to_value(
            inspect_replay(&events, fail_on_sequence_gap)
                .with_context(|| format!("replay inspection failed: {}", events.display()))?,
        )?,
        Command::Replay {
            config,
            math_config,
            events,
            journal,
            decisions,
            fail_on_sequence_gap,
        } => serde_json::to_value(execute_replay(
            config,
            math_config,
            events,
            journal,
            decisions,
            fail_on_sequence_gap,
        )?)?,
        Command::Shadow {
            config,
            math_config,
            events,
            journal,
            decisions,
            fail_on_sequence_gap,
        } => serde_json::to_value(execute_shadow(
            config,
            math_config,
            events,
            journal,
            decisions,
            fail_on_sequence_gap,
        )?)?,
        Command::Live {
            config,
            math_config,
            market_ticker,
            series_ticker,
            market_end_ns,
            final_averaging_window_ns,
            target_micros,
            final_observation_count,
            settlement_comparison,
            arm_acknowledgement,
            start_acknowledgement,
        } => serde_json::to_value(run_live(&LiveRunRequest {
            runtime_config_path: config,
            bound_runtime_config: None,
            math_config_path: math_config,
            bound_math_config: None,
            market_ticker,
            series_ticker,
            market_end_ns,
            final_averaging_window_ns,
            target_micros,
            final_observation_count,
            settlement_comparison: settlement_comparison.into(),
            arm_acknowledgement,
            start_acknowledgement,
        })?)?,
        Command::Capture {
            config,
            output_directory,
            duration_ns,
            market_ticker,
            sibling_market_ticker,
            series_ticker,
            market_end_ns,
            final_averaging_window_ns,
            target_micros,
            final_observation_count,
            settlement_comparison,
        } => serde_json::to_value(run_capture(&CaptureRequest {
            runtime_config_path: config,
            output_directory,
            duration_ns,
            market_ticker,
            sibling_market_tickers: sibling_market_ticker,
            series_ticker,
            market_end_ns,
            final_averaging_window_ns,
            target_micros,
            final_observation_count,
            settlement_comparison: settlement_comparison.into(),
        })?)?,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}
