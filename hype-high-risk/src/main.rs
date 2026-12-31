use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use kalshi_hype_dual_momentum_bot::{app::BotApplication, config::BotConfig};

#[derive(Debug, Parser)]
#[command(author, version, about)]
struct Arguments {
    /// Path to the bot configuration file.
    #[arg(long, default_value = "config/example.toml")]
    config: PathBuf,

    /// Start in replay mode using an append-only event record.
    #[arg(long)]
    replay: Option<PathBuf>,

    /// Permit the application to construct the live gateway. The live gateway
    /// remains deliberately unimplemented until somebody binds it to the
    /// operator's authenticated Kalshi client.
    #[arg(long, default_value_t = false)]
    arm_live: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,kalshi_hype_dual_momentum_bot=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let arguments = Arguments::parse();
    let config = BotConfig::load(&arguments.config)?;
    config.validate()?;

    let mut application = BotApplication::new(config, arguments.arm_live).await?;
    match arguments.replay {
        Some(path) => application.run_replay(path).await,
        None => application.run_live().await,
    }
}
