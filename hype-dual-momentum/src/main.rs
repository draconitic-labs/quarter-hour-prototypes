use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use kalshi_hype_dual_momentum_bot::harvest::{HarvestConfig, HarvestRuntime};

#[derive(Debug, Parser)]
#[command(
    author,
    version,
    about = "HYPE Terminal Bridge — evidence-gated Kalshi 15m operator-test bot"
)]
struct Arguments {
    /// Optional non-secret config file (allocation, URLs). Secrets stay in env or ~/.config.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Run without the desktop UI (paper/replay helpers).
    #[arg(long)]
    headless: bool,
    /// Replay an existing Archivist/sidecar/observer recording.
    #[arg(long)]
    replay: Option<PathBuf>,
}

fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,kalshi_hype_dual_momentum_bot=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let arguments = Arguments::parse();
    let config = match arguments.config.as_deref() {
        Some(path) => HarvestConfig::load(path)?,
        None => HarvestConfig::default(),
    };
    if arguments.headless {
        return tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(async move {
                let mut runtime = HarvestRuntime::new(config)?;
                if let Some(path) = arguments.replay {
                    runtime.start_replay(&path).await?;
                } else {
                    runtime.start_paper()?;
                }
                tracing::info!(
                    chain = runtime.constructed_chain().detector,
                    "headless harvest runtime constructed"
                );
                Ok(())
            });
    }

    kalshi_hype_dual_momentum_bot::harvest::ui::run(config)
}
