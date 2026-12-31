use doge_lean_forecaster::{config::Config, engine::Engine};
use std::{env, time::Duration};

#[derive(Debug)]
struct Arguments {
    config_path: String,
    run_seconds: u64,
}

impl Default for Arguments {
    fn default() -> Self {
        Self {
            config_path: "config/example.env".to_owned(),
            run_seconds: 30,
        }
    }
}

fn parse_arguments() -> anyhow::Result<Option<Arguments>> {
    let mut arguments = Arguments::default();
    let mut values = env::args().skip(1);

    while let Some(value) = values.next() {
        match value.as_str() {
            "--config" => {
                arguments.config_path = values
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--config requires a path"))?;
            }
            "--seconds" => {
                let raw = values
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--seconds requires a positive integer"))?;
                arguments.run_seconds = raw
                    .parse::<u64>()
                    .map_err(|error| anyhow::anyhow!("invalid --seconds value {raw:?}: {error}"))?;
                if arguments.run_seconds == 0 {
                    return Err(anyhow::anyhow!("--seconds must be greater than zero"));
                }
            }
            "--help" | "-h" => {
                println!(
                    "doge_lean_forecaster \
                     [--config config/local.env] \
                     [--seconds 30]"
                );
                return Ok(None);
            }
            unknown => return Err(anyhow::anyhow!("unknown argument: {unknown}")),
        }
    }

    Ok(Some(arguments))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Some(arguments) = parse_arguments()? else {
        return Ok(());
    };

    let config = Config::load(&arguments.config_path)?;
    Engine::new(config)
        .await?
        .run(Duration::from_secs(arguments.run_seconds))
        .await
}
