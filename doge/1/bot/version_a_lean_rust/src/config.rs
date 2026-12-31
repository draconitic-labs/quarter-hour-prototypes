use crate::types::SourceId;
use std::{collections::HashMap, env, fs, path::Path};

#[derive(Debug, Clone)]
pub struct SourceConfig {
    pub id: SourceId,
    pub url: String,
    pub enabled: bool,
    pub required: bool,
    pub stale_after_ms: u64,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub live_sources: bool,
    pub live_execution: bool,
    pub console_ui: bool,
    pub kalshi_api_base: String,
    pub kalshi_ws_url: String,
    pub kalshi_key_id: String,
    pub kalshi_private_key_path: String,
    pub pyth_url: String,
    pub pyth_token: String,
    pub market_ticker: String,
    pub record_path: String,
    pub allocated_cash: f64,
    pub max_contracts: f64,
    pub quantity_increment: f64,
    pub assumed_one_way_latency_ms: f64,
    pub taker_fee_multiplier: f64,
    pub sources: Vec<SourceConfig>,
}

impl Default for Config {
    fn default() -> Self {
        let kalshi_ws_url = "wss://external-api-ws.kalshi.com/trade-api/ws/v2".to_owned();
        let pyth_url = "https://hermes.pyth.network".to_owned();
        Self {
            live_sources: false, live_execution: false, console_ui: true,
            kalshi_api_base: "https://external-api.kalshi.com/trade-api/v2".into(),
            kalshi_ws_url: kalshi_ws_url.clone(), kalshi_key_id: String::new(),
            kalshi_private_key_path: String::new(), pyth_url: pyth_url.clone(),
            pyth_token: String::new(), market_ticker: String::new(),
            record_path: "decisions.ndjson".into(), allocated_cash: 50.0,
            max_contracts: 10.0, quantity_increment: 0.01,
            assumed_one_way_latency_ms: 55.0, taker_fee_multiplier: 0.07,
            sources: vec![
                SourceConfig { id: SourceId::Coinbase, url: "wss://advanced-trade-ws.coinbase.com".into(), enabled: true, required: true, stale_after_ms: 2_000 },
                SourceConfig { id: SourceId::Gemini, url: "wss://ws.gemini.com".into(), enabled: true, required: true, stale_after_ms: 2_000 },
                SourceConfig { id: SourceId::Kraken, url: "wss://ws.kraken.com/v2".into(), enabled: true, required: true, stale_after_ms: 2_000 },
                SourceConfig { id: SourceId::BinanceFutures, url: "wss://fstream.binance.com/ws".into(), enabled: true, required: false, stale_after_ms: 1_000 },
                SourceConfig { id: SourceId::Bybit, url: "wss://stream.bybit.com/v5/public/linear".into(), enabled: true, required: false, stale_after_ms: 1_000 },
                SourceConfig { id: SourceId::Pyth, url: pyth_url, enabled: true, required: false, stale_after_ms: 4_000 },
                SourceConfig { id: SourceId::Kalshi, url: kalshi_ws_url.clone(), enabled: true, required: true, stale_after_ms: 3_000 },
                SourceConfig { id: SourceId::CfOfficial, url: kalshi_ws_url, enabled: false, required: false, stale_after_ms: 3_000 },
            ],
        }
    }
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let mut config = Self::default();
        if let Ok(text) = fs::read_to_string(path) {
            let mut values = HashMap::new();
            for line in text.lines() {
                let line = line.split('#').next().unwrap_or_default().trim();
                if let Some((key, value)) = line.split_once('=') {
                    values.insert(key.trim().to_owned(), value.trim().trim_matches(|c| c == '"' || c == '\'').to_owned());
                }
            }
            config.apply_map(&values)?;
        }
        let environment = [
            ("DOGE_LIVE_SOURCES", "live_sources"), ("DOGE_LIVE_EXECUTION", "live_execution"),
            ("DOGE_KALSHI_API_BASE", "kalshi_api_base"), ("DOGE_KALSHI_WS_URL", "kalshi_ws_url"),
            ("DOGE_KALSHI_KEY_ID", "kalshi_key_id"), ("DOGE_KALSHI_PRIVATE_KEY_PATH", "kalshi_private_key_path"),
            ("DOGE_PYTH_URL", "pyth_url"), ("DOGE_PYTH_TOKEN", "pyth_token"),
            ("DOGE_MARKET_TICKER", "market_ticker"), ("DOGE_ALLOCATED_CASH", "allocated_cash"),
            ("DOGE_OPERATOR_MAX_CONTRACTS", "max_contracts")
        ];
        let mut map = HashMap::new();
        for (environment_key, config_key) in environment {
            if let Ok(value) = env::var(environment_key) { map.insert(config_key.to_owned(), value); }
        }
        config.apply_map(&map)?;
        Ok(config)
    }

    fn apply_map(&mut self, values: &HashMap<String, String>) -> anyhow::Result<()> {
        let boolean = |key: &str, current: bool| values.get(key).map(|v| matches!(v.to_ascii_lowercase().as_str(), "1"|"true"|"yes"|"on")).unwrap_or(current);
        self.live_sources = boolean("live_sources", self.live_sources);
        self.live_execution = boolean("live_execution", self.live_execution);
        self.console_ui = boolean("console_ui", self.console_ui);
        macro_rules! string_value { ($field:ident, $key:literal) => { if let Some(v)=values.get($key){self.$field=v.clone();} }; }
        string_value!(kalshi_api_base, "kalshi_api_base"); string_value!(kalshi_ws_url, "kalshi_ws_url");
        string_value!(kalshi_key_id, "kalshi_key_id"); string_value!(kalshi_private_key_path, "kalshi_private_key_path");
        string_value!(pyth_url, "pyth_url"); string_value!(pyth_token, "pyth_token");
        string_value!(market_ticker, "market_ticker"); string_value!(record_path, "record_path");
        if let Some(v)=values.get("allocated_cash"){self.allocated_cash=v.parse()?;}
        if let Some(v)=values.get("max_contracts"){self.max_contracts=v.parse()?;}
        if let Some(v)=values.get("quantity_increment"){self.quantity_increment=v.parse()?;}
        if let Some(v)=values.get("assumed_one_way_latency_ms"){self.assumed_one_way_latency_ms=v.parse()?;}
        for source in &mut self.sources {
            match source.id {
                SourceId::Kalshi | SourceId::CfOfficial => source.url = self.kalshi_ws_url.clone(),
                SourceId::Pyth => source.url = self.pyth_url.clone(),
                _ => {}
            }
        }
        Ok(())
    }
}
