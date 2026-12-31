//! Bounded supplemental source meshes used by the funded desktop runtime.
//!
//! Each asset inventory remains an external evidence file. This module
//! consumes it without recording raw frames: replaceable state owns one compact
//! latest-value slot, while explicitly ordered trade prints also enter the
//! bounded ordered-public queue. Missing supplemental lanes remain visible but
//! never become a whole-bot veto.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bot_domain::{Asset, SourceFamily, SourceSnapshot, SourceStatus, SourceValue, TradeAggressor};
use chrono::DateTime;
use ed25519_dalek::{Signer as _, SigningKey};
use futures_util::{SinkExt, StreamExt};
use kalshi_runtime::KalshiRestClient;
use market_data::SourceSupervisor;
use rand::rngs::OsRng;
use reqwest::Client;
use rsa::RsaPrivateKey;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::pss::SigningKey as RsaSigningKey;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use signature::{RandomizedSigner as _, SignatureEncoding as _};
use thiserror::Error;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::Message;
use url::Url;

const READ_POLL: Duration = Duration::from_millis(250);
const RECONNECT_FLOOR: Duration = Duration::from_millis(250);
const ALLTICK_HEARTBEAT: Duration = Duration::from_secs(8);
const CONTROL_INTERVAL: Duration = Duration::from_millis(500);
const BTC_SOURCE_IDS: [&str; 33] = [
    "bitstamp-btcusd",
    "coinbase-btcusd",
    "coinbase-advanced-btcusd-level2",
    "paxos-itbit-btcusd",
    "kraken-btcusd",
    "gemini-spot-btcusd",
    "bullish-btcusd",
    "crypto-com-btcusd",
    "crypto-com-btcusd-10ms",
    "lmax-digital-btcusd",
    "bitstamp-btcusd-trades",
    "coinbase-btcusd-trades",
    "coinbase-advanced-btcusd-trades",
    "paxos-btcusd-trades",
    "kraken-btcusd-trades",
    "gemini-btcusd-trades",
    "bullish-btcusd-trades",
    "crypto-com-btcusd-trades",
    "lmax-digital-btcusd-trades",
    "binance-us-btcusdt-trades",
    "pyth-pro-btcusd",
    "alltick-trial-btcusdt",
    "binance-us-spot-btcusdt",
    "gemini-spot-book-ticker",
    "gemini-btc-predictions",
    "kalshi-btc-orderbooks",
    "kalshi-cfbenchmarks-brti",
    "kalshi-pyth-btcusd",
    "kalshi-market-lifecycle",
    "gemini-btcusd-rest-ticker",
    "coinbase-btcusd-rest-spot",
    "crypto-com-btcusd-rest-ticker",
    "robinhood-crypto-btcusd-bbo",
];

const DOGE_SOURCE_IDS: [&str; 14] = [
    "gemini-dogeusd",
    "crypto-com-dogeusd",
    "bitstamp-dogeusd",
    "binance-dogeusdt",
    "bybit-dogeusdt",
    "okx-dogeusdt",
    "bitstamp-dogeusd-trades",
    "crypto-com-dogeusd-trades",
    "binance-dogeusdt-trades",
    "bybit-dogeusdt-trades",
    "okx-dogeusdt-trades",
    "pyth-pro-dogeusd",
    "gemini-doge-predictions",
    "robinhood-crypto-dogeusd-bbo",
];

const SOL_SOURCE_IDS: [&str; 17] = [
    "gemini-solusd",
    "lmax-digital-solusd",
    "bitstamp-solusd",
    "crypto-com-solusd",
    "bullish-solusd",
    "binance-solusdt",
    "bybit-solusdt",
    "okx-solusdt",
    "bitstamp-solusd-trades",
    "crypto-com-solusd-trades",
    "bullish-solusd-trades",
    "binance-solusdt-trades",
    "bybit-solusdt-trades",
    "okx-solusdt-trades",
    "pyth-pro-solusd",
    "gemini-sol-predictions",
    "robinhood-crypto-solusd-bbo",
];

static DIAGNOSTICS_ALLOWED: AtomicBool = AtomicBool::new(true);

pub(crate) fn set_diagnostics_allowed(allowed: bool) {
    DIAGNOSTICS_ALLOWED.store(allowed, Ordering::Release);
}

#[derive(Debug, Clone, Copy)]
struct MeshSpec {
    asset: Asset,
    prefix: &'static str,
    control_source_id: &'static str,
    expected_source_ids: &'static [&'static str],
    expected_connections: usize,
    kalshi_series: &'static str,
    gemini_prediction_prefix: &'static str,
}

fn mesh_spec(asset: Asset) -> MeshSpec {
    match asset {
        Asset::Btc => MeshSpec {
            asset,
            prefix: "btc-mesh/",
            control_source_id: "btc-source-mesh-control",
            expected_source_ids: &BTC_SOURCE_IDS,
            expected_connections: 35,
            kalshi_series: "KXBTC",
            gemini_prediction_prefix: "GEMI-BTC",
        },
        Asset::Doge => MeshSpec {
            asset,
            prefix: "doge-mesh/",
            control_source_id: "doge-source-mesh-control",
            expected_source_ids: &DOGE_SOURCE_IDS,
            expected_connections: 16,
            kalshi_series: "KXDOGE",
            gemini_prediction_prefix: "GEMI-DOGE",
        },
        Asset::Sol => MeshSpec {
            asset,
            prefix: "sol-mesh/",
            control_source_id: "sol-source-mesh-control",
            expected_source_ids: &SOL_SOURCE_IDS,
            expected_connections: 19,
            kalshi_series: "KXSOL",
            gemini_prediction_prefix: "GEMI-SOL",
        },
    }
}

#[derive(Debug, Error)]
pub(crate) enum MeshError {
    #[error("source inventory could not be read: {0}")]
    Read(#[from] std::io::Error),
    #[error("source inventory JSON is invalid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("source inventory rejected: {0}")]
    Invalid(String),
    #[error("source mesh thread could not start: {0}")]
    Thread(std::io::Error),
}

#[derive(Debug, Clone, Deserialize)]
struct Inventory {
    websocket_streams: Vec<WebSocketSource>,
    #[serde(default)]
    rest_streams: Vec<RestSource>,
}

#[derive(Debug, Clone, Deserialize)]
struct WebSocketSource {
    id: String,
    category: String,
    protocol: String,
    unit: String,
    websocket_urls: Vec<String>,
    #[serde(default)]
    subscription_messages: Vec<Value>,
    #[serde(default)]
    authentication: Authentication,
    maximum_frame_bytes: usize,
    reconnect_backoff_ms: u64,
    #[serde(default)]
    enabled: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct RestSource {
    id: String,
    category: String,
    protocol: String,
    unit: String,
    url: String,
    interval_ms: u64,
    maximum_frame_bytes: usize,
    #[serde(default)]
    authentication: Authentication,
    #[serde(default)]
    enabled: bool,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Authentication {
    #[default]
    None,
    BearerTokenFile {
        file: String,
    },
    QueryTokenFile {
        file: String,
        parameter: String,
    },
    KalshiReadOnly {
        #[allow(dead_code)]
        descriptor_file: String,
        #[allow(dead_code)]
        private_key_file: String,
    },
    RobinhoodCrypto {
        credential_file: String,
    },
}

#[derive(Debug, Deserialize)]
struct RobinhoodCredential {
    api_key: String,
    private_key_base64: String,
}

#[derive(Clone)]
struct MeshContext {
    spec: MeshSpec,
    selected_leg_controller: bool,
    secret_root: PathBuf,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
    kalshi: Arc<KalshiRestClient>,
    client: Client,
    basis: Arc<Mutex<BasisTracker>>,
    derivatives: Arc<Mutex<DerivativeTracker>>,
}

#[derive(Debug, Clone)]
struct DecodedPoint {
    instrument_id: Option<String>,
    price: f64,
    bid: Option<f64>,
    ask: Option<f64>,
    bid_quantity: Option<f64>,
    ask_quantity: Option<f64>,
    trade_quantity: Option<f64>,
    signed_flow: f64,
    trade_id: Option<String>,
    aggressor: TradeAggressor,
    source_time_ms: Option<i64>,
}

#[derive(Debug, Default)]
struct BasisTracker {
    usd: BTreeMap<String, (f64, u64)>,
    usdt: BTreeMap<String, (f64, u64)>,
    version: u64,
}

#[derive(Debug, Default)]
struct DerivativeTracker {
    points: BTreeMap<String, (DecodedPoint, u64)>,
    version: u64,
}

impl DerivativeTracker {
    fn observe(
        &mut self,
        spec: MeshSpec,
        source_id: &str,
        point: DecodedPoint,
        received_at_ns: u64,
    ) -> Option<SourceSnapshot> {
        let source_time_ms = point.source_time_ms;
        self.points
            .insert(source_id.to_owned(), (point, received_at_ns));
        let cutoff = received_at_ns.saturating_sub(5_000_000_000);
        self.points.retain(|_, (_, at_ns)| *at_ns >= cutoff);
        let price = median(self.points.values().map(|(point, _)| point.price))?;
        let bid = median(self.points.values().filter_map(|(point, _)| point.bid)).unwrap_or(price);
        let ask = median(self.points.values().filter_map(|(point, _)| point.ask)).unwrap_or(price);
        let signed_flow = self
            .points
            .values()
            .map(|(point, _)| point.signed_flow.tanh())
            .sum::<f64>()
            / self.points.len().max(1) as f64;
        self.version = self.version.saturating_add(1);
        Some(SourceSnapshot {
            source_id: derivative_basket_source_key(spec),
            asset: spec.asset,
            family: SourceFamily::Derivative,
            source_time_ms,
            received_at_ns,
            version: self.version,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price,
                bid: Some(bid.min(ask)),
                ask: Some(bid.max(ask)),
                signed_flow,
            },
        })
    }
}

impl BasisTracker {
    fn observe(
        &mut self,
        spec: MeshSpec,
        source_id: &str,
        unit: &str,
        point: &DecodedPoint,
        received_at_ns: u64,
    ) -> Option<SourceSnapshot> {
        let family = match unit {
            "usd" => &mut self.usd,
            "usdt" => &mut self.usdt,
            _ => return None,
        };
        family.insert(source_id.to_owned(), (point.price, received_at_ns));
        let cutoff = received_at_ns.saturating_sub(10_000_000_000);
        self.usd.retain(|_, (_, at_ns)| *at_ns >= cutoff);
        self.usdt.retain(|_, (_, at_ns)| *at_ns >= cutoff);
        let usd = median(self.usd.values().map(|(price, _)| *price))?;
        let usdt = median(self.usdt.values().map(|(price, _)| *price))?;
        if usd <= 0.0 || usdt <= 0.0 {
            return None;
        }
        let basis = (usd / usdt).clamp(0.5, 1.5);
        self.version = self.version.saturating_add(1);
        Some(SourceSnapshot {
            source_id: basis_source_key(spec),
            asset: spec.asset,
            family: SourceFamily::Spot,
            source_time_ms: point.source_time_ms,
            received_at_ns,
            version: self.version,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price: basis,
                bid: Some(basis),
                ask: Some(basis),
                signed_flow: 0.0,
            },
        })
    }
}

pub(crate) fn start(
    asset: Asset,
    inventory_path: &Path,
    secret_root: &Path,
    selected_leg_controller: bool,
    sources: Arc<Mutex<SourceSupervisor>>,
    stop: Arc<AtomicBool>,
    kalshi: Arc<KalshiRestClient>,
) -> Result<(), MeshError> {
    let bytes = fs::read(inventory_path)?;
    let inventory: Inventory = serde_json::from_slice(&bytes)?;
    let spec = mesh_spec(asset);
    validate_inventory(&inventory, spec)?;
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent("suite-selected-source-mesh/1")
        .build()
        .map_err(|error| MeshError::Invalid(error.to_string()))?;
    let context = MeshContext {
        spec,
        selected_leg_controller,
        secret_root: secret_root.to_path_buf(),
        sources,
        stop,
        kalshi,
        client,
        basis: Arc::new(Mutex::new(BasisTracker::default())),
        derivatives: Arc::new(Mutex::new(DerivativeTracker::default())),
    };
    std::thread::Builder::new()
        .name(format!(
            "suite-{}-source-mesh",
            asset.display().to_lowercase()
        ))
        .spawn(move || run_inventory(inventory, context))
        .map_err(MeshError::Thread)?;
    Ok(())
}

#[must_use]
pub(crate) fn contract_source_key(asset: Asset, contract_id: &str) -> Option<String> {
    let spec = mesh_spec(asset);
    let (source_id, transport_id) = match contract_id {
        "B01" => ("gemini-btc-predictions", "gemini-prediction-discovery"),
        "B02" => ("alltick-trial-btcusdt", "ws-00"),
        "B03" => ("binance-us-spot-btcusdt", "ws-00"),
        "B04" => ("gemini-spot-book-ticker", "ws-00"),
        "B05" => ("pyth-pro-btcusd", "ws-00"),
        "B06" => ("pyth-pro-btcusd", "ws-01"),
        "B07" => ("pyth-pro-btcusd", "ws-02"),
        "B09" => ("kalshi-pyth-btcusd", "ws-00"),
        "B10" => ("kalshi-market-lifecycle", "ws-00"),
        "B11" => ("gemini-btc-predictions", "ws-00"),
        "B13" => ("coinbase-btcusd-rest-spot", "rest-00"),
        "B14" => ("crypto-com-btcusd-rest-ticker", "rest-00"),
        "B15" => ("gemini-btcusd-rest-ticker", "rest-00"),
        "B16" => ("robinhood-crypto-btcusd-bbo", "rest-00"),
        "B17" => ("bitstamp-btcusd", "ws-00"),
        "B18" => ("bullish-btcusd", "ws-00"),
        "B19" => ("coinbase-advanced-btcusd-level2", "ws-00"),
        "B20" => ("coinbase-btcusd", "ws-00"),
        "B21" => ("crypto-com-btcusd-10ms", "ws-00"),
        "B22" => ("crypto-com-btcusd", "ws-00"),
        "B23" => ("gemini-spot-btcusd", "ws-00"),
        "B24" => ("kraken-btcusd", "ws-00"),
        "B25" => ("lmax-digital-btcusd", "ws-00"),
        "B26" => ("paxos-itbit-btcusd", "ws-00"),
        "B27" => ("bitstamp-btcusd-trades", "ws-00"),
        "B28" => ("bullish-btcusd-trades", "ws-00"),
        "B29" => ("coinbase-advanced-btcusd-trades", "ws-00"),
        "B30" => ("coinbase-btcusd-trades", "ws-00"),
        "B31" => ("crypto-com-btcusd-trades", "ws-00"),
        "B32" => ("gemini-btcusd-trades", "ws-00"),
        "B33" => ("kraken-btcusd-trades", "ws-00"),
        "B34" => ("lmax-digital-btcusd-trades", "ws-00"),
        "B35" => ("paxos-btcusd-trades", "ws-00"),
        "B36" => ("kalshi-btc-orderbooks", "kalshi-market-discovery"),
        "B37" => ("binance-us-btcusdt-trades", "ws-00"),
        "B39" => return Some(basis_source_key(spec)),
        "DG02" => ("gemini-dogeusd", "ws-00"),
        "DG04" => ("crypto-com-dogeusd", "ws-00"),
        "DG05" => ("bitstamp-dogeusd", "ws-00"),
        "DG07" => ("binance-dogeusdt", "ws-00"),
        "DG08" => ("bybit-dogeusdt", "ws-00"),
        "DG09" => ("okx-dogeusdt", "ws-00"),
        "DG10" => ("pyth-pro-dogeusd", "ws-00"),
        "DG11" => ("robinhood-crypto-dogeusd-bbo", "rest-00"),
        "DG13" => ("gemini-doge-predictions", "ws-00"),
        "DG16" => return Some(basis_source_key(spec)),
        "SL09" => ("pyth-pro-solusd", "ws-00"),
        "SL13" => ("gemini-solusd", "ws-00"),
        "SL14" => ("lmax-digital-solusd", "ws-00"),
        "SL15" => ("bitstamp-solusd", "ws-00"),
        "SL16" => ("crypto-com-solusd", "ws-00"),
        "SL17" => ("bullish-solusd", "ws-00"),
        "SL18" => return Some(derivative_basket_source_key(spec)),
        "SL19" => return Some(basis_source_key(spec)),
        "SL23" => ("robinhood-crypto-solusd-bbo", "rest-00"),
        "SL24" => ("gemini-sol-predictions", "ws-00"),
        _ => return None,
    };
    Some(mesh_key(spec, source_id, transport_id))
}

pub(crate) fn control_source_id(asset: Asset) -> &'static str {
    mesh_spec(asset).control_source_id
}

fn validate_inventory(inventory: &Inventory, spec: MeshSpec) -> Result<(), MeshError> {
    let mut ids = BTreeSet::new();
    let mut connections = 0_usize;
    for stream in inventory
        .websocket_streams
        .iter()
        .filter(|stream| stream.enabled)
    {
        if stream.websocket_urls.is_empty()
            || stream.maximum_frame_bytes == 0
            || stream.reconnect_backoff_ms == 0
        {
            return Err(MeshError::Invalid(format!(
                "{} has invalid WebSocket limits",
                stream.id
            )));
        }
        if !ids.insert(stream.id.as_str()) {
            return Err(MeshError::Invalid(format!(
                "duplicate source {}",
                stream.id
            )));
        }
        connections = connections.saturating_add(stream.websocket_urls.len());
    }
    for stream in inventory
        .rest_streams
        .iter()
        .filter(|stream| stream.enabled)
    {
        if stream.interval_ms == 0 || stream.maximum_frame_bytes == 0 {
            return Err(MeshError::Invalid(format!(
                "{} has invalid REST limits",
                stream.id
            )));
        }
        if !ids.insert(stream.id.as_str()) {
            return Err(MeshError::Invalid(format!(
                "duplicate source {}",
                stream.id
            )));
        }
        connections = connections.saturating_add(1);
    }
    let expected = spec
        .expected_source_ids
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    if ids != expected
        || ids.len() != spec.expected_source_ids.len()
        || connections != spec.expected_connections
    {
        return Err(MeshError::Invalid(format!(
            "{} expected {} logical sources and {} connections; found {} and {connections}",
            spec.asset.display(),
            spec.expected_source_ids.len(),
            spec.expected_connections,
            ids.len(),
        )));
    }
    Ok(())
}

fn run_inventory(inventory: Inventory, context: MeshContext) {
    let Ok(runtime) = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
    else {
        publish_control(&context, SourceStatus::Faulted, 0, 1);
        return;
    };
    runtime.block_on(async move {
        let mut tasks = tokio::task::JoinSet::new();
        for stream in inventory
            .websocket_streams
            .into_iter()
            .filter(|stream| stream.enabled)
        {
            for (index, endpoint) in stream.websocket_urls.iter().cloned().enumerate() {
                let context = context.clone();
                let stream = stream.clone();
                tasks.spawn(async move {
                    websocket_supervisor(stream, endpoint, format!("ws-{index:02}"), context).await;
                });
            }
        }
        for stream in inventory
            .rest_streams
            .into_iter()
            .filter(|stream| stream.enabled)
        {
            let context = context.clone();
            tasks.spawn(async move { rest_supervisor(stream, context).await });
        }
        let control_context = context.clone();
        tasks.spawn(async move { control_loop(control_context).await });
        while tasks.join_next().await.is_some() {
            if context.stop.load(Ordering::Acquire) {
                tasks.abort_all();
                break;
            }
        }
    });
}

async fn control_loop(context: MeshContext) {
    let mut version = 0_u64;
    while !context.stop.load(Ordering::Acquire) {
        version = version.saturating_add(1);
        let ready = context.sources.lock().map_or(0, |sources| {
            sources
                .latest()
                .values()
                .filter(|source| {
                    source.source_id.starts_with(context.spec.prefix)
                        && source.status == SourceStatus::Ready
                        && !matches!(source.value, SourceValue::Heartbeat)
                })
                .count()
        });
        publish_control(
            &context,
            if ready > 0 {
                SourceStatus::Ready
            } else {
                SourceStatus::Connecting
            },
            ready,
            version,
        );
        tokio::time::sleep(CONTROL_INTERVAL).await;
    }
}

fn publish_control(context: &MeshContext, status: SourceStatus, ready: usize, version: u64) {
    let ready = ready as f64;
    publish(
        &context.sources,
        SourceSnapshot {
            source_id: context.spec.control_source_id.to_owned(),
            asset: context.spec.asset,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: monotonic_ns(),
            version,
            status,
            value: SourceValue::Spot {
                price: ready.max(0.001),
                bid: Some(ready),
                ask: Some(context.spec.expected_connections as f64),
                signed_flow: context.spec.expected_source_ids.len() as f64,
            },
        },
    );
}

async fn websocket_supervisor(
    stream: WebSocketSource,
    endpoint: String,
    transport_id: String,
    context: MeshContext,
) {
    let key = mesh_key(context.spec, &stream.id, &transport_id);
    let mut version = 0_u64;
    let mut connection_generation = 0_u64;
    publish_status(
        &context.sources,
        context.spec.asset,
        &key,
        SourceStatus::Connecting,
        version,
    );
    while !context.stop.load(Ordering::Acquire) {
        connection_generation = connection_generation.saturating_add(1);
        // A transport reconnect begins a new causal source epoch. Remove the
        // replaceable slot and restart its local version so consumers can
        // clear pre-disconnect return/flow/book history rather than treating
        // the first recovered quote as a continuous directional move.
        if let Ok(mut sources) = context.sources.lock() {
            sources.remove(&key);
        }
        version = 0;
        let result = websocket_once(
            &stream,
            &endpoint,
            &transport_id,
            connection_generation,
            &context,
            &mut version,
        )
        .await;
        if context.stop.load(Ordering::Acquire) {
            break;
        }
        report_failure(
            &key,
            result.as_ref().err().map_or("unknown", String::as_str),
        );
        version = version.saturating_add(1);
        publish_status(
            &context.sources,
            context.spec.asset,
            &key,
            SourceStatus::Faulted,
            version,
        );
        tokio::time::sleep(Duration::from_millis(stream.reconnect_backoff_ms).max(RECONNECT_FLOOR))
            .await;
    }
}

async fn websocket_once(
    stream: &WebSocketSource,
    endpoint: &str,
    transport_id: &str,
    connection_generation: u64,
    context: &MeshContext,
    version: &mut u64,
) -> Result<(), String> {
    let mut subscriptions = stream.subscription_messages.clone();
    materialize_subscriptions(stream, transport_id, &mut subscriptions, context, version).await?;
    let request = websocket_request(endpoint, &stream.authentication, context)?;
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|error| error.to_string())?;
    if stream.protocol == "crypto_com" {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for mut subscription in subscriptions {
        if stream.protocol == "crypto_com" {
            replace_nonce(&mut subscription);
        }
        socket
            .send(Message::Text(subscription.to_string().into()))
            .await
            .map_err(|error| error.to_string())?;
    }
    let key = mesh_key(context.spec, &stream.id, transport_id);
    *version = version.saturating_add(1);
    publish_status(
        &context.sources,
        context.spec.asset,
        &key,
        SourceStatus::Connecting,
        *version,
    );
    let mut decoder = StreamDecoder::default();
    let mut last_alltick_heartbeat = Instant::now();
    let connected_at = Instant::now();
    let mut undecoded_frames = 0_u64;
    let mut reported_no_typed_observation = false;
    while !context.stop.load(Ordering::Acquire) {
        if stream.protocol == "all_tick" && last_alltick_heartbeat.elapsed() >= ALLTICK_HEARTBEAT {
            socket
                .send(Message::Text(
                    json!({"cmd_id":22000,"seq_id":*version,"trace":"suite-btc-heartbeat","data":{}})
                        .to_string()
                        .into(),
                ))
                .await
                .map_err(|error| error.to_string())?;
            last_alltick_heartbeat = Instant::now();
        }
        let message = match tokio::time::timeout(READ_POLL, socket.next()).await {
            Err(_) => {
                if !reported_no_typed_observation
                    && connected_at.elapsed() >= Duration::from_secs(2)
                {
                    report_connected_without_value(&key, undecoded_frames);
                    reported_no_typed_observation = true;
                }
                continue;
            }
            Ok(None) => return Err("connection closed".to_owned()),
            Ok(Some(Err(error))) => return Err(error.to_string()),
            Ok(Some(Ok(message))) => message,
        };
        let payload = match message {
            Message::Text(text) => text.as_bytes().to_vec(),
            Message::Binary(bytes) => bytes.to_vec(),
            Message::Ping(bytes) => {
                socket
                    .send(Message::Pong(bytes))
                    .await
                    .map_err(|error| error.to_string())?;
                continue;
            }
            Message::Pong(_) | Message::Frame(_) => continue,
            Message::Close(_) => return Err("connection closed".to_owned()),
        };
        if payload.len() > stream.maximum_frame_bytes {
            return Err("frame exceeded configured bound".to_owned());
        }
        if stream.protocol == "crypto_com" {
            respond_crypto_heartbeat(&mut socket, &payload).await?;
        }
        if stream.protocol == "bitstamp"
            && std::str::from_utf8(&payload)
                .is_ok_and(|text| text.contains("bts:request_reconnect"))
        {
            return Err("provider requested reconnect".to_owned());
        }
        let received_at_ns = monotonic_ns();
        let points = decoder.decode_all(&stream.protocol, &stream.id, &stream.category, &payload);
        if points.is_empty() {
            undecoded_frames = undecoded_frames.saturating_add(1);
            if !reported_no_typed_observation
                && (undecoded_frames >= 10 || connected_at.elapsed() >= Duration::from_secs(2))
            {
                report_connected_without_value(&key, undecoded_frames);
                report_payload_shape(&key, &payload);
                reported_no_typed_observation = true;
            }
            continue;
        }
        for point in points {
            *version = version.saturating_add(1);
            publish_point(
                context,
                &key,
                &stream.id,
                &stream.category,
                &stream.unit,
                point,
                received_at_ns,
                *version,
                connection_generation,
            );
        }
    }
    Ok(())
}

async fn rest_supervisor(stream: RestSource, context: MeshContext) {
    let key = mesh_key(context.spec, &stream.id, "rest-00");
    let mut version = 0_u64;
    publish_status(
        &context.sources,
        context.spec.asset,
        &key,
        SourceStatus::Connecting,
        version,
    );
    while !context.stop.load(Ordering::Acquire) {
        let result = rest_once(&stream, &context).await;
        version = version.saturating_add(1);
        match result {
            Ok(point) => publish_point(
                &context,
                &key,
                &stream.id,
                &stream.category,
                &stream.unit,
                point,
                monotonic_ns(),
                version,
                1,
            ),
            Err(error) => {
                report_failure(&key, &error);
                publish_status(
                    &context.sources,
                    context.spec.asset,
                    &key,
                    SourceStatus::Faulted,
                    version,
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(stream.interval_ms)).await;
    }
}

fn report_failure(source_id: &str, error: &str) {
    if DIAGNOSTICS_ALLOWED.load(Ordering::Acquire)
        && std::env::var_os("SUITE_SOURCE_DIAGNOSTICS").is_some()
    {
        eprintln!(
            "supplemental source diagnostic: source={source_id} failure_class={}",
            failure_class(error)
        );
    }
}

fn report_connected_without_value(source_id: &str, undecoded_frames: u64) {
    if DIAGNOSTICS_ALLOWED.load(Ordering::Acquire)
        && std::env::var_os("SUITE_SOURCE_DIAGNOSTICS").is_some()
    {
        eprintln!(
            "supplemental source diagnostic: source={source_id} failure_class=connected_without_typed_observation undecoded_frames={undecoded_frames}"
        );
    }
}

fn report_payload_shape(source_id: &str, payload: &[u8]) {
    if !DIAGNOSTICS_ALLOWED.load(Ordering::Acquire)
        || std::env::var_os("SUITE_SOURCE_DIAGNOSTICS").is_none()
    {
        return;
    }
    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        eprintln!(
            "supplemental source diagnostic: source={source_id} payload_shape=non_json bytes={}",
            payload.len()
        );
        return;
    };
    let top_keys = value.as_object().map_or_else(
        || value_type(&value).to_owned(),
        |object| {
            object
                .keys()
                .take(12)
                .cloned()
                .collect::<Vec<_>>()
                .join(",")
        },
    );
    let nested = value
        .as_object()
        .and_then(|object| {
            object.iter().find_map(|(name, nested)| {
                let first = nested.as_array()?.first()?.as_object()?;
                Some(format!(
                    "{name}[].{}",
                    first.keys().take(12).cloned().collect::<Vec<_>>().join(",")
                ))
            })
        })
        .unwrap_or_else(|| "none".to_owned());
    let bbo = find_named(&value, &["bid"])
        .and_then(as_f64)
        .zip(find_named(&value, &["ask"]).and_then(as_f64))
        .map_or_else(
            || "none".to_owned(),
            |(bid, ask)| format!("bid={bid:.8},ask={ask:.8}"),
        );
    eprintln!(
        "supplemental source diagnostic: source={source_id} payload_shape=top[{top_keys}] nested[{nested}] bbo[{bbo}] bytes={}",
        payload.len()
    );
}

fn value_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn failure_class(error: &str) -> &'static str {
    let error = error.to_ascii_lowercase();
    if error.contains("401") || error.contains("unauthorized") {
        "authentication_unauthorized"
    } else if error.contains("403") || error.contains("forbidden") {
        "authentication_forbidden"
    } else if error.contains("404") || error.contains("not found") {
        "endpoint_not_found"
    } else if error.contains("429") || error.contains("rate limit") {
        "rate_limited"
    } else if error.contains("451") {
        "endpoint_legally_unavailable"
    } else if error.contains("credential") {
        "credential_unavailable_or_invalid"
    } else if error.contains("private key") || error.contains("signature") {
        "request_signing"
    } else if error.contains("tls") || error.contains("certificate") {
        "tls"
    } else if error.contains("dns") || error.contains("lookup") {
        "dns"
    } else if error.contains("timed out") || error.contains("timeout") {
        "timeout"
    } else if error.contains("connection closed") || error.contains("connection reset") {
        "transport_closed"
    } else if error.contains("refused") {
        "connection_refused"
    } else if error.contains("websocket protocol") || error.contains("handshake") {
        "websocket_protocol"
    } else if error.contains("no typed market observation") {
        "decode_no_typed_observation"
    } else if error.contains("discovery") {
        "market_discovery"
    } else if error.contains("http status") || error.contains("http error") {
        "http_status"
    } else {
        "transport_or_decode"
    }
}

async fn rest_once(stream: &RestSource, context: &MeshContext) -> Result<DecodedPoint, String> {
    let mut request = context.client.get(&stream.url);
    match &stream.authentication {
        Authentication::None => {}
        Authentication::BearerTokenFile { file } => {
            request = request.bearer_auth(read_secret(&context.secret_root, file)?);
        }
        Authentication::QueryTokenFile { file, parameter } => {
            request = request.query(&[(parameter, read_secret(&context.secret_root, file)?)]);
        }
        Authentication::RobinhoodCrypto { credential_file } => {
            let credential = read_robinhood(&context.secret_root, credential_file)?;
            let timestamp = unix_seconds().to_string();
            let url = Url::parse(&stream.url).map_err(|error| error.to_string())?;
            let mut path = url.path().to_owned();
            if let Some(query) = url.query() {
                path.push('?');
                path.push_str(query);
            }
            let signature = robinhood_signature(&credential, &timestamp, &path)?;
            request = request
                .header("x-api-key", credential.api_key)
                .header("x-timestamp", timestamp)
                .header("x-signature", signature);
        }
        Authentication::KalshiReadOnly { .. } => {
            return Err("Kalshi REST is not part of the generic polling mesh".to_owned());
        }
    }
    let response = request.send().await.map_err(|error| error.to_string())?;
    if !response.status().is_success() {
        return Err(format!("HTTP status {}", response.status()));
    }
    let payload = response.bytes().await.map_err(|error| error.to_string())?;
    if payload.len() > stream.maximum_frame_bytes {
        return Err("REST body exceeded configured bound".to_owned());
    }
    StreamDecoder::default()
        .decode(&stream.protocol, &stream.id, &stream.category, &payload)
        .ok_or_else(|| {
            report_payload_shape(&mesh_key(context.spec, &stream.id, "rest-00"), &payload);
            "REST body had no typed market observation".to_owned()
        })
}

fn websocket_request(
    endpoint: &str,
    authentication: &Authentication,
    context: &MeshContext,
) -> Result<tokio_tungstenite::tungstenite::http::Request<()>, String> {
    match authentication {
        Authentication::None => endpoint
            .into_client_request()
            .map_err(|error| error.to_string()),
        Authentication::BearerTokenFile { file } => {
            let token = read_secret(&context.secret_root, file)?;
            let mut request = endpoint
                .into_client_request()
                .map_err(|error| error.to_string())?;
            request.headers_mut().insert(
                "Authorization",
                HeaderValue::from_str(&format!("Bearer {token}"))
                    .map_err(|error| error.to_string())?,
            );
            Ok(request)
        }
        Authentication::QueryTokenFile { file, parameter } => {
            let token = read_secret(&context.secret_root, file)?;
            let mut url = Url::parse(endpoint).map_err(|error| error.to_string())?;
            url.query_pairs_mut().append_pair(parameter, &token);
            url.as_str()
                .into_client_request()
                .map_err(|error| error.to_string())
        }
        Authentication::KalshiReadOnly {
            descriptor_file,
            private_key_file,
        } => kalshi_read_request(
            endpoint,
            &context.secret_root,
            descriptor_file,
            private_key_file,
        ),
        Authentication::RobinhoodCrypto { .. } => {
            Err("Robinhood authentication is REST-only".to_owned())
        }
    }
}

async fn materialize_subscriptions(
    stream: &WebSocketSource,
    transport_id: &str,
    subscriptions: &mut [Value],
    context: &MeshContext,
    version: &mut u64,
) -> Result<(), String> {
    let encoded = serde_json::to_string(subscriptions).map_err(|error| error.to_string())?;
    let kalshi_placeholder = if encoded.contains("$KALSHI_DISCOVER_KXBTC") {
        Some("$KALSHI_DISCOVER_KXBTC")
    } else if encoded.contains("$KALSHI_DISCOVER_SERIES") {
        Some("$KALSHI_DISCOVER_SERIES")
    } else {
        None
    };
    if let Some(placeholder) = kalshi_placeholder {
        let payload = context
            .kalshi
            .discover_markets(context.spec.kalshi_series)
            .await
            .map_err(|error| error.to_string())?;
        let symbols =
            extract_prefixed_strings(&payload, &["ticker"], context.spec.kalshi_series, 500);
        if symbols.is_empty() {
            return Err(format!(
                "Kalshi discovery returned no {} market",
                context.spec.kalshi_series
            ));
        }
        replace_placeholder_array(subscriptions, placeholder, &symbols);
        *version = version.saturating_add(1);
        publish_discovery(
            context,
            &stream.id,
            "kalshi-market-discovery",
            symbols.len(),
            *version,
        );
    }
    if encoded.contains("$GEMINI_PREDICTION_SYMBOLS") {
        let payload = context
            .client
            .get("https://api.gemini.com/v1/prediction-markets/events?status=active&category=crypto&limit=100")
            .send()
            .await
            .map_err(|error| error.to_string())?
            .error_for_status()
            .map_err(|error| error.to_string())?
            .json::<Value>()
            .await
            .map_err(|error| error.to_string())?;
        let symbols = extract_prefixed_strings(
            &payload,
            &["instrumentSymbol", "symbol", "market_symbol", "ticker"],
            context.spec.gemini_prediction_prefix,
            64,
        );
        if symbols.is_empty() {
            return Err(format!(
                "Gemini discovery returned no active {} prediction",
                context.spec.asset.display()
            ));
        }
        if context.selected_leg_controller {
            let child_prefix = format!("{}/", mesh_key(context.spec, &stream.id, transport_id));
            if let Ok(mut sources) = context.sources.lock() {
                let obsolete = sources
                    .latest()
                    .into_keys()
                    .filter(|source_id| source_id.starts_with(&child_prefix))
                    .collect::<Vec<_>>();
                for source_id in obsolete {
                    sources.remove(&source_id);
                }
            }
        }
        let subscriptions_symbols = symbols
            .iter()
            .map(|symbol| format!("{symbol}@bookTicker"))
            .collect::<Vec<_>>();
        replace_placeholder_array(
            subscriptions,
            "$GEMINI_PREDICTION_SYMBOLS",
            &subscriptions_symbols,
        );
        *version = version.saturating_add(1);
        publish_discovery(
            context,
            &stream.id,
            "gemini-prediction-discovery",
            symbols.len(),
            *version,
        );
    }
    Ok(())
}

fn publish_discovery(
    context: &MeshContext,
    source_id: &str,
    transport_id: &str,
    count: usize,
    version: u64,
) {
    publish(
        &context.sources,
        SourceSnapshot {
            source_id: mesh_key(context.spec, source_id, transport_id),
            asset: context.spec.asset,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: monotonic_ns(),
            version,
            status: SourceStatus::Ready,
            value: SourceValue::Spot {
                price: 0.5,
                bid: Some(0.5),
                ask: Some(0.5),
                signed_flow: count as f64,
            },
        },
    );
}

#[allow(clippy::too_many_arguments)]
fn publish_point(
    context: &MeshContext,
    key: &str,
    logical_source_id: &str,
    category: &str,
    unit: &str,
    point: DecodedPoint,
    received_at_ns: u64,
    version: u64,
    _connection_generation: u64,
) {
    let source_time_ms = point.source_time_ms;
    let prediction_orientation = point
        .instrument_id
        .as_deref()
        .and_then(|instrument| {
            if instrument.ends_with("-UP") || instrument.ends_with("_UP") {
                Some(1_i8)
            } else if instrument.ends_with("-DOWN") || instrument.ends_with("_DOWN") {
                Some(-1_i8)
            } else {
                None
            }
        })
        .filter(|_| {
            point.price > 0.0
                && point.price < 1.0
                && point.bid.is_none_or(|bid| bid > 0.0 && bid < 1.0)
                && point.ask.is_none_or(|ask| ask > 0.0 && ask < 1.0)
        });
    let source_key = if context.selected_leg_controller
        && category == "prediction-market"
        && logical_source_id.starts_with("gemini-")
        && prediction_orientation.is_some()
    {
        point.instrument_id.as_deref().map_or_else(
            || key.to_owned(),
            |instrument| {
                format!(
                    "{key}/{}__asset_up_aligned",
                    source_identity_component(instrument)
                )
            },
        )
    } else {
        key.to_owned()
    };
    let (aligned_price, aligned_bid, aligned_ask, aligned_bid_quantity, aligned_ask_quantity) =
        if prediction_orientation == Some(-1) {
            (
                1.0 - point.price,
                point.ask.map(|ask| 1.0 - ask),
                point.bid.map(|bid| 1.0 - bid),
                point.ask_quantity,
                point.bid_quantity,
            )
        } else {
            (
                point.price,
                point.bid,
                point.ask,
                point.bid_quantity,
                point.ask_quantity,
            )
        };
    let value = if is_trade_category(category) {
        SourceValue::ExternalTrade {
            trade_id: point
                .trade_id
                .clone()
                .unwrap_or_else(|| format!("{source_key}:{version}")),
            price: aligned_price,
            quantity: point.trade_quantity.unwrap_or_default(),
            aggressor: point.aggressor,
        }
    } else {
        SourceValue::ExternalBook {
            price: aligned_price,
            bid: aligned_bid,
            ask: aligned_ask,
            bid_quantity: aligned_bid_quantity,
            ask_quantity: aligned_ask_quantity,
        }
    };
    let snapshot = SourceSnapshot {
        source_id: source_key,
        asset: context.spec.asset,
        family: source_family(logical_source_id, category),
        source_time_ms,
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value,
    };
    let selected_directional_book = context.selected_leg_controller
        && ((!logical_source_id.starts_with("kalshi-")
            && !matches!(category, "prediction-market" | "prediction-market-event"))
            || category == "official-reference"
            || (logical_source_id.starts_with("gemini-")
                && category == "prediction-market"
                && prediction_orientation.is_some()));
    if is_trade_category(category) || selected_directional_book {
        publish_ordered(&context.sources, snapshot);
    } else {
        publish(&context.sources, snapshot);
    }
    if let Ok(mut tracker) = context.basis.lock()
        && let Some(snapshot) = tracker.observe(
            context.spec,
            logical_source_id,
            unit,
            &point,
            received_at_ns,
        )
    {
        publish(&context.sources, snapshot);
    }
    // Retained only for legacy engines whose frozen SL18 contract consumes
    // the derived basket. Selected executable-leg profiles bypass it and use
    // the causally ordered measured derivative books/prints directly.
    if !context.selected_leg_controller
        && category == "derivative"
        && let Ok(mut tracker) = context.derivatives.lock()
        && let Some(snapshot) =
            tracker.observe(context.spec, logical_source_id, point, received_at_ns)
    {
        publish(&context.sources, snapshot);
    }
}

fn source_identity_component(value: &str) -> String {
    value
        .chars()
        .take(96)
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
                character
            } else {
                '_'
            }
        })
        .collect()
}

fn source_family(source_id: &str, category: &str) -> SourceFamily {
    if source_id.starts_with("kalshi-") {
        SourceFamily::Kalshi
    } else if source_id.starts_with("pyth-") {
        SourceFamily::Oracle
    } else if matches!(category, "derivative" | "derivative-trade") {
        SourceFamily::Derivative
    } else {
        SourceFamily::Spot
    }
}

fn is_trade_category(category: &str) -> bool {
    matches!(category, "spot-trade" | "derivative-trade")
}

fn publish_status(
    sources: &Arc<Mutex<SourceSupervisor>>,
    asset: Asset,
    source_id: &str,
    status: SourceStatus,
    version: u64,
) {
    publish(
        sources,
        SourceSnapshot {
            source_id: source_id.to_owned(),
            asset,
            family: SourceFamily::Spot,
            source_time_ms: None,
            received_at_ns: monotonic_ns(),
            version,
            status,
            value: SourceValue::Heartbeat,
        },
    );
}

fn publish(sources: &Arc<Mutex<SourceSupervisor>>, snapshot: SourceSnapshot) {
    if let Ok(mut sources) = sources.lock() {
        sources.publish(snapshot);
    }
}

fn publish_ordered(sources: &Arc<Mutex<SourceSupervisor>>, snapshot: SourceSnapshot) {
    if let Ok(mut sources) = sources.lock() {
        let _ = sources.publish_ordered(snapshot);
    }
}

fn mesh_key(spec: MeshSpec, source_id: &str, transport_id: &str) -> String {
    format!("{}{source_id}/{transport_id}", spec.prefix)
}

fn basis_source_key(spec: MeshSpec) -> String {
    mesh_key(spec, "usdt-usd-basis", "derived")
}

fn derivative_basket_source_key(spec: MeshSpec) -> String {
    mesh_key(spec, "derivative-basket", "derived")
}

fn median(values: impl IntoIterator<Item = f64>) -> Option<f64> {
    let mut values = values
        .into_iter()
        .filter(|value| value.is_finite() && *value > 0.0)
        .collect::<Vec<_>>();
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let middle = values.len() / 2;
    Some(if values.len() % 2 == 0 {
        f64::midpoint(values[middle - 1], values[middle])
    } else {
        values[middle]
    })
}

fn read_secret(root: &Path, configured: &str) -> Result<String, String> {
    let path = resolve_secret(root, configured)?;
    let value = fs::read_to_string(path).map_err(|error| error.to_string())?;
    let value = value.trim();
    if value.is_empty() {
        return Err("credential file is empty".to_owned());
    }
    Ok(value.to_owned())
}

fn read_robinhood(root: &Path, configured: &str) -> Result<RobinhoodCredential, String> {
    let path = resolve_secret(root, configured)?;
    let credential: RobinhoodCredential =
        serde_json::from_slice(&fs::read(path).map_err(|error| error.to_string())?)
            .map_err(|error| error.to_string())?;
    if credential.api_key.trim().is_empty() || credential.private_key_base64.trim().is_empty() {
        return Err("Robinhood credential is incomplete".to_owned());
    }
    Ok(credential)
}

fn kalshi_read_request(
    endpoint: &str,
    root: &Path,
    descriptor_file: &str,
    private_key_file: &str,
) -> Result<tokio_tungstenite::tungstenite::http::Request<()>, String> {
    let descriptor_path = resolve_secret(root, descriptor_file)?;
    let descriptor: Value =
        serde_json::from_slice(&fs::read(descriptor_path).map_err(|error| error.to_string())?)
            .map_err(|error| error.to_string())?;
    let key_id = descriptor
        .get("key_id")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| "Kalshi read descriptor has no key_id".to_owned())?;
    let private_key_path = resolve_secret(root, private_key_file)?;
    let private_key_pem =
        fs::read_to_string(private_key_path).map_err(|error| error.to_string())?;
    let private_key = RsaPrivateKey::from_pkcs8_pem(&private_key_pem)
        .or_else(|_| RsaPrivateKey::from_pkcs1_pem(&private_key_pem))
        .map_err(|error| error.to_string())?;
    let timestamp = unix_millis().to_string();
    let path = Url::parse(endpoint)
        .map_err(|error| error.to_string())?
        .path()
        .to_owned();
    let message = format!("{timestamp}GET{path}");
    let signing_key = RsaSigningKey::<Sha256>::new_with_salt_len(private_key, 32);
    let signature = signing_key.sign_with_rng(&mut OsRng, message.as_bytes());
    let mut request = endpoint
        .into_client_request()
        .map_err(|error| error.to_string())?;
    request.headers_mut().insert(
        "KALSHI-ACCESS-KEY",
        HeaderValue::from_str(key_id).map_err(|error| error.to_string())?,
    );
    request.headers_mut().insert(
        "KALSHI-ACCESS-TIMESTAMP",
        HeaderValue::from_str(&timestamp).map_err(|error| error.to_string())?,
    );
    request.headers_mut().insert(
        "KALSHI-ACCESS-SIGNATURE",
        HeaderValue::from_str(&BASE64.encode(signature.to_bytes()))
            .map_err(|error| error.to_string())?,
    );
    Ok(request)
}

fn resolve_secret(root: &Path, configured: &str) -> Result<PathBuf, String> {
    let configured = Path::new(configured);
    let Some(name) = configured.file_name() else {
        return Err("credential path has no file name".to_owned());
    };
    let candidates = [
        root.join(configured),
        root.join(name),
        root.join("shared-signal-sources").join(name),
        root.join("btc").join(name),
    ];
    let mut matches = candidates
        .into_iter()
        .filter(|candidate| candidate.is_file())
        .collect::<Vec<_>>();
    matches.sort();
    matches.dedup();
    match matches.as_slice() {
        [path] => Ok(path.clone()),
        [] => Err(format!(
            "credential {} is absent from the configured SSD hierarchy",
            name.to_string_lossy()
        )),
        _ => Err(format!(
            "credential {} is ambiguous in the configured SSD hierarchy",
            name.to_string_lossy()
        )),
    }
}

fn robinhood_signature(
    credential: &RobinhoodCredential,
    timestamp: &str,
    path: &str,
) -> Result<String, String> {
    let seed = BASE64
        .decode(credential.private_key_base64.trim())
        .map_err(|error| error.to_string())?;
    let seed: [u8; 32] = seed
        .try_into()
        .map_err(|_| "Robinhood signing seed must contain exactly 32 bytes".to_owned())?;
    let signing_key = SigningKey::from_bytes(&seed);
    let message = format!("{}{timestamp}{path}GET", credential.api_key);
    Ok(BASE64.encode(signing_key.sign(message.as_bytes()).to_bytes()))
}

async fn respond_crypto_heartbeat<S>(
    socket: &mut tokio_tungstenite::WebSocketStream<S>,
    payload: &[u8],
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        return Ok(());
    };
    if value.get("method").and_then(Value::as_str) == Some("public/heartbeat") {
        socket
            .send(Message::Text(
                json!({"id":value.get("id").cloned().unwrap_or(Value::from(0)),"method":"public/respond-heartbeat"})
                    .to_string()
                    .into(),
            ))
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn replace_nonce(value: &mut Value) {
    if let Some(object) = value.as_object_mut() {
        object.insert("nonce".to_owned(), Value::from(unix_millis()));
    }
}

fn extract_prefixed_strings(
    value: &Value,
    fields: &[&str],
    prefix: &str,
    maximum: usize,
) -> Vec<String> {
    let mut output = Vec::new();
    collect_prefixed_strings(value, fields, prefix, maximum, &mut output);
    output.sort();
    output.dedup();
    output.truncate(maximum);
    output
}

fn collect_prefixed_strings(
    value: &Value,
    fields: &[&str],
    prefix: &str,
    maximum: usize,
    output: &mut Vec<String>,
) {
    if output.len() >= maximum {
        return;
    }
    match value {
        Value::Object(object) => {
            for (field, candidate) in object {
                if fields.contains(&field.as_str())
                    && let Some(text) = candidate.as_str().filter(|text| text.starts_with(prefix))
                {
                    output.push(text.to_owned());
                }
                collect_prefixed_strings(candidate, fields, prefix, maximum, output);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_prefixed_strings(item, fields, prefix, maximum, output);
            }
        }
        _ => {}
    }
}

fn replace_placeholder_array(values: &mut [Value], placeholder: &str, replacements: &[String]) {
    for value in values {
        replace_in_value(value, placeholder, replacements);
    }
}

fn replace_in_value(value: &mut Value, placeholder: &str, replacements: &[String]) {
    match value {
        Value::Array(items) => {
            if items.len() == 1 && items.first().and_then(Value::as_str) == Some(placeholder) {
                *items = replacements.iter().cloned().map(Value::String).collect();
            } else {
                for item in items {
                    replace_in_value(item, placeholder, replacements);
                }
            }
        }
        Value::Object(object) => {
            for nested in object.values_mut() {
                replace_in_value(nested, placeholder, replacements);
            }
        }
        _ => {}
    }
}

#[derive(Debug, Default)]
struct StreamDecoder {
    books: BTreeMap<String, BookState>,
}

#[derive(Debug, Default)]
struct BookState {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
}

impl StreamDecoder {
    fn decode(
        &mut self,
        protocol: &str,
        source_id: &str,
        category: &str,
        payload: &[u8],
    ) -> Option<DecodedPoint> {
        self.decode_all(protocol, source_id, category, payload)
            .into_iter()
            .next()
    }

    fn decode_all(
        &mut self,
        protocol: &str,
        source_id: &str,
        category: &str,
        payload: &[u8],
    ) -> Vec<DecodedPoint> {
        let Ok(value) = serde_json::from_slice::<Value>(payload) else {
            return Vec::new();
        };
        if is_control_message(protocol, &value) {
            return Vec::new();
        }
        if is_trade_category(category) {
            if historical_trade_snapshot(protocol, &value) {
                return Vec::new();
            }
            return trade_records(protocol, &value)
                .into_iter()
                .filter_map(|record| decode_trade_point(protocol, record, &value))
                .collect();
        }
        let source_time_ms = decode_time_ms(&value);
        let series = series_id(source_id, &value).unwrap_or_else(|| source_id.to_owned());
        let Some(price_scale) = pyth_price_scale(source_id, &value) else {
            return Vec::new();
        };
        let decoded = if source_id == "kalshi-market-lifecycle" {
            (0.5, Some(0.5), Some(0.5), None, None, 0.0, None)
        } else if source_id.starts_with("kalshi-") && source_id.ends_with("-orderbooks") {
            let book = self.books.entry(series.clone()).or_default();
            update_kalshi_book(&value, book);
            let Some((bid, ask, bid_quantity, ask_quantity)) = book.top_with_quantities() else {
                return Vec::new();
            };
            (
                f64::midpoint(bid, ask),
                Some(bid),
                Some(ask),
                Some(bid_quantity),
                Some(ask_quantity),
                0.0,
                None,
            )
        } else if let Some((bid, ask, bid_quantity, ask_quantity)) =
            stateful_book(source_id, &value, &mut self.books, &series)
        {
            (
                f64::midpoint(bid, ask),
                Some(bid),
                Some(ask),
                Some(bid_quantity),
                Some(ask_quantity),
                0.0,
                None,
            )
        } else if let Some((bid, ask)) = source_bid_ask(source_id, &value) {
            let scale = if category == "prediction-market" && bid > 1.0 {
                0.01
            } else {
                1.0
            };
            let bid = bid * scale * price_scale;
            let ask = ask * scale * price_scale;
            let (bid_quantity, ask_quantity) = direct_quote_quantities(&value);
            (
                f64::midpoint(bid, ask),
                Some(bid),
                Some(ask),
                bid_quantity,
                ask_quantity,
                0.0,
                None,
            )
        } else {
            let Some(price) = scalar_price(source_id, &value) else {
                return Vec::new();
            };
            let price = price * price_scale;
            (price, None, None, None, None, 0.0, None)
        };
        let (price, bid, ask, bid_quantity, ask_quantity, explicit_flow, trade_id) = decoded;
        if !price.is_finite() || price <= 0.0 {
            return Vec::new();
        }
        let aggressor = if explicit_flow > 0.0 {
            TradeAggressor::Buy
        } else if explicit_flow < 0.0 {
            TradeAggressor::Sell
        } else {
            TradeAggressor::Unknown
        };
        vec![DecodedPoint {
            instrument_id: Some(series),
            price,
            bid,
            ask,
            bid_quantity,
            ask_quantity,
            trade_quantity: None,
            signed_flow: explicit_flow,
            trade_id,
            aggressor,
            source_time_ms,
        }]
    }
}

fn historical_trade_snapshot(protocol: &str, value: &Value) -> bool {
    match protocol {
        "kraken" | "bullish" => value
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|kind| kind.eq_ignore_ascii_case("snapshot")),
        "coinbase" => value.get("type").and_then(Value::as_str) == Some("last_match"),
        _ => false,
    }
}

fn is_control_message(protocol: &str, value: &Value) -> bool {
    let kind = value
        .get("type")
        .or_else(|| value.get("event"))
        .or_else(|| value.get("channel"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_lowercase();
    matches!(
        kind.as_str(),
        "heartbeat"
            | "heartbeats"
            | "subscriptions"
            | "subscribed"
            | "subscription_succeeded"
            | "systemstatus"
            | "status"
    ) || (protocol == "all_tick" && value.get("cmd_id").and_then(Value::as_i64) == Some(22000))
}

fn series_id(source_id: &str, value: &Value) -> Option<String> {
    let fields: &[&str] = if source_id.starts_with("gemini-") && source_id.ends_with("-predictions")
    {
        &["s", "instrumentSymbol", "symbol"]
    } else if source_id.starts_with("kalshi-") {
        &["market_ticker", "ticker", "underlying_ticker"]
    } else {
        &["symbol", "product_id", "instrument_name", "pair"]
    };
    find_named(value, fields)
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn scalar_price(source_id: &str, value: &Value) -> Option<f64> {
    let mut price = find_named(
        value,
        &[
            "value_usd",
            "price",
            "last_price",
            "lastPrice",
            "last",
            "close",
            "amount",
            "value",
            "p",
            "c",
        ],
    )
    .and_then(as_f64)?;
    if source_id.contains("prediction") && price > 1.0 {
        price *= 0.01;
    }
    Some(price)
}

fn pyth_price_scale(source_id: &str, value: &Value) -> Option<f64> {
    if !source_id.starts_with("pyth-pro-") {
        return Some(1.0);
    }
    let exponent = find_named(value, &["exponent", "expo"])
        .and_then(as_f64)
        .unwrap_or(-8.0);
    if exponent.fract() != 0.0 || !(-18.0..=18.0).contains(&exponent) {
        return None;
    }
    let scale = 10.0_f64.powi(exponent as i32);
    scale.is_finite().then_some(scale)
}

fn trade_records<'a>(protocol: &str, value: &'a Value) -> Vec<&'a Value> {
    let mut records = Vec::new();
    match protocol {
        "coinbase_advanced" => {
            if let Some(events) = value.get("events").and_then(Value::as_array) {
                for event in events {
                    if let Some(trades) = event.get("trades").and_then(Value::as_array) {
                        records.extend(trades);
                    }
                }
            }
        }
        "kraken" | "bybit" | "okx" => {
            if let Some(data) = value.get("data").and_then(Value::as_array) {
                records.extend(data);
            }
        }
        "crypto_com" => {
            if let Some(data) = value
                .get("result")
                .and_then(|result| result.get("data"))
                .and_then(Value::as_array)
            {
                records.extend(data);
            }
        }
        "bullish" => {
            if let Some(trades) = value
                .get("data")
                .and_then(|data| data.get("trades"))
                .and_then(Value::as_array)
            {
                records.extend(trades);
            }
        }
        "bitstamp" => {
            if let Some(data) = value.get("data") {
                records.push(data);
            }
        }
        "gemini" => {
            if let Some(data) = value.get("data").and_then(Value::as_array) {
                records.extend(data);
            } else {
                records.push(value);
            }
        }
        "lmax_digital" => records.push(value.get("data").unwrap_or(value)),
        _ => records.push(value),
    }
    records
}

fn decode_trade_point(protocol: &str, record: &Value, envelope: &Value) -> Option<DecodedPoint> {
    let price = trade_price(record).filter(|price| price.is_finite() && *price > 0.0)?;
    let quantity =
        trade_quantity(record).filter(|quantity| quantity.is_finite() && *quantity > 0.0)?;
    let direction = trade_sign(protocol, record);
    let aggressor = if direction > 0.0 {
        TradeAggressor::Buy
    } else if direction < 0.0 {
        TradeAggressor::Sell
    } else {
        TradeAggressor::Unknown
    };
    Some(DecodedPoint {
        instrument_id: None,
        price,
        bid: None,
        ask: None,
        bid_quantity: None,
        ask_quantity: None,
        trade_quantity: Some(quantity),
        signed_flow: direction * quantity,
        trade_id: trade_identity(protocol, record),
        aggressor,
        source_time_ms: decode_trade_time_ms(protocol, record).or_else(|| decode_time_ms(envelope)),
    })
}

fn trade_price(value: &Value) -> Option<f64> {
    find_named(
        value,
        &[
            "price",
            "p",
            "px",
            "last_price",
            "lastPrice",
            "last",
            "close",
            "c",
        ],
    )
    .and_then(as_f64)
}

fn trade_quantity(value: &Value) -> Option<f64> {
    find_named(
        value,
        &[
            "quantity",
            "qty",
            "size",
            "amount",
            "q",
            "v",
            "sz",
            "last_quantity",
            "lastQuantity",
            "volume",
        ],
    )
    .and_then(as_f64)
}

fn trade_identity(protocol: &str, value: &Value) -> Option<String> {
    let fields: &[&str] = match protocol {
        "bitstamp" => &["id"],
        "coinbase" | "coinbase_advanced" => &["trade_id", "tradeId"],
        "paxos" => &["match_number"],
        "kraken" => &["trade_id"],
        "gemini" => &["eventId", "trade_id", "t"],
        "bullish" => &["tradeId"],
        "crypto_com" => &["d"],
        "lmax_digital" => &["trade_id", "tradeId", "timestamp"],
        "binance_us" | "binance_spot" => &["t", "a"],
        "bybit" => &["i"],
        "okx" => &["tradeId"],
        _ => &[
            "trade_id", "tradeId", "tid", "sequence", "seq", "seqId", "id",
        ],
    };
    find_named(value, fields).and_then(|identity| match identity {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    })
}

fn decode_trade_time_ms(protocol: &str, value: &Value) -> Option<i64> {
    let fields: &[&str] = match protocol {
        "bitstamp" => &["microtimestamp", "timestamp"],
        "coinbase" | "coinbase_advanced" => &["time"],
        "paxos" => &["executed_at"],
        "kraken" => &["timestamp"],
        "gemini" => &["E", "timestamp"],
        "bullish" => &["createdAtTimestamp", "publishedAtTimestamp"],
        "crypto_com" => &["tn", "t"],
        "lmax_digital" => &["timestamp"],
        "binance_us" | "binance_spot" => &["T", "E"],
        "bybit" => &["T"],
        "okx" => &["ts"],
        _ => &[],
    };
    fields.iter().find_map(|field| {
        find_named(value, &[*field]).and_then(|candidate| timestamp_ms(candidate, field))
    })
}

fn direct_quote_quantities(value: &Value) -> (Option<f64>, Option<f64>) {
    let bid = find_named(
        value,
        &[
            "bestBidSize",
            "best_bid_size",
            "bid_size",
            "bidSize",
            "bidQuantity",
            "bid_qty",
            "bid1Size",
            "bidSz",
            "B",
        ],
    )
    .and_then(as_f64)
    .or_else(|| find_named(value, &["bids", "buy"]).and_then(first_level_quantity))
    .filter(|quantity| quantity.is_finite() && *quantity >= 0.0);
    let ask = find_named(
        value,
        &[
            "bestAskSize",
            "best_ask_size",
            "ask_size",
            "askSize",
            "askQuantity",
            "ask_qty",
            "ask1Size",
            "askSz",
            "A",
        ],
    )
    .and_then(as_f64)
    .or_else(|| find_named(value, &["asks", "sell"]).and_then(first_level_quantity))
    .filter(|quantity| quantity.is_finite() && *quantity >= 0.0);
    (bid, ask)
}

fn trade_sign(protocol: &str, value: &Value) -> f64 {
    match protocol {
        "bitstamp" => match value.get("type").and_then(as_f64).map(|kind| kind as i64) {
            Some(0) => 1.0,
            Some(1) => -1.0,
            _ => explicit_taker_sign(value),
        },
        // Both Coinbase feeds document `side` as the resting maker's side.
        "coinbase" | "coinbase_advanced" => value
            .get("side")
            .and_then(Value::as_str)
            .map(side_sign)
            .map_or(0.0, |sign| -sign),
        // These feeds expose quantity and price but no documented aggressor.
        "paxos" | "lmax_digital" => 0.0,
        "kraken" | "crypto_com" | "bybit" | "okx" => value
            .get(if protocol == "crypto_com" {
                "s"
            } else if protocol == "bybit" {
                "S"
            } else {
                "side"
            })
            .and_then(Value::as_str)
            .map_or(0.0, side_sign),
        "gemini" => value
            .get("m")
            .and_then(Value::as_bool)
            .map(|buyer_is_maker| if buyer_is_maker { -1.0 } else { 1.0 })
            .or_else(|| {
                value
                    .get("makerSide")
                    .or_else(|| value.get("maker_side"))
                    .and_then(Value::as_str)
                    .map(side_sign)
                    .map(|sign| -sign)
            })
            .unwrap_or_default(),
        "bullish" => value
            .get("isTaker")
            .and_then(Value::as_bool)
            .zip(value.get("side").and_then(Value::as_str))
            .map_or(0.0, |(is_taker, side)| {
                let sign = side_sign(side);
                if is_taker { sign } else { -sign }
            }),
        "binance_us" | "binance_spot" => {
            value
                .get("m")
                .and_then(Value::as_bool)
                .map_or(
                    0.0,
                    |buyer_is_maker| {
                        if buyer_is_maker { -1.0 } else { 1.0 }
                    },
                )
        }
        _ => explicit_taker_sign(value),
    }
}

fn explicit_taker_sign(value: &Value) -> f64 {
    value
        .get("taker_side")
        .or_else(|| value.get("takerSide"))
        .or_else(|| value.get("aggressor_side"))
        .and_then(Value::as_str)
        .map_or(0.0, side_sign)
}

fn side_sign(side: &str) -> f64 {
    match side.to_ascii_lowercase().as_str() {
        "buy" | "bid" | "b" => 1.0,
        "sell" | "ask" | "s" => -1.0,
        _ => 0.0,
    }
}

fn direct_bid_ask(value: &Value) -> Option<(f64, f64)> {
    let bid = find_named(
        value,
        &[
            "bestBidPrice",
            "best_bid",
            "bestBid",
            "bid",
            "bidPrice",
            "bid1Price",
            "bidPx",
            "b",
            "bid_inclusive_of_sell_spread",
        ],
    )
    .and_then(level_price)
    .or_else(|| find_named(value, &["bids", "buy", "b"]).and_then(first_level_price));
    let ask = find_named(
        value,
        &[
            "bestAskPrice",
            "best_ask",
            "bestAsk",
            "ask",
            "askPrice",
            "ask1Price",
            "askPx",
            "a",
            "ask_inclusive_of_buy_spread",
        ],
    )
    .and_then(level_price)
    .or_else(|| find_named(value, &["asks", "sell", "a"]).and_then(first_level_price));
    match (bid, ask) {
        (Some(bid), Some(ask)) if bid.is_finite() && ask.is_finite() && bid > 0.0 && ask >= bid => {
            Some((bid, ask))
        }
        _ => None,
    }
}

fn source_bid_ask(source_id: &str, value: &Value) -> Option<(f64, f64)> {
    if !source_id.starts_with("robinhood-crypto-") {
        return direct_bid_ask(value);
    }
    let bid = find_named(value, &["bid"]).and_then(as_f64)?;
    let ask = find_named(value, &["ask"]).and_then(as_f64)?;
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || ask <= 0.0 {
        return None;
    }
    // Robinhood v2 reports each side as the best quote across its partner
    // exchanges. Those independently sampled sides can cross. This feed is
    // contextual, not executable, so retain its midpoint while normalizing
    // the envelope expected by the canonical book type.
    Some((bid.min(ask), bid.max(ask)))
}

fn stateful_book(
    source_id: &str,
    value: &Value,
    books: &mut BTreeMap<String, BookState>,
    series: &str,
) -> Option<(f64, f64, f64, f64)> {
    let book = books.entry(series.to_owned()).or_default();
    match source_id {
        "coinbase-btcusd" => update_coinbase(value, book),
        "coinbase-advanced-btcusd-level2" => update_coinbase_advanced(value, book),
        "crypto-com-btcusd-10ms" => update_crypto_com(value, book),
        "kraken-btcusd" => update_kraken(value, book),
        "paxos-itbit-btcusd" => update_paxos(value, book),
        _ => return None,
    }
    book.top_with_quantities()
}

fn update_coinbase(value: &Value, book: &mut BookState) {
    match value.get("type").and_then(Value::as_str) {
        Some("snapshot") => book.reset(value.get("bids"), value.get("asks")),
        Some("l2update") => {
            if let Some(changes) = value.get("changes").and_then(Value::as_array) {
                for change in changes {
                    let Some(fields) = change.as_array() else {
                        continue;
                    };
                    if let (Some(side), Some(price), Some(quantity)) = (
                        fields.first().and_then(Value::as_str),
                        fields.get(1).and_then(as_f64),
                        fields.get(2).and_then(as_f64),
                    ) {
                        book.update(side == "buy", price, quantity);
                    }
                }
            }
        }
        _ => {}
    }
}

fn update_coinbase_advanced(value: &Value, book: &mut BookState) {
    let Some(events) = value.get("events").and_then(Value::as_array) else {
        return;
    };
    for event in events {
        if event.get("type").and_then(Value::as_str) == Some("snapshot") {
            book.clear();
        }
        let Some(updates) = event.get("updates").and_then(Value::as_array) else {
            continue;
        };
        for update in updates {
            if let (Some(side), Some(price), Some(quantity)) = (
                update.get("side").and_then(Value::as_str),
                update.get("price_level").and_then(as_f64),
                update.get("new_quantity").and_then(as_f64),
            ) {
                book.update(side.eq_ignore_ascii_case("bid"), price, quantity);
            }
        }
    }
}

fn update_crypto_com(value: &Value, book: &mut BookState) {
    let Some(result) = value.get("result") else {
        return;
    };
    let Some(data) = result
        .get("data")
        .and_then(Value::as_array)
        .and_then(|items| items.first())
    else {
        return;
    };
    match result.get("channel").and_then(Value::as_str) {
        Some("book") => book.reset(data.get("bids"), data.get("asks")),
        Some("book.update") => {
            let update = data.get("update").unwrap_or(data);
            book.apply(true, update.get("bids"));
            book.apply(false, update.get("asks"));
        }
        _ => {}
    }
}

fn update_kraken(value: &Value, book: &mut BookState) {
    let Some(data) = value
        .get("data")
        .and_then(Value::as_array)
        .and_then(|items| items.first())
    else {
        return;
    };
    match value.get("type").and_then(Value::as_str) {
        Some("snapshot") => book.reset(data.get("bids"), data.get("asks")),
        Some("update") => {
            book.apply(true, data.get("bids"));
            book.apply(false, data.get("asks"));
        }
        _ => {}
    }
}

fn update_paxos(value: &Value, book: &mut BookState) {
    match value.get("type").and_then(Value::as_str) {
        Some("SNAPSHOT") => book.reset(value.get("bids"), value.get("asks")),
        Some("UPDATE") => {
            if let (Some(price), Some(quantity)) = (
                value.get("price").and_then(as_f64),
                value.get("amount").and_then(as_f64),
            ) {
                book.update(
                    value.get("side").and_then(Value::as_str) == Some("BUY"),
                    price,
                    quantity,
                );
            }
        }
        _ => {}
    }
}

fn update_kalshi_book(value: &Value, book: &mut BookState) {
    let message = value.get("msg").unwrap_or(value);
    match value.get("type").and_then(Value::as_str) {
        Some("orderbook_snapshot") => {
            book.clear();
            book.apply(true, message.get("yes_dollars_fp"));
            if let Some(levels) = message.get("no_dollars_fp").and_then(Value::as_array) {
                for level in levels {
                    if let Some((no_bid, quantity)) = level_parts(level) {
                        book.update(false, 1.0 - no_bid, quantity);
                    }
                }
            }
        }
        Some("orderbook_delta") => {
            if let (Some(side), Some(price), Some(delta)) = (
                message.get("side").and_then(Value::as_str),
                message.get("price_dollars").and_then(as_f64),
                message.get("delta_fp").and_then(as_f64),
            ) {
                if side == "yes" {
                    book.add_delta(true, price, delta);
                } else if side == "no" {
                    book.add_delta(false, 1.0 - price, delta);
                }
            }
        }
        _ => {}
    }
}

impl BookState {
    fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    fn reset(&mut self, bids: Option<&Value>, asks: Option<&Value>) {
        self.clear();
        self.apply(true, bids);
        self.apply(false, asks);
    }

    fn apply(&mut self, bid: bool, levels: Option<&Value>) {
        let Some(levels) = levels.and_then(Value::as_array) else {
            return;
        };
        for level in levels {
            if let Some((price, quantity)) = level_parts(level) {
                self.update(bid, price, quantity);
            }
        }
    }

    fn update(&mut self, bid: bool, price: f64, quantity: f64) {
        if !price.is_finite() || price <= 0.0 || !quantity.is_finite() {
            return;
        }
        let key = (price * 1_000_000.0).round() as i64;
        let side = if bid { &mut self.bids } else { &mut self.asks };
        if quantity <= 0.0 {
            side.remove(&key);
        } else {
            side.insert(key, quantity);
        }
    }

    fn add_delta(&mut self, bid: bool, price: f64, delta: f64) {
        let key = (price * 1_000_000.0).round() as i64;
        let side = if bid { &mut self.bids } else { &mut self.asks };
        let updated = side.get(&key).copied().unwrap_or(0.0) + delta;
        if updated <= 0.0 {
            side.remove(&key);
        } else {
            side.insert(key, updated);
        }
    }

    fn top_with_quantities(&self) -> Option<(f64, f64, f64, f64)> {
        let (bid_key, bid_quantity) = self.bids.last_key_value()?;
        let (ask_key, ask_quantity) = self.asks.first_key_value()?;
        let bid = *bid_key as f64 / 1_000_000.0;
        let ask = *ask_key as f64 / 1_000_000.0;
        (bid > 0.0 && ask >= bid).then_some((bid, ask, *bid_quantity, *ask_quantity))
    }
}

fn level_parts(value: &Value) -> Option<(f64, f64)> {
    if let Some(fields) = value.as_array() {
        return Some((
            fields.first().and_then(as_f64)?,
            fields.get(1).and_then(as_f64)?,
        ));
    }
    let object = value.as_object()?;
    let price = ["price", "p", "px"]
        .into_iter()
        .find_map(|field| object.get(field).and_then(as_f64))?;
    let quantity = ["qty", "amount", "quantity", "size", "q"]
        .into_iter()
        .find_map(|field| object.get(field).and_then(as_f64))?;
    Some((price, quantity))
}

fn level_price(value: &Value) -> Option<f64> {
    if value.is_array() || value.is_object() {
        level_parts(value).map(|(price, _)| price)
    } else {
        as_f64(value)
    }
}

fn first_level_price(value: &Value) -> Option<f64> {
    let first = value.as_array()?.first()?;
    level_price(first)
}

fn first_level_quantity(value: &Value) -> Option<f64> {
    let first = value.as_array()?.first()?;
    level_parts(first).map(|(_, quantity)| quantity)
}

fn decode_time_ms(value: &Value) -> Option<i64> {
    for field in [
        "feedUpdateTimestamp",
        "source_ts_ms",
        "timestamp",
        "time",
        "microtimestamp",
        "event_time",
        "E",
        "T",
        "ts",
        "t",
    ] {
        if let Some(candidate) = find_named(value, &[field])
            && let Some(timestamp) = timestamp_ms(candidate, field)
        {
            return Some(timestamp);
        }
    }
    None
}

fn timestamp_ms(value: &Value, field: &str) -> Option<i64> {
    if let Some(text) = value.as_str() {
        if let Ok(number) = text.parse::<i128>() {
            return integer_timestamp_ms(number, field);
        }
        return DateTime::parse_from_rfc3339(text)
            .ok()
            .map(|timestamp| timestamp.timestamp_millis());
    }
    value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from))
        .and_then(|number| integer_timestamp_ms(number, field))
}

fn integer_timestamp_ms(number: i128, field: &str) -> Option<i64> {
    let magnitude = number.unsigned_abs();
    let millis = if field == "microtimestamp"
        || (1_000_000_000_000_000..1_000_000_000_000_000_000).contains(&magnitude)
    {
        number / 1_000
    } else if magnitude >= 1_000_000_000_000_000_000 {
        number / 1_000_000
    } else if magnitude >= 1_000_000_000_000 {
        number
    } else if magnitude >= 1_000_000_000 {
        number * 1_000
    } else {
        return None;
    };
    i64::try_from(millis).ok()
}

fn find_named<'a>(value: &'a Value, names: &[&str]) -> Option<&'a Value> {
    match value {
        Value::Object(object) => {
            for name in names {
                if let Some(found) = object.get(*name) {
                    return Some(found);
                }
            }
            object.values().find_map(|nested| find_named(nested, names))
        }
        Value::Array(items) => items.iter().find_map(|nested| find_named(nested, names)),
        _ => None,
    }
}

fn as_f64(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn monotonic_ns() -> u64 {
    crate::supervisor::monotonic_ns()
}

fn unix_millis() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_inventory_has_exact_source_and_connection_coverage() {
        let bytes = fs::read(
            "feeds/bitcoin/config/streams.json",
        )
        .expect("canonical inventory should be present");
        let inventory: Inventory = serde_json::from_slice(&bytes).expect("inventory JSON");
        validate_inventory(&inventory, mesh_spec(Asset::Btc))
            .expect("canonical inventory must bind exactly");
    }

    #[test]
    fn every_public_btc_contract_has_one_live_source_binding() {
        for index in 1..=39 {
            let id = format!("B{index:02}");
            if matches!(id.as_str(), "B08" | "B12" | "B38") {
                continue;
            }
            assert!(
                contract_source_key(Asset::Btc, &id).is_some(),
                "missing {id}"
            );
        }
    }

    #[test]
    fn doge_and_sol_inventories_bind_their_exact_supplemental_contracts() {
        const DOGE_CONTRACTS: [&str; 10] = [
            "DG02", "DG04", "DG05", "DG07", "DG08", "DG09", "DG10", "DG11", "DG13", "DG16",
        ];
        const SOL_CONTRACTS: [&str; 10] = [
            "SL09", "SL13", "SL14", "SL15", "SL16", "SL17", "SL18", "SL19", "SL23", "SL24",
        ];
        for (asset, path, contracts) in [
            (
                Asset::Doge,
                "feeds/doge/source_inventory.json",
                DOGE_CONTRACTS.as_slice(),
            ),
            (
                Asset::Sol,
                "feeds/solana/source_inventory.json",
                SOL_CONTRACTS.as_slice(),
            ),
        ] {
            let bytes = fs::read(path).expect("asset inventory should be present");
            let inventory: Inventory = serde_json::from_slice(&bytes).expect("inventory JSON");
            validate_inventory(&inventory, mesh_spec(asset))
                .expect("asset inventory must bind exactly");
            for contract_id in contracts {
                assert!(
                    contract_source_key(asset, contract_id).is_some(),
                    "missing {contract_id}"
                );
            }
        }
    }

    #[test]
    fn doge_and_sol_derivative_and_oracle_shapes_decode_without_btc_assumptions() {
        let doge = StreamDecoder::default()
            .decode(
                "bybit",
                "bybit-dogeusdt",
                "derivative",
                br#"{"topic":"tickers.DOGEUSDT","data":{"bid1Price":"0.201","ask1Price":"0.203"}}"#,
            )
            .expect("Bybit DOGE ticker");
        assert_eq!(
            (doge.bid, doge.ask, doge.price),
            (Some(0.201), Some(0.203), 0.202)
        );

        let sol = StreamDecoder::default()
            .decode(
                "okx",
                "okx-solusdt",
                "derivative",
                br#"{"data":[{"bidPx":"149.50","askPx":"149.70"}]}"#,
            )
            .expect("OKX SOL ticker");
        assert_eq!(
            (sol.bid, sol.ask, sol.price),
            (Some(149.5), Some(149.7), 149.6)
        );

        let oracle = StreamDecoder::default()
            .decode(
                "pyth_pro",
                "pyth-pro-solusd",
                "oracle",
                br#"{"price":14960000000,"feedUpdateTimestamp":1786478400000}"#,
            )
            .expect("Pyth SOL fixed-point price");
        assert_eq!(oracle.price, 149.6);
    }

    #[test]
    fn pyth_bbo_applies_payload_exponent_to_every_price_field() {
        let point = StreamDecoder::default()
            .decode(
                "pyth_pro",
                "pyth-pro-btcusd",
                "oracle",
                br#"{"type":"streamUpdated","parsed":{"priceFeeds":[{"price":"6363756883014","bestBidPrice":"6363751887801","bestAskPrice":"6363761878227","exponent":-8,"feedUpdateTimestamp":1786481225000000}]}}"#,
            )
            .expect("Pyth BBO should decode with its declared exponent");
        assert!((point.price - 63_637.568_830_14).abs() < 1.0e-9);
        assert_eq!(point.bid, Some(63_637.518_878_01));
        assert_eq!(point.ask, Some(63_637.618_782_27));
    }

    #[test]
    fn decoder_reconstructs_book_and_signed_trade_without_raw_retention() {
        let mut decoder = StreamDecoder::default();
        let book = decoder
            .decode(
                "coinbase",
                "coinbase-btcusd",
                "spot-order-book",
                br#"{"type":"snapshot","bids":[["64900","2"]],"asks":[["64902","3"]]}"#,
            )
            .expect("book");
        assert_eq!(
            (book.bid, book.ask, book.price),
            (Some(64_900.0), Some(64_902.0), 64_901.0)
        );

        let trade = decoder
            .decode(
                "binance_us",
                "binance-us-btcusdt-trades",
                "spot-trade",
                br#"{"e":"trade","p":"63659.4","q":"0.25","m":true}"#,
            )
            .expect("trade");
        assert_eq!(trade.price, 63_659.4);
        assert_eq!(trade.signed_flow, -0.25);
    }

    #[test]
    fn robinhood_crossed_partner_quotes_remain_a_typed_context_value() {
        let point = StreamDecoder::default()
            .decode(
                "robinhood",
                "robinhood-crypto-btcusd-bbo",
                "slow-context",
                br#"{"results":[{"symbol":"BTC-USD","bid":"63583.03","ask":"63580.82"}]}"#,
            )
            .expect("crossed partner quotes should remain contextual evidence");
        assert_eq!(point.bid, Some(63_580.82));
        assert_eq!(point.ask, Some(63_583.03));
        assert_eq!(point.price, 63_581.925);
    }

    #[test]
    fn ssd_secret_resolver_finds_nested_source_credentials_without_values() {
        let root = Path::new(
            "secrets",
        );
        for configured in [
            "secrets/alltick-trial-api-token.secret",
            "secrets/pyth-terminal-api-key.secret",
            "secrets/robinhood-crypto-api-credential.json",
            "secrets/kalshi-production-read-credential.json",
        ] {
            assert!(
                resolve_secret(root, configured).is_ok(),
                "missing {configured}"
            );
        }
    }
}
