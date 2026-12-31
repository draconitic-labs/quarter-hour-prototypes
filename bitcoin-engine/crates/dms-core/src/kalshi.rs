//! Authenticated Kalshi V2 event-order transport.
//!
//! Construction requires a retained exclusive write lease before credential bytes are
//! loaded. The module is inert until an operator explicitly builds and entitles it.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, Utc};
use dms_domain::{CountMicros, MICROS_PER_DOLLAR, PriceMicros, Side, TimestampNs};
use rand::rngs::OsRng;
use reqwest::Method;
use reqwest::blocking::{Client, RequestBuilder, Response};
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue};
use rsa::RsaPrivateKey;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::pss::SigningKey;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use signature::{RandomizedSigner, SignatureEncoding};
use url::Url;

use crate::adapters::parse_decimal_micros;
use crate::config::SelfTradePreventionPolicy;
use crate::execution::{
    AmendRequest, ClientOrderLookup, DurableOrder, EndpointCosts, ExecutionError, FinalWriteGuard,
    GatewayAmendOutcome, GatewayCancelOutcome, GatewayCreateOutcome, GatewayCumulativeFill,
    GatewayDecreaseOutcome, GatewayError, MarketRules, OrderGateway, OrderIntent, OrderVerb,
    PriceRange, ReconciledOrder, ReconciledStatus, TimeInForce,
};

const CREATE_PATH: &str = "/trade-api/v2/portfolio/events/orders";
const LIST_PATH: &str = "/trade-api/v2/portfolio/orders";
const MAX_RESPONSE_BYTES: usize = 1_048_576;
const BTC_FIFTEEN_MINUTE_CONTRACT_NS: i64 = 15 * 60 * 1_000_000_000;
const RATE_LIMIT_RETRY_DELAYS: [Duration; 4] = [
    Duration::from_millis(100),
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
];
/// Kalshi fixed-point contract counts accept two fractional decimal places.
pub const KALSHI_CONTRACT_GRANULARITY_MICROS: i64 = 10_000;

pub struct FleetWriteLease {
    inner: Arc<FleetWriteLeaseInner>,
}

#[derive(Debug)]
struct FleetWriteLeaseInner {
    path: PathBuf,
    file: Option<File>,
    nonce: String,
}

impl FleetWriteLease {
    pub fn acquire(path: impl AsRef<Path>) -> Result<Self, GatewayError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|error| GatewayError::Authentication(error.to_string()))?;
        }
        let nonce = format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|error| GatewayError::Authentication(error.to_string()))?
                .as_nanos()
        );
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(&path)
            .map_err(|error| {
                GatewayError::Authentication(format!(
                    "exclusive write lease {} unavailable: {error}",
                    path.display()
                ))
            })?;
        file.try_lock().map_err(|error| {
            GatewayError::Authentication(format!(
                "exclusive write lease {} unavailable: {error}",
                path.display()
            ))
        })?;
        file.set_len(0)
            .map_err(|error| GatewayError::Authentication(error.to_string()))?;
        file.write_all(nonce.as_bytes())
            .and_then(|()| file.sync_data())
            .map_err(|error| GatewayError::Authentication(error.to_string()))?;
        Ok(Self {
            inner: Arc::new(FleetWriteLeaseInner {
                path,
                file: Some(file),
                nonce,
            }),
        })
    }

    fn verify_owned(&self) -> Result<(), ExecutionError> {
        verify_lease_inner(&self.inner)
    }
}

fn verify_lease_inner(inner: &FleetWriteLeaseInner) -> Result<(), ExecutionError> {
    let Some(file) = inner.file.as_ref() else {
        return Err(ExecutionError::InvalidOrder(
            "write lease is not retained".to_owned(),
        ));
    };
    let mut retained = file.try_clone().map_err(|error| {
        ExecutionError::InvalidOrder(format!("write lease cannot be verified: {error}"))
    })?;
    retained.seek(SeekFrom::Start(0)).map_err(|error| {
        ExecutionError::InvalidOrder(format!("write lease cannot be verified: {error}"))
    })?;
    let mut current = String::new();
    retained.read_to_string(&mut current).map_err(|error| {
        ExecutionError::InvalidOrder(format!("write lease cannot be verified: {error}"))
    })?;
    if current != inner.nonce {
        return Err(ExecutionError::InvalidOrder(
            "write lease ownership changed".to_owned(),
        ));
    }
    Ok(())
}

impl Drop for FleetWriteLeaseInner {
    fn drop(&mut self) {
        self.file.take();
        if fs::read_to_string(&self.path).is_ok_and(|value| value == self.nonce) {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub struct LeaseKillGuard<'a> {
    pub lease: &'a FleetWriteLease,
    pub kill_path: &'a Path,
}

impl FinalWriteGuard for LeaseKillGuard<'_> {
    fn check_immediately_before_write(&self) -> Result<(), ExecutionError> {
        self.lease.verify_owned()?;
        if self.kill_path.exists() {
            return Err(ExecutionError::InvalidOrder(
                "operator kill file is engaged".to_owned(),
            ));
        }
        Ok(())
    }

    fn check_immediately_before_risk_reduction(&self) -> Result<(), ExecutionError> {
        self.lease.verify_owned()
    }
}

#[derive(Debug, Clone)]
pub struct OwnedLeaseKillGuard {
    lease: Arc<FleetWriteLeaseInner>,
    kill_path: PathBuf,
}

impl OwnedLeaseKillGuard {
    fn verify_owned(&self) -> Result<(), ExecutionError> {
        verify_lease_inner(&self.lease)
    }
}

impl FinalWriteGuard for OwnedLeaseKillGuard {
    fn check_immediately_before_write(&self) -> Result<(), ExecutionError> {
        self.verify_owned()?;
        if self.kill_path.exists() {
            return Err(ExecutionError::InvalidOrder(
                "operator kill file is engaged".to_owned(),
            ));
        }
        Ok(())
    }

    fn check_immediately_before_risk_reduction(&self) -> Result<(), ExecutionError> {
        self.verify_owned()
    }
}

impl FleetWriteLease {
    #[must_use]
    pub fn owned_kill_guard(&self, kill_path: impl AsRef<Path>) -> OwnedLeaseKillGuard {
        OwnedLeaseKillGuard {
            lease: Arc::clone(&self.inner),
            kill_path: kill_path.as_ref().to_path_buf(),
        }
    }
}

#[derive(Clone)]
pub struct KalshiCredentials {
    key_id: String,
    private_key: RsaPrivateKey,
}

impl KalshiCredentials {
    pub fn load_after_lease(
        lease: &FleetWriteLease,
        key_id: String,
        private_key_path: impl AsRef<Path>,
    ) -> Result<Self, GatewayError> {
        lease
            .verify_owned()
            .map_err(|error| GatewayError::Authentication(error.to_string()))?;
        load_credentials(key_id, private_key_path)
    }
}

/// Credentials that may authenticate read-only WebSocket subscriptions but
/// cannot be passed to the REST write gateway.
#[derive(Clone)]
pub struct KalshiReadCredentials {
    credentials: KalshiCredentials,
}

impl KalshiReadCredentials {
    pub fn load(key_id: String, private_key_path: impl AsRef<Path>) -> Result<Self, GatewayError> {
        Ok(Self {
            credentials: load_credentials(key_id, private_key_path)?,
        })
    }
}

fn load_credentials(
    key_id: String,
    private_key_path: impl AsRef<Path>,
) -> Result<KalshiCredentials, GatewayError> {
    if key_id.trim().is_empty() {
        return Err(GatewayError::Authentication(
            "API key ID is empty".to_owned(),
        ));
    }
    let pem = fs::read_to_string(private_key_path)
        .map_err(|error| GatewayError::Authentication(error.to_string()))?;
    let private_key = RsaPrivateKey::from_pkcs8_pem(&pem)
        .or_else(|_| RsaPrivateKey::from_pkcs1_pem(&pem))
        .map_err(|error| GatewayError::Authentication(error.to_string()))?;
    Ok(KalshiCredentials {
        key_id,
        private_key,
    })
}

pub trait MillisClock {
    fn now_ms(&self) -> Result<i64, GatewayError>;
}

#[derive(Debug, Clone, Copy)]
pub struct SystemMillisClock;

impl MillisClock for SystemMillisClock {
    fn now_ms(&self) -> Result<i64, GatewayError> {
        let millis = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| GatewayError::Authentication(error.to_string()))?
            .as_millis();
        i64::try_from(millis)
            .map_err(|_| GatewayError::Authentication("system time overflow".to_owned()))
    }
}

pub struct KalshiSigner<C> {
    credentials: KalshiCredentials,
    clock: C,
}

impl<C: MillisClock> KalshiSigner<C> {
    #[must_use]
    pub(crate) fn new(credentials: KalshiCredentials, clock: C) -> Self {
        Self { credentials, clock }
    }

    #[must_use]
    pub(crate) fn new_read_only(credentials: KalshiReadCredentials, clock: C) -> Self {
        Self {
            credentials: credentials.credentials,
            clock,
        }
    }

    pub fn sign(&self, method: &Method, path: &str) -> Result<SignedHeaders, GatewayError> {
        let timestamp = self.clock.now_ms()?.to_string();
        let path_without_query = path.split('?').next().unwrap_or(path);
        let message = signing_message(&timestamp, method.as_str(), path_without_query);
        let key = SigningKey::<Sha256>::new_with_salt_len(self.credentials.private_key.clone(), 32);
        let signature = key.sign_with_rng(&mut OsRng, message.as_bytes());
        Ok(SignedHeaders {
            key_id: self.credentials.key_id.clone(),
            timestamp,
            signature: BASE64.encode(signature.to_bytes()),
        })
    }
}

#[must_use]
pub fn signing_message(timestamp: &str, method: &str, path_without_query: &str) -> String {
    format!("{timestamp}{method}{path_without_query}")
}

pub struct SignedHeaders {
    key_id: String,
    timestamp: String,
    signature: String,
}

impl SignedHeaders {
    pub(crate) fn into_parts(self) -> (String, String, String) {
        (self.key_id, self.timestamp, self.signature)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SelfTradePrevention {
    TakerAtCross,
    Maker,
}

impl From<SelfTradePreventionPolicy> for SelfTradePrevention {
    fn from(value: SelfTradePreventionPolicy) -> Self {
        match value {
            SelfTradePreventionPolicy::TakerAtCross => Self::TakerAtCross,
            SelfTradePreventionPolicy::Maker => Self::Maker,
        }
    }
}

#[derive(Debug, Serialize)]
struct CreateOrderV2 {
    ticker: String,
    client_order_id: String,
    side: &'static str,
    count: String,
    price: String,
    time_in_force: &'static str,
    self_trade_prevention_type: &'static str,
    post_only: bool,
    cancel_order_on_pause: bool,
    reduce_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    subaccount: Option<u32>,
    exchange_index: i32,
}

#[derive(Debug, Deserialize)]
struct CreateOrderResponse {
    order_id: String,
    client_order_id: Option<String>,
    fill_count: String,
    remaining_count: String,
    ts_ms: i64,
    average_fee_paid: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ErrorResponse {
    code: Option<String>,
    message: Option<String>,
    details: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OrdersResponse {
    orders: Vec<WireOrder>,
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct OrderResponse {
    order: WireOrder,
}

#[derive(Debug, Serialize, Deserialize)]
struct WireOrder {
    order_id: String,
    client_order_id: Option<String>,
    #[serde(default)]
    ticker: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    outcome_side: Option<String>,
    #[serde(default)]
    book_side: Option<String>,
    #[serde(default)]
    reduce_only: Option<bool>,
    #[serde(default, alias = "price")]
    yes_price_dollars: Option<String>,
    #[serde(default, alias = "initial_count")]
    initial_count_fp: Option<String>,
    status: Option<String>,
    #[serde(alias = "fill_count")]
    fill_count_fp: String,
    #[serde(alias = "remaining_count")]
    remaining_count_fp: String,
    #[serde(default, alias = "last_updated_time")]
    last_update_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct MarketResponse {
    market: WireMarket,
}

#[derive(Debug, Deserialize)]
struct MarketsResponse {
    markets: Vec<WireMarket>,
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WireMarket {
    ticker: String,
    status: String,
    #[serde(default)]
    event_ticker: Option<String>,
    #[serde(default)]
    open_time: Option<DateTime<Utc>>,
    close_time: DateTime<Utc>,
    #[serde(default)]
    expected_expiration_time: Option<DateTime<Utc>>,
    #[serde(default)]
    latest_expiration_time: Option<DateTime<Utc>>,
    #[serde(default)]
    expiration_time: Option<DateTime<Utc>>,
    #[serde(default)]
    settlement_timer_seconds: Option<i64>,
    #[serde(default)]
    floor_strike: Option<f64>,
    #[serde(default)]
    cap_strike: Option<f64>,
    #[serde(default)]
    strike_type: Option<String>,
    #[serde(default)]
    rules_primary: Option<String>,
    #[serde(default)]
    rules_secondary: Option<String>,
    #[serde(default)]
    price_ranges: Vec<WirePriceRange>,
}

/// Authoritative live contract geometry discovered from Kalshi rather than
/// inferred from a ticker or stale desktop fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredMarketContract {
    pub market_ticker: String,
    pub series_ticker: String,
    pub event_ticker: Option<String>,
    pub market_open_ns: i64,
    pub market_close_ns: i64,
    #[serde(default)]
    pub expected_determination_ns: Option<i64>,
    #[serde(default)]
    pub latest_determination_ns: Option<i64>,
    #[serde(default)]
    pub formal_expiration_ns: Option<i64>,
    #[serde(default)]
    pub settlement_timer_ns: Option<i64>,
    pub target_micros: i64,
    pub final_averaging_window_ns: i64,
    pub final_observation_count: u32,
    pub comparison: dms_math::settlement::SettlementComparison,
    pub rules_primary: Option<String>,
    pub rules_secondary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WirePriceRange {
    start: String,
    end: String,
    step: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountTokenBucket {
    pub refill_rate: u32,
    pub bucket_capacity: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountApiLimits {
    pub usage_tier: String,
    pub read: AccountTokenBucket,
    pub write: AccountTokenBucket,
}

#[derive(Debug, Deserialize)]
struct AccountApiLimitsResponse {
    usage_tier: String,
    read: AccountTokenBucket,
    write: AccountTokenBucket,
}

#[derive(Debug, Deserialize)]
struct EndpointCostsResponse {
    default_cost: u32,
    endpoint_costs: Vec<WireEndpointCost>,
}

#[derive(Debug, Deserialize)]
struct WireEndpointCost {
    method: String,
    path: String,
    cost: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketPositionSnapshot {
    pub ticker: String,
    pub signed_position_micros: i64,
    pub position_cost_micros: i64,
    pub resting_orders_count: Option<u64>,
    pub fees_paid_micros: i64,
    pub realized_pnl_micros: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortfolioFillSnapshot {
    pub trade_id: String,
    pub exchange_order_id: String,
    pub market_ticker: String,
    pub side: Side,
    pub action: String,
    pub yes_price: PriceMicros,
    pub quantity: CountMicros,
    pub fee_micros: i64,
    pub fee_reported: bool,
    pub matched_at_ms: i64,
    pub subaccount: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct PositionsResponse {
    market_positions: Vec<WirePosition>,
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PortfolioFillsResponse {
    fills: Vec<WirePortfolioFill>,
    cursor: String,
}

#[derive(Debug, Deserialize)]
struct WirePortfolioFill {
    trade_id: String,
    order_id: String,
    #[serde(default)]
    ticker: Option<String>,
    #[serde(default)]
    market_ticker: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    action: Option<String>,
    #[serde(default)]
    outcome_side: Option<String>,
    #[serde(default)]
    book_side: Option<String>,
    count_fp: String,
    yes_price_dollars: String,
    #[serde(default)]
    fee_cost: Option<String>,
    created_time: DateTime<Utc>,
    #[serde(default)]
    subaccount_number: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct WirePosition {
    ticker: String,
    position_fp: String,
    market_exposure_dollars: String,
    resting_orders_count: Option<u64>,
    fees_paid_dollars: String,
    realized_pnl_dollars: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountBalanceSnapshot {
    pub available_balance_micros: i64,
    pub portfolio_value_micros: i64,
    pub updated_ts_ms: i64,
}

#[derive(Debug, Deserialize)]
struct BalanceResponse {
    balance: i64,
    portfolio_value: i64,
    updated_ts: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesFeeDescriptor {
    pub series_ticker: String,
    pub fee_type: String,
    pub fee_multiplier: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesFeeChange {
    pub id: String,
    pub series_ticker: String,
    pub fee_type: String,
    pub fee_multiplier: i64,
    pub scheduled_at_ns: i64,
}

#[derive(Debug, Deserialize)]
struct SeriesResponse {
    series: WireSeries,
}

#[derive(Debug, Deserialize)]
struct WireSeries {
    ticker: String,
    fee_type: String,
    fee_multiplier: i64,
}

#[derive(Debug, Deserialize)]
struct SeriesFeeChangesResponse {
    series_fee_change_arr: Vec<WireSeriesFeeChange>,
}

#[derive(Debug, Deserialize)]
struct WireSeriesFeeChange {
    id: String,
    series_ticker: String,
    fee_type: String,
    fee_multiplier: i64,
    scheduled_ts: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartupOrder {
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub ticker: String,
    pub side: Side,
    pub verb: OrderVerb,
    pub price: PriceMicros,
    pub initial: CountMicros,
    pub authoritative: ReconciledOrder,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveBootstrapSnapshot {
    pub market_rules: MarketRules,
    pub fee: SeriesFeeDescriptor,
    pub fee_changes: Vec<SeriesFeeChange>,
    pub api_limits: AccountApiLimits,
    pub endpoint_costs: EndpointCosts,
    pub balance: AccountBalanceSnapshot,
    pub position: MarketPositionSnapshot,
    pub orders: Vec<StartupOrder>,
}

#[derive(Debug, Serialize)]
struct AmendOrderV2 {
    ticker: String,
    side: &'static str,
    price: String,
    count: String,
    client_order_id: String,
    exchange_index: i32,
}

#[derive(Debug, Deserialize)]
struct AmendOrderResponse {
    order_id: String,
    client_order_id: Option<String>,
    remaining_count: Option<String>,
    fill_count: Option<String>,
    ts_ms: i64,
    average_fee_paid: Option<String>,
}

#[derive(Debug, Serialize)]
struct DecreaseOrderV2 {
    reduce_to: String,
    exchange_index: i32,
}

#[derive(Debug, Deserialize)]
struct DecreaseOrderResponse {
    order_id: String,
    client_order_id: Option<String>,
    remaining_count: String,
    ts_ms: i64,
}

pub struct LiveKalshiGateway<C> {
    client: Client,
    base_url: Url,
    allowed_host: String,
    signer: KalshiSigner<C>,
    _lease: FleetWriteLease,
    subaccount: Option<u32>,
    exchange_index: i32,
    self_trade_prevention: SelfTradePrevention,
    known_tickers: BTreeMap<String, String>,
}

impl<C: MillisClock> LiveKalshiGateway<C> {
    #[allow(clippy::too_many_arguments)]
    pub fn activate_after_lease(
        base_url: Url,
        allowed_host: String,
        lease: FleetWriteLease,
        credentials: KalshiCredentials,
        clock: C,
        timeout: Duration,
        subaccount: Option<u32>,
        exchange_index: i32,
        self_trade_prevention: SelfTradePrevention,
    ) -> Result<Self, GatewayError> {
        lease
            .verify_owned()
            .map_err(|error| GatewayError::Authentication(error.to_string()))?;
        if base_url.scheme() != "https" || base_url.host_str() != Some(allowed_host.as_str()) {
            return Err(GatewayError::Authentication(
                "Kalshi base URL must be HTTPS on the operator-approved host".to_owned(),
            ));
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
        Ok(Self {
            client,
            base_url,
            allowed_host,
            signer: KalshiSigner { credentials, clock },
            _lease: lease,
            subaccount: Some(subaccount.unwrap_or(0)),
            exchange_index,
            self_trade_prevention,
            known_tickers: BTreeMap::new(),
        })
    }

    pub fn bootstrap_snapshot(
        &self,
        market_ticker: &str,
        series_ticker: &str,
    ) -> Result<LiveBootstrapSnapshot, GatewayError> {
        let market_rules = self.resolve_market_rules(market_ticker)?;
        let fee = self.resolve_series_fee(series_ticker)?;
        let fee_changes = self.resolve_series_fee_changes(series_ticker)?;
        let api_limits = self.resolve_api_limits()?;
        let endpoint_costs = self.resolve_endpoint_costs()?;
        let balance = self.resolve_balance()?;
        let position = self.resolve_position(market_ticker)?;
        let orders = self
            .list_ticker_orders(market_ticker)?
            .iter()
            .map(normalize_startup_order)
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter(|order| order.authoritative.status == ReconciledStatus::Open)
            .collect();
        Ok(LiveBootstrapSnapshot {
            market_rules,
            fee,
            fee_changes,
            api_limits,
            endpoint_costs,
            balance,
            position,
            orders,
        })
    }

    /// Discover the presently tradable market in a rolling series and bind its
    /// settlement geometry from the exchange response. The query filter is
    /// named `open`, while the returned lifecycle state is `active`.
    pub fn discover_active_market(
        &self,
        series_ticker: &str,
    ) -> Result<DiscoveredMarketContract, GatewayError> {
        if series_ticker.trim().is_empty() {
            return Err(GatewayError::Schema(
                "series ticker is empty during market discovery".to_owned(),
            ));
        }
        let path = "/trade-api/v2/markets";
        let response = send_with_rate_limit_backoff(self.request(Method::GET, path)?.query(&[
            ("series_ticker", series_ticker),
            ("status", "open"),
            ("limit", "1000"),
        ]))?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: MarketsResponse = decode_response(response)?;
        if body
            .cursor
            .as_deref()
            .is_some_and(|cursor| !cursor.is_empty())
        {
            return Err(GatewayError::Schema(
                "active-market discovery unexpectedly paginated".to_owned(),
            ));
        }
        let now = DateTime::<Utc>::from_timestamp_millis(self.signer.clock.now_ms()?)
            .ok_or_else(|| GatewayError::Schema("current time is outside date range".to_owned()))?;
        let market = body
            .markets
            .into_iter()
            .filter(|market| {
                market.status == "active"
                    && market.open_time.is_some_and(|open| open <= now)
                    && now < market.close_time
                    && market_threshold(market).is_some()
            })
            .max_by_key(|market| market.open_time)
            .ok_or_else(|| {
                GatewayError::Schema(format!(
                    "no active, fully bound market exists for series {series_ticker}"
                ))
            })?;
        discovered_contract(market, series_ticker)
    }

    pub fn current_position(
        &self,
        market_ticker: &str,
    ) -> Result<MarketPositionSnapshot, GatewayError> {
        self.resolve_position(market_ticker)
    }

    pub fn current_fills(
        &self,
        market_ticker: &str,
    ) -> Result<Vec<PortfolioFillSnapshot>, GatewayError> {
        let mut cursor: Option<String> = None;
        let mut fills = Vec::new();
        loop {
            let mut query = vec![
                ("ticker".to_owned(), market_ticker.to_owned()),
                ("limit".to_owned(), "1000".to_owned()),
            ];
            if let Some(value) = cursor.as_deref() {
                query.push(("cursor".to_owned(), value.to_owned()));
            }
            if let Some(subaccount) = self.subaccount {
                query.push(("subaccount".to_owned(), subaccount.to_string()));
            }
            let response = send_with_rate_limit_backoff(
                self.request(Method::GET, "/trade-api/v2/portfolio/fills")?
                    .query(&query),
            )?;
            if !response.status().is_success() {
                return Err(error_from_response(response));
            }
            let body: PortfolioFillsResponse = decode_response(response)?;
            fills.extend(
                body.fills
                    .into_iter()
                    .map(|fill| normalize_portfolio_fill(fill, market_ticker))
                    .collect::<Result<Vec<_>, _>>()?,
            );
            cursor = (!body.cursor.is_empty()).then_some(body.cursor);
            if cursor.is_none() {
                break;
            }
            if fills.len() > 100_000 {
                return Err(GatewayError::Schema(
                    "fill reconciliation exceeded its bounded page limit".to_owned(),
                ));
            }
        }
        fills.sort_by_key(|fill| fill.matched_at_ms);
        Ok(fills)
    }

    fn resolve_market_rules(&self, ticker: &str) -> Result<MarketRules, GatewayError> {
        let path = format!("/trade-api/v2/markets/{ticker}");
        let response = send_with_rate_limit_backoff(self.request(Method::GET, &path)?)?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: MarketResponse = decode_response(response)?;
        if body.market.ticker != ticker || body.market.status != "active" {
            return Err(GatewayError::Schema(
                "selected market is not the requested active market".to_owned(),
            ));
        }
        let price_ranges = body
            .market
            .price_ranges
            .iter()
            .map(|range| {
                Ok(PriceRange {
                    minimum: PriceMicros::new(
                        parse_decimal_micros(&range.start)
                            .map_err(|error| GatewayError::Schema(error.to_string()))?,
                    )
                    .map_err(|error| GatewayError::Schema(error.to_string()))?,
                    maximum: PriceMicros::new(
                        parse_decimal_micros(&range.end)
                            .map_err(|error| GatewayError::Schema(error.to_string()))?,
                    )
                    .map_err(|error| GatewayError::Schema(error.to_string()))?,
                    tick_micros: parse_decimal_micros(&range.step)
                        .map_err(|error| GatewayError::Schema(error.to_string()))?,
                })
            })
            .collect::<Result<Vec<_>, GatewayError>>()?;
        if price_ranges.is_empty() || price_ranges.iter().any(|range| range.tick_micros <= 0) {
            return Err(GatewayError::Schema(
                "market price_ranges are absent or invalid".to_owned(),
            ));
        }
        let rules_json = serde_json::to_vec(&body.market)
            .map_err(|error| GatewayError::Schema(error.to_string()))?;
        let market_close_ns = body
            .market
            .close_time
            .timestamp_nanos_opt()
            .ok_or_else(|| {
                GatewayError::Schema("market close is outside nanosecond range".to_owned())
            })?;
        Ok(MarketRules {
            ticker: ticker.to_owned(),
            market_close_ns,
            minimum_quantity: CountMicros::new(KALSHI_CONTRACT_GRANULARITY_MICROS)
                .expect("Kalshi count granularity is positive"),
            quantity_increment: CountMicros::new(KALSHI_CONTRACT_GRANULARITY_MICROS)
                .expect("Kalshi count granularity is positive"),
            price_ranges,
            rules_manifest_id: format!("kalshi-market-{:x}", Sha256::digest(rules_json)),
        })
    }

    fn resolve_series_fee(&self, series_ticker: &str) -> Result<SeriesFeeDescriptor, GatewayError> {
        let path = format!("/trade-api/v2/series/{series_ticker}");
        let response = send_with_rate_limit_backoff(self.request(Method::GET, &path)?)?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: SeriesResponse = decode_response(response)?;
        if body.series.ticker != series_ticker
            || body.series.fee_type.trim().is_empty()
            || body.series.fee_multiplier < 0
        {
            return Err(GatewayError::Schema(
                "series fee descriptor is incomplete".to_owned(),
            ));
        }
        Ok(SeriesFeeDescriptor {
            series_ticker: body.series.ticker,
            fee_type: body.series.fee_type,
            fee_multiplier: body.series.fee_multiplier,
        })
    }

    fn resolve_series_fee_changes(
        &self,
        series_ticker: &str,
    ) -> Result<Vec<SeriesFeeChange>, GatewayError> {
        let path = "/trade-api/v2/series/fee_changes";
        let response = send_with_rate_limit_backoff(self.request(Method::GET, path)?.query(&[
            ("series_ticker", series_ticker),
            ("show_historical", "true"),
        ]))?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: SeriesFeeChangesResponse = decode_response(response)?;
        body.series_fee_change_arr
            .into_iter()
            .map(|change| {
                if change.id.trim().is_empty()
                    || change.series_ticker != series_ticker
                    || change.fee_type.trim().is_empty()
                    || change.fee_multiplier < 0
                {
                    return Err(GatewayError::Schema(
                        "series fee change is incomplete or belongs to another series".to_owned(),
                    ));
                }
                let scheduled_at_ns =
                    change.scheduled_ts.timestamp_nanos_opt().ok_or_else(|| {
                        GatewayError::Schema(
                            "series fee change timestamp is outside nanosecond range".to_owned(),
                        )
                    })?;
                Ok(SeriesFeeChange {
                    id: change.id,
                    series_ticker: change.series_ticker,
                    fee_type: change.fee_type,
                    fee_multiplier: change.fee_multiplier,
                    scheduled_at_ns,
                })
            })
            .collect()
    }

    fn resolve_api_limits(&self) -> Result<AccountApiLimits, GatewayError> {
        let path = "/trade-api/v2/account/limits";
        let response = send_with_rate_limit_backoff(self.request(Method::GET, path)?)?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: AccountApiLimitsResponse = decode_response(response)?;
        if body.usage_tier.trim().is_empty()
            || body.read.refill_rate == 0
            || body.read.bucket_capacity == 0
            || body.write.refill_rate == 0
            || body.write.bucket_capacity == 0
        {
            return Err(GatewayError::Schema(
                "account token budgets are incomplete".to_owned(),
            ));
        }
        Ok(AccountApiLimits {
            usage_tier: body.usage_tier,
            read: body.read,
            write: body.write,
        })
    }

    fn resolve_endpoint_costs(&self) -> Result<EndpointCosts, GatewayError> {
        let path = "/trade-api/v2/account/endpoint_costs";
        let response = send_with_rate_limit_backoff(self.request(Method::GET, path)?)?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: EndpointCostsResponse = decode_response(response)?;
        endpoint_costs_from_response(&body)
    }

    fn resolve_balance(&self) -> Result<AccountBalanceSnapshot, GatewayError> {
        let path = "/trade-api/v2/portfolio/balance";
        let mut request = self.request(Method::GET, path)?;
        if let Some(subaccount) = self.subaccount {
            request = request.query(&[("subaccount", subaccount)]);
        }
        let response = send_with_rate_limit_backoff(request)?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: BalanceResponse = decode_response(response)?;
        Ok(AccountBalanceSnapshot {
            available_balance_micros: cents_to_micros(body.balance)?,
            portfolio_value_micros: cents_to_micros(body.portfolio_value)?,
            updated_ts_ms: body.updated_ts,
        })
    }

    fn resolve_position(&self, ticker: &str) -> Result<MarketPositionSnapshot, GatewayError> {
        let path = "/trade-api/v2/portfolio/positions";
        let mut query = vec![
            ("ticker".to_owned(), ticker.to_owned()),
            ("limit".to_owned(), "1000".to_owned()),
        ];
        if let Some(subaccount) = self.subaccount {
            query.push(("subaccount".to_owned(), subaccount.to_string()));
        }
        let response =
            send_with_rate_limit_backoff(self.request(Method::GET, path)?.query(&query))?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: PositionsResponse = decode_response(response)?;
        if body
            .cursor
            .as_deref()
            .is_some_and(|cursor| !cursor.is_empty())
            || body.market_positions.len() > 1
        {
            return Err(GatewayError::Schema(
                "position reconciliation returned an ambiguous page".to_owned(),
            ));
        }
        let Some(position) = body.market_positions.first() else {
            return Ok(MarketPositionSnapshot {
                ticker: ticker.to_owned(),
                signed_position_micros: 0,
                position_cost_micros: 0,
                resting_orders_count: None,
                fees_paid_micros: 0,
                realized_pnl_micros: 0,
            });
        };
        if position.ticker != ticker {
            return Err(GatewayError::Schema(
                "position ticker does not match selected market".to_owned(),
            ));
        }
        Ok(MarketPositionSnapshot {
            ticker: ticker.to_owned(),
            signed_position_micros: parse_signed_micros(&position.position_fp)?,
            position_cost_micros: parse_signed_micros(&position.market_exposure_dollars)?,
            resting_orders_count: position.resting_orders_count,
            fees_paid_micros: parse_signed_micros(&position.fees_paid_dollars)?,
            realized_pnl_micros: parse_signed_micros(&position.realized_pnl_dollars)?,
        })
    }

    fn request(&self, method: Method, path: &str) -> Result<RequestBuilder, GatewayError> {
        let url = self
            .base_url
            .join(path)
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
        if url.scheme() != "https" || url.host_str() != Some(self.allowed_host.as_str()) {
            return Err(GatewayError::Authentication(
                "request escaped the approved Kalshi origin".to_owned(),
            ));
        }
        let signed = self.signer.sign(&method, path)?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "KALSHI-ACCESS-KEY",
            HeaderValue::from_str(&signed.key_id)
                .map_err(|error| GatewayError::Authentication(error.to_string()))?,
        );
        headers.insert(
            "KALSHI-ACCESS-TIMESTAMP",
            HeaderValue::from_str(&signed.timestamp)
                .map_err(|error| GatewayError::Authentication(error.to_string()))?,
        );
        headers.insert(
            "KALSHI-ACCESS-SIGNATURE",
            HeaderValue::from_str(&signed.signature)
                .map_err(|error| GatewayError::Authentication(error.to_string()))?,
        );
        Ok(self.client.request(method, url).headers(headers))
    }

    fn read_order(&self, exchange_order_id: &str) -> Result<ReconciledOrder, GatewayError> {
        let path = format!("/trade-api/v2/portfolio/orders/{exchange_order_id}");
        let mut request = self.request(Method::GET, &path)?;
        if let Some(subaccount) = self.subaccount {
            request = request.query(&[("subaccount", subaccount)]);
        }
        let response = send_with_rate_limit_backoff(request)?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: OrderResponse = decode_response(response)?;
        reconcile_wire_order(&body.order)
    }

    fn list_ticker_orders(&self, ticker: &str) -> Result<Vec<WireOrder>, GatewayError> {
        let mut cursor: Option<String> = None;
        let mut orders = Vec::new();
        loop {
            let mut query = vec![
                ("ticker".to_owned(), ticker.to_owned()),
                ("limit".to_owned(), "1000".to_owned()),
            ];
            if let Some(value) = cursor.as_deref() {
                query.push(("cursor".to_owned(), value.to_owned()));
            }
            if let Some(subaccount) = self.subaccount {
                query.push(("subaccount".to_owned(), subaccount.to_string()));
            }
            let response =
                send_with_rate_limit_backoff(self.request(Method::GET, LIST_PATH)?.query(&query))?;
            if !response.status().is_success() {
                return Err(error_from_response(response));
            }
            let body: OrdersResponse = decode_response(response)?;
            orders.extend(body.orders);
            cursor = body.cursor.filter(|value| !value.is_empty());
            if cursor.is_none() {
                break;
            }
            if orders.len() > 100_000 {
                return Err(GatewayError::Schema(
                    "order reconciliation exceeded its bounded page limit".to_owned(),
                ));
            }
        }
        Ok(orders)
    }
}

fn endpoint_costs_from_response(
    body: &EndpointCostsResponse,
) -> Result<EndpointCosts, GatewayError> {
    if body.default_cost == 0
        || body
            .endpoint_costs
            .iter()
            .any(|endpoint| endpoint.cost == 0)
    {
        return Err(GatewayError::Schema(
            "endpoint-cost metadata contains a zero write cost".to_owned(),
        ));
    }
    let cost = |method: &str, path: &str| {
        body.endpoint_costs
            .iter()
            .find(|endpoint| endpoint.method == method && endpoint.path == path)
            .map_or(body.default_cost, |endpoint| endpoint.cost)
    };
    Ok(EndpointCosts {
        create: cost("POST", "/trade-api/v2/portfolio/events/orders"),
        amend: cost(
            "POST",
            "/trade-api/v2/portfolio/events/orders/:order_id/amend",
        ),
        decrease: cost(
            "POST",
            "/trade-api/v2/portfolio/events/orders/:order_id/decrease",
        ),
        cancel: cost("DELETE", "/trade-api/v2/portfolio/events/orders/:order_id"),
    })
}

fn send_with_rate_limit_backoff(request: RequestBuilder) -> Result<Response, GatewayError> {
    for delay in RATE_LIMIT_RETRY_DELAYS {
        let attempt = request.try_clone().ok_or_else(|| {
            GatewayError::Transport("Kalshi request body cannot be retried safely".to_owned())
        })?;
        let response = attempt
            .send()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
        if response.status().as_u16() != 429 {
            return Ok(response);
        }
        std::thread::sleep(delay);
    }
    request
        .send()
        .map_err(|error| GatewayError::Transport(error.to_string()))
}

impl<C: MillisClock> OrderGateway for LiveKalshiGateway<C> {
    fn create(&mut self, intent: &OrderIntent) -> Result<GatewayCreateOutcome, GatewayError> {
        let request = build_create_request(
            intent,
            self.subaccount,
            self.exchange_index,
            self.self_trade_prevention,
        )?;
        self.known_tickers
            .insert(intent.client_order_id.clone(), intent.ticker.clone());
        let response = send_with_rate_limit_backoff(
            self.request(Method::POST, CREATE_PATH)?
                .header(CONTENT_TYPE, "application/json")
                .json(&request),
        );
        let response = match response {
            Ok(value) => value,
            Err(error) => {
                return Ok(GatewayCreateOutcome::Ambiguous {
                    reason: format!("create transport: {error}"),
                });
            }
        };
        let status = response.status();
        if status.as_u16() == 201 {
            let parsed = (|| -> Result<GatewayCreateOutcome, GatewayError> {
                let body: CreateOrderResponse = decode_response(response)?;
                if body
                    .client_order_id
                    .as_deref()
                    .is_some_and(|client_id| client_id != intent.client_order_id)
                {
                    return Err(GatewayError::Schema(
                        "create response client_order_id mismatch".to_owned(),
                    ));
                }
                if body.ts_ms < 0 {
                    return Err(GatewayError::Schema(
                        "create response timestamp is negative".to_owned(),
                    ));
                }
                let remaining = parse_count(&body.remaining_count)?;
                // `fill_count` is a cumulative order snapshot, not an exchange
                // fill with a stable trade id. Publish it with the matching-engine
                // clock so the durable ledger sees it immediately and later
                // private fills contribute fees/identity without double counting.
                let reported_filled = parse_count(&body.fill_count)?;
                let _reported_fee = body
                    .average_fee_paid
                    .as_deref()
                    .map(|average| total_from_per_contract(average, reported_filled))
                    .transpose()?;
                Ok(GatewayCreateOutcome::Accepted {
                    exchange_order_id: body.order_id,
                    remaining,
                    cumulative_fill: Some(GatewayCumulativeFill {
                        filled: reported_filled,
                        observed_at: matching_engine_timestamp(body.ts_ms)?,
                    }),
                    immediate_fill: None,
                })
            })();
            return Ok(
                parsed.unwrap_or_else(|error| GatewayCreateOutcome::Ambiguous {
                    reason: format!("create accepted but response could not be proven: {error}"),
                }),
            );
        }
        if status.as_u16() == 409 || status.is_server_error() {
            return Ok(GatewayCreateOutcome::Ambiguous {
                reason: bounded_error_text(response),
            });
        }
        Ok(GatewayCreateOutcome::Rejected {
            reason: bounded_error_text(response),
        })
    }

    fn get_by_client_order_id(
        &mut self,
        client_order_id: &str,
    ) -> Result<ClientOrderLookup, GatewayError> {
        let Some(ticker) = self.known_tickers.get(client_order_id) else {
            return Ok(ClientOrderLookup::Indeterminate(
                "ticker ownership is not present in this gateway instance".to_owned(),
            ));
        };
        let matches = self
            .list_ticker_orders(ticker)?
            .into_iter()
            .filter(|order| order.client_order_id.as_deref() == Some(client_order_id))
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [] => Ok(ClientOrderLookup::Indeterminate(
                "no current order matched; historical/private-event reconciliation is required"
                    .to_owned(),
            )),
            [order] => Ok(ClientOrderLookup::Found(reconcile_wire_order(order)?)),
            _ => Err(GatewayError::Schema(
                "multiple orders share one client_order_id".to_owned(),
            )),
        }
    }

    fn get_by_exchange_order_id(
        &mut self,
        exchange_order_id: &str,
    ) -> Result<ReconciledOrder, GatewayError> {
        self.read_order(exchange_order_id)
    }

    fn amend(
        &mut self,
        order: &DurableOrder,
        request: &AmendRequest,
    ) -> Result<GatewayAmendOutcome, GatewayError> {
        let exchange_order_id = order
            .exchange_order_id
            .as_deref()
            .ok_or_else(|| GatewayError::Schema("exchange order ID is unknown".to_owned()))?;
        let mut amended_intent = order.intent.clone();
        amended_intent.limit_price = request.new_price;
        amended_intent.quantity = request.new_total_quantity;
        let (side, yes_price) = yes_book_expression(&amended_intent)?;
        let body = AmendOrderV2 {
            ticker: order.intent.ticker.clone(),
            side,
            price: format_fixed(yes_price.raw(), 4),
            count: format_fixed(request.new_total_quantity.raw(), 2),
            client_order_id: order.intent.client_order_id.clone(),
            exchange_index: self.exchange_index,
        };
        let path = format!("{CREATE_PATH}/{exchange_order_id}/amend");
        let mut request_builder = self.request(Method::POST, &path)?;
        if let Some(subaccount) = self.subaccount {
            request_builder = request_builder.query(&[("subaccount", subaccount)]);
        }
        let response = send_with_rate_limit_backoff(
            request_builder
                .header(CONTENT_TYPE, "application/json")
                .json(&body),
        )
        .map_err(|error| GatewayError::Transport(error.to_string()))?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let response: AmendOrderResponse = decode_response(response)?;
        if response.order_id != exchange_order_id || response.ts_ms < 0 {
            return Err(GatewayError::Schema(
                "amend response ownership or timestamp mismatch".to_owned(),
            ));
        }
        if response
            .client_order_id
            .as_deref()
            .is_some_and(|client_id| client_id != order.intent.client_order_id)
        {
            return Err(GatewayError::Schema(
                "amend response client_order_id mismatch".to_owned(),
            ));
        }
        let response_remaining = response
            .remaining_count
            .as_deref()
            .map(parse_count)
            .transpose()?;
        let response_filled = response
            .fill_count
            .as_deref()
            .map(parse_count)
            .transpose()?;
        let _reported_fee = response
            .average_fee_paid
            .as_deref()
            .zip(response_filled)
            .map(|(average, filled)| total_from_per_contract(average, filled))
            .transpose()?;
        let response_observed_at = matching_engine_timestamp(response.ts_ms)?;
        let locally_expected_remaining = CountMicros::new(
            request
                .new_total_quantity
                .raw()
                .checked_sub(order.filled_quantity.raw())
                .ok_or_else(|| GatewayError::Schema("amend remaining underflow".to_owned()))?,
        )
        .map_err(|error| GatewayError::Schema(error.to_string()))?;
        // V2 reports the actual resting quantity after the amend. When the
        // optional field is absent (for example a price-only amend with no
        // fill), the requested total minus already-known fills is exact.
        let remaining = response_remaining.unwrap_or(locally_expected_remaining);
        if remaining > request.new_total_quantity {
            return Err(GatewayError::Schema(
                "amend response remaining_count exceeds requested total".to_owned(),
            ));
        }
        let cumulative_filled = CountMicros::new(
            request
                .new_total_quantity
                .raw()
                .checked_sub(remaining.raw())
                .ok_or_else(|| GatewayError::Schema("amend fill underflow".to_owned()))?,
        )
        .map_err(|error| GatewayError::Schema(error.to_string()))?;
        let newly_visible_fills = cumulative_filled
            .raw()
            .saturating_sub(order.filled_quantity.raw());
        if response_filled.is_some_and(|filled| filled.raw() > newly_visible_fills) {
            return Err(GatewayError::Schema(
                "amend fill_count exceeds the cumulative fill implied by remaining_count"
                    .to_owned(),
            ));
        }
        let authoritative = self
            .read_order(exchange_order_id)
            .ok()
            .filter(|readback| readback.observed_at >= response_observed_at);
        Ok(GatewayAmendOutcome {
            mutation_at: response_observed_at,
            remaining,
            authoritative,
            cumulative_fill: Some(GatewayCumulativeFill {
                filled: cumulative_filled,
                observed_at: response_observed_at,
            }),
            immediate_fill: None,
        })
    }

    fn decrease(
        &mut self,
        exchange_order_id: &str,
        reduce_to: CountMicros,
    ) -> Result<GatewayDecreaseOutcome, GatewayError> {
        let path = format!("{CREATE_PATH}/{exchange_order_id}/decrease");
        let body = DecreaseOrderV2 {
            reduce_to: format_fixed(reduce_to.raw(), 2),
            exchange_index: self.exchange_index,
        };
        let mut request = self.request(Method::POST, &path)?;
        if let Some(subaccount) = self.subaccount {
            request = request.query(&[("subaccount", subaccount)]);
        }
        let response = send_with_rate_limit_backoff(
            request.header(CONTENT_TYPE, "application/json").json(&body),
        )
        .map_err(|error| GatewayError::Transport(error.to_string()))?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let response: DecreaseOrderResponse = decode_response(response)?;
        if response.order_id != exchange_order_id
            || response.ts_ms < 0
            || response
                .client_order_id
                .as_deref()
                .is_some_and(str::is_empty)
        {
            return Err(GatewayError::Schema(
                "decrease response ownership or timestamp mismatch".to_owned(),
            ));
        }
        let remaining = parse_count(&response.remaining_count)?;
        let mutation_at = matching_engine_timestamp(response.ts_ms)?;
        let authoritative = self
            .read_order(exchange_order_id)
            .ok()
            .filter(|readback| readback.observed_at >= mutation_at);
        if authoritative
            .as_ref()
            .is_some_and(|readback| readback.remaining != remaining)
        {
            return Err(GatewayError::Schema(
                "decrease response and current authoritative readback disagree".to_owned(),
            ));
        }
        Ok(GatewayDecreaseOutcome {
            mutation_at,
            remaining,
            authoritative,
        })
    }

    fn cancel(&mut self, exchange_order_id: &str) -> Result<GatewayCancelOutcome, GatewayError> {
        let path = format!("{CREATE_PATH}/{exchange_order_id}");
        let mut request = self.request(Method::DELETE, &path)?;
        if let Some(subaccount) = self.subaccount {
            request = request.query(&[("subaccount", subaccount)]);
        }
        let response = send_with_rate_limit_backoff(request)
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let cancellation: ValueCancelResponse = decode_response(response)?;
        if cancellation.order_id != exchange_order_id {
            return Err(GatewayError::Schema(
                "cancel response order_id mismatch".to_owned(),
            ));
        }
        if cancellation.ts_ms < 0 {
            return Err(GatewayError::Schema(
                "cancel response timestamp is negative".to_owned(),
            ));
        }
        if cancellation
            .client_order_id
            .as_deref()
            .is_some_and(str::is_empty)
        {
            return Err(GatewayError::Schema(
                "cancel response client_order_id is empty".to_owned(),
            ));
        }
        parse_count(&cancellation.reduced_by)?;
        let mutation_at = matching_engine_timestamp(cancellation.ts_ms)?;
        let authoritative = self
            .read_order(exchange_order_id)
            .ok()
            .filter(|readback| readback.observed_at >= mutation_at);
        Ok(GatewayCancelOutcome {
            mutation_at,
            authoritative,
        })
    }
}

#[derive(Debug, Deserialize)]
struct ValueCancelResponse {
    order_id: String,
    reduced_by: String,
    ts_ms: i64,
    client_order_id: Option<String>,
}

fn build_create_request(
    intent: &OrderIntent,
    subaccount: Option<u32>,
    exchange_index: i32,
    prevention: SelfTradePrevention,
) -> Result<CreateOrderV2, GatewayError> {
    let (side, yes_price) = yes_book_expression(intent)?;
    Ok(CreateOrderV2 {
        ticker: intent.ticker.clone(),
        client_order_id: intent.client_order_id.clone(),
        side,
        count: format_fixed(intent.quantity.raw(), 2),
        price: format_fixed(yes_price.raw(), 4),
        time_in_force: match intent.time_in_force {
            TimeInForce::ImmediateOrCancel => "immediate_or_cancel",
            TimeInForce::FillOrKill => "fill_or_kill",
            TimeInForce::GoodTillCancelled => "good_till_canceled",
        },
        self_trade_prevention_type: match prevention {
            SelfTradePrevention::TakerAtCross => "taker_at_cross",
            SelfTradePrevention::Maker => "maker",
        },
        post_only: intent.post_only,
        cancel_order_on_pause: intent.cancel_on_pause,
        reduce_only: intent.reduce_only,
        subaccount,
        exchange_index,
    })
}

fn yes_book_expression(intent: &OrderIntent) -> Result<(&'static str, PriceMicros), GatewayError> {
    match (intent.side, intent.verb) {
        (Side::Yes, OrderVerb::Buy) => Ok(("bid", intent.limit_price)),
        (Side::Yes, OrderVerb::Sell) => Ok(("ask", intent.limit_price)),
        (Side::No, OrderVerb::Buy) => Ok((
            "ask",
            intent
                .limit_price
                .complement()
                .map_err(|error| GatewayError::Schema(error.to_string()))?,
        )),
        (Side::No, OrderVerb::Sell) => Ok((
            "bid",
            intent
                .limit_price
                .complement()
                .map_err(|error| GatewayError::Schema(error.to_string()))?,
        )),
    }
}

fn format_fixed(value: i64, minimum_decimals: usize) -> String {
    let whole = value / MICROS_PER_DOLLAR;
    let fraction = value.rem_euclid(MICROS_PER_DOLLAR);
    let mut fractional = format!("{fraction:06}");
    while fractional.len() > minimum_decimals && fractional.ends_with('0') {
        fractional.pop();
    }
    format!("{whole}.{fractional}")
}

fn parse_count(value: &str) -> Result<CountMicros, GatewayError> {
    let micros =
        parse_decimal_micros(value).map_err(|error| GatewayError::Schema(error.to_string()))?;
    CountMicros::new(micros).map_err(|error| GatewayError::Schema(error.to_string()))
}

fn matching_engine_timestamp(ts_ms: i64) -> Result<TimestampNs, GatewayError> {
    let nanos = ts_ms
        .checked_mul(1_000_000)
        .ok_or_else(|| GatewayError::Schema("matching-engine timestamp overflow".to_owned()))?;
    TimestampNs::new(nanos).map_err(|error| GatewayError::Schema(error.to_string()))
}

fn parse_signed_micros(value: &str) -> Result<i64, GatewayError> {
    let value = value.trim();
    if let Some(unsigned) = value.strip_prefix('-') {
        return parse_decimal_micros(unsigned)
            .map(i64::saturating_neg)
            .map_err(|error| GatewayError::Schema(error.to_string()));
    }
    parse_decimal_micros(value).map_err(|error| GatewayError::Schema(error.to_string()))
}

fn cents_to_micros(cents: i64) -> Result<i64, GatewayError> {
    cents
        .checked_mul(10_000)
        .ok_or_else(|| GatewayError::Schema("cent balance overflow".to_owned()))
}

fn normalize_portfolio_fill(
    fill: WirePortfolioFill,
    expected_ticker: &str,
) -> Result<PortfolioFillSnapshot, GatewayError> {
    let action = fill
        .action
        .as_deref()
        .filter(|action| matches!(*action, "buy" | "sell"))
        .map(str::to_owned)
        .ok_or_else(|| GatewayError::Schema("portfolio fill action is invalid".to_owned()))?;
    let side = portfolio_fill_direction(&fill, &action)?;
    let market_ticker = fill
        .market_ticker
        .or(fill.ticker)
        .filter(|ticker| !ticker.is_empty())
        .ok_or_else(|| GatewayError::Schema("portfolio fill ticker is missing".to_owned()))?;
    if market_ticker != expected_ticker || fill.trade_id.is_empty() || fill.order_id.is_empty() {
        return Err(GatewayError::Schema(
            "portfolio fill identity does not match the selected market".to_owned(),
        ));
    }
    let fee_micros = fill
        .fee_cost
        .as_deref()
        .map(parse_signed_micros)
        .transpose()?
        .unwrap_or_default();
    if fee_micros < 0 {
        return Err(GatewayError::Schema(
            "portfolio fill fee is negative".to_owned(),
        ));
    }
    let matched_at_ms = fill.created_time.timestamp_millis();
    if matched_at_ms < 0 {
        return Err(GatewayError::Schema(
            "portfolio fill timestamp is negative".to_owned(),
        ));
    }
    Ok(PortfolioFillSnapshot {
        trade_id: fill.trade_id,
        exchange_order_id: fill.order_id,
        market_ticker,
        side,
        action,
        yes_price: PriceMicros::new(
            parse_decimal_micros(&fill.yes_price_dollars)
                .map_err(|error| GatewayError::Schema(error.to_string()))?,
        )
        .map_err(|error| GatewayError::Schema(error.to_string()))?,
        quantity: parse_count(&fill.count_fp)?,
        fee_micros,
        fee_reported: fill.fee_cost.is_some(),
        matched_at_ms,
        subaccount: fill.subaccount_number,
    })
}

fn portfolio_fill_direction(fill: &WirePortfolioFill, action: &str) -> Result<Side, GatewayError> {
    let outcome = match fill.outcome_side.as_deref() {
        Some("yes") => Some(Side::Yes),
        Some("no") => Some(Side::No),
        Some(other) => {
            return Err(GatewayError::Schema(format!(
                "unknown portfolio fill outcome_side {other}"
            )));
        }
        None => None,
    };
    let book = match fill.book_side.as_deref() {
        Some("bid") => Some(Side::Yes),
        Some("ask") => Some(Side::No),
        Some(other) => {
            return Err(GatewayError::Schema(format!(
                "unknown portfolio fill book_side {other}"
            )));
        }
        None => None,
    };
    let canonical = match (outcome, book) {
        (Some(outcome), Some(book)) if outcome == book => Some(outcome),
        (Some(_), Some(_)) => {
            return Err(GatewayError::Schema(
                "portfolio fill outcome_side and book_side disagree".to_owned(),
            ));
        }
        (Some(direction), None) | (None, Some(direction)) => Some(direction),
        (None, None) => None,
    };
    let legacy = match (fill.side.as_deref(), action) {
        (Some("yes"), "buy") | (Some("no"), "sell") => Some(Side::Yes),
        (Some("no"), "buy") | (Some("yes"), "sell") => Some(Side::No),
        (None, _) => None,
        (Some(other), _) => {
            return Err(GatewayError::Schema(format!(
                "unknown portfolio fill side {other}"
            )));
        }
    };
    match (canonical, legacy) {
        (Some(canonical), Some(legacy)) if canonical != legacy => Err(GatewayError::Schema(
            "portfolio fill canonical and legacy directions disagree".to_owned(),
        )),
        (Some(direction), _) | (_, Some(direction)) => Ok(direction),
        (None, None) => Err(GatewayError::Schema(
            "portfolio fill direction is missing".to_owned(),
        )),
    }
}

fn discovered_contract(
    market: WireMarket,
    series_ticker: &str,
) -> Result<DiscoveredMarketContract, GatewayError> {
    let open = market
        .open_time
        .ok_or_else(|| GatewayError::Schema("active market omitted its open_time".to_owned()))?;
    let market_open_ns = open.timestamp_nanos_opt().ok_or_else(|| {
        GatewayError::Schema("market open is outside nanosecond range".to_owned())
    })?;
    let market_close_ns = market.close_time.timestamp_nanos_opt().ok_or_else(|| {
        GatewayError::Schema("market close is outside nanosecond range".to_owned())
    })?;
    if market_close_ns <= market_open_ns {
        return Err(GatewayError::Schema(
            "active market close does not postdate open".to_owned(),
        ));
    }
    if series_ticker == "KXBTC15M"
        && market_close_ns.saturating_sub(market_open_ns) != BTC_FIFTEEN_MINUTE_CONTRACT_NS
    {
        return Err(GatewayError::Schema(
            "KXBTC15M market does not span exactly fifteen minutes".to_owned(),
        ));
    }
    let (strike, comparison) = market_threshold(&market).ok_or_else(|| {
        GatewayError::Schema(
            "active market omitted the strike required by its supported strike_type".to_owned(),
        )
    })?;
    let scaled = strike * 1_000_000.0;
    if !scaled.is_finite() || scaled <= 0.0 || scaled > i64::MAX as f64 {
        return Err(GatewayError::Schema(
            "active market strike is not a positive fixed-point value".to_owned(),
        ));
    }
    let expected_determination_ns = market
        .expected_expiration_time
        .and_then(|value| value.timestamp_nanos_opt());
    let latest_determination_ns = market
        .latest_expiration_time
        .and_then(|value| value.timestamp_nanos_opt());
    let formal_expiration_ns = market
        .expiration_time
        .and_then(|value| value.timestamp_nanos_opt());
    let settlement_timer_ns = market
        .settlement_timer_seconds
        .and_then(|seconds| seconds.checked_mul(1_000_000_000));
    Ok(DiscoveredMarketContract {
        market_ticker: market.ticker,
        series_ticker: series_ticker.to_owned(),
        event_ticker: market.event_ticker,
        market_open_ns,
        market_close_ns,
        expected_determination_ns,
        latest_determination_ns,
        formal_expiration_ns,
        settlement_timer_ns,
        target_micros: scaled.round() as i64,
        final_averaging_window_ns: 60_000_000_000,
        final_observation_count: 60,
        comparison,
        rules_primary: market.rules_primary,
        rules_secondary: market.rules_secondary,
    })
}

fn market_threshold(
    market: &WireMarket,
) -> Option<(f64, dms_math::settlement::SettlementComparison)> {
    use dms_math::settlement::SettlementComparison;

    match market.strike_type.as_deref()? {
        "greater_or_equal" => market
            .floor_strike
            .map(|strike| (strike, SettlementComparison::GreaterOrEqual)),
        "greater" => market
            .floor_strike
            .map(|strike| (strike, SettlementComparison::Greater)),
        "less_or_equal" => market
            .cap_strike
            .map(|strike| (strike, SettlementComparison::LessOrEqual)),
        "less" => market
            .cap_strike
            .map(|strike| (strike, SettlementComparison::Less)),
        _ => None,
    }
}

fn normalize_startup_order(order: &WireOrder) -> Result<StartupOrder, GatewayError> {
    let client_order_id = required_wire_field(order.client_order_id.as_deref(), "client_order_id")?;
    let ticker = required_wire_field(order.ticker.as_deref(), "ticker")?;
    let canonical_direction = wire_outcome_direction(order)?;
    let legacy = match (order.side.as_deref(), order.action.as_deref()) {
        (Some(side), Some(action)) => {
            let side = match side {
                "yes" => Side::Yes,
                "no" => Side::No,
                other => {
                    return Err(GatewayError::Schema(format!(
                        "unknown legacy order side {other}"
                    )));
                }
            };
            let verb = match action {
                "buy" => OrderVerb::Buy,
                "sell" => OrderVerb::Sell,
                other => {
                    return Err(GatewayError::Schema(format!(
                        "unknown legacy order action {other}"
                    )));
                }
            };
            Some((side, verb))
        }
        (None, None) => None,
        _ => {
            return Err(GatewayError::Schema(
                "legacy side/action must either both be present or both be absent".to_owned(),
            ));
        }
    };
    let (side, verb) = legacy.unwrap_or(match (canonical_direction, order.reduce_only) {
        (Side::Yes, Some(true)) => (Side::No, OrderVerb::Sell),
        (Side::No, Some(true)) => (Side::Yes, OrderVerb::Sell),
        (Side::Yes, _) => (Side::Yes, OrderVerb::Buy),
        (Side::No, _) => (Side::No, OrderVerb::Buy),
    });
    let represented_direction = match (side, verb) {
        (Side::Yes, OrderVerb::Buy) | (Side::No, OrderVerb::Sell) => Side::Yes,
        (Side::No, OrderVerb::Buy) | (Side::Yes, OrderVerb::Sell) => Side::No,
    };
    if represented_direction != canonical_direction {
        return Err(GatewayError::Schema(
            "legacy side/action disagrees with canonical order direction".to_owned(),
        ));
    }
    let price = intent_price_from_wire(order, side)?;
    let initial = parse_count(&required_wire_field(
        order.initial_count_fp.as_deref(),
        "initial_count_fp",
    )?)?;
    Ok(StartupOrder {
        client_order_id,
        exchange_order_id: order.order_id.clone(),
        ticker,
        side,
        verb,
        price,
        initial,
        authoritative: reconcile_wire_order(order)?,
    })
}

fn wire_outcome_direction(order: &WireOrder) -> Result<Side, GatewayError> {
    let direction = match (order.outcome_side.as_deref(), order.book_side.as_deref()) {
        (Some("yes"), Some("bid") | None) | (None, Some("bid")) => Side::Yes,
        (Some("no"), Some("ask") | None) | (None, Some("ask")) => Side::No,
        (Some(other), None) => {
            return Err(GatewayError::Schema(format!(
                "unknown canonical outcome_side {other}"
            )));
        }
        (None, Some(other)) => {
            return Err(GatewayError::Schema(format!(
                "unknown canonical book_side {other}"
            )));
        }
        (Some(_), Some(_)) => {
            return Err(GatewayError::Schema(
                "canonical outcome_side and book_side disagree".to_owned(),
            ));
        }
        (None, None) => {
            let legacy_side = required_wire_field(order.side.as_deref(), "side")?;
            let legacy_action = required_wire_field(order.action.as_deref(), "action")?;
            return match (legacy_action.as_str(), legacy_side.as_str()) {
                ("buy", "yes") | ("sell", "no") => Ok(Side::Yes),
                ("buy", "no") | ("sell", "yes") => Ok(Side::No),
                _ => Err(GatewayError::Schema(
                    "legacy side/action has unknown direction".to_owned(),
                )),
            };
        }
    };
    Ok(direction)
}

fn wire_yes_book_price(order: &WireOrder) -> Result<PriceMicros, GatewayError> {
    PriceMicros::new(
        parse_decimal_micros(&required_wire_field(
            order.yes_price_dollars.as_deref(),
            "yes_price_dollars",
        )?)
        .map_err(|error| GatewayError::Schema(error.to_string()))?,
    )
    .map_err(|error| GatewayError::Schema(error.to_string()))
}

fn intent_price_from_wire(order: &WireOrder, side: Side) -> Result<PriceMicros, GatewayError> {
    let yes_price = wire_yes_book_price(order)?;
    if side == Side::Yes {
        Ok(yes_price)
    } else {
        Ok(yes_price
            .complement()
            .map_err(|error| GatewayError::Schema(error.to_string()))?)
    }
}

fn required_wire_field(value: Option<&str>, field: &str) -> Result<String, GatewayError> {
    value
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| GatewayError::Schema(format!("startup order {field} is missing")))
}

fn total_from_per_contract(
    average_fee_dollars: &str,
    filled: CountMicros,
) -> Result<i64, GatewayError> {
    let per_contract = parse_decimal_micros(average_fee_dollars)
        .map_err(|error| GatewayError::Schema(error.to_string()))?;
    let total = i128::from(per_contract)
        .checked_mul(i128::from(filled.raw()))
        .ok_or_else(|| GatewayError::Schema("fee multiplication overflow".to_owned()))?
        / i128::from(MICROS_PER_DOLLAR);
    i64::try_from(total).map_err(|_| GatewayError::Schema("fee total overflow".to_owned()))
}

fn reconcile_wire_order(order: &WireOrder) -> Result<ReconciledOrder, GatewayError> {
    let filled = parse_count(&order.fill_count_fp)?;
    let remaining = parse_count(&order.remaining_count_fp)?;
    let total_quantity = parse_count(&required_wire_field(
        order.initial_count_fp.as_deref(),
        "initial_count_fp",
    )?)?;
    let yes_book_price = wire_yes_book_price(order)?;
    let observed_at = order
        .last_update_time
        .as_ref()
        .and_then(DateTime::timestamp_nanos_opt)
        .ok_or_else(|| {
            GatewayError::Schema(
                "authoritative order omitted a representable last_update_time".to_owned(),
            )
        })?;
    let observed_at = TimestampNs::new(observed_at).map_err(|error| {
        GatewayError::Schema(format!(
            "authoritative order last_update_time is invalid: {error}"
        ))
    })?;
    let status = match order.status.as_deref() {
        Some("resting" | "open" | "pending") | None if !remaining.is_zero() => {
            ReconciledStatus::Open
        }
        Some("executed" | "filled") => ReconciledStatus::Filled,
        Some("canceled" | "cancelled") => ReconciledStatus::Cancelled,
        Some("expired") => ReconciledStatus::Expired,
        Some("rejected") => ReconciledStatus::Rejected,
        Some(other) => {
            return Err(GatewayError::Schema(format!(
                "unknown authoritative order status {other}"
            )));
        }
        None => {
            if !filled.is_zero() && remaining.is_zero() {
                ReconciledStatus::Filled
            } else {
                return Err(GatewayError::Schema(
                    "order status missing from an ambiguous quantity state".to_owned(),
                ));
            }
        }
    };
    Ok(ReconciledOrder {
        exchange_order_id: Some(order.order_id.clone()),
        status,
        filled,
        remaining,
        total_quantity: Some(total_quantity),
        yes_book_price: Some(yes_book_price),
        observed_at,
    })
}

fn decode_response<T: for<'de> Deserialize<'de>>(response: Response) -> Result<T, GatewayError> {
    let bytes = response
        .bytes()
        .map_err(|error| GatewayError::Transport(error.to_string()))?;
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err(GatewayError::Schema(
            "response exceeds the bounded parser limit".to_owned(),
        ));
    }
    serde_json::from_slice(&bytes).map_err(|error| GatewayError::Schema(error.to_string()))
}

fn error_from_response(response: Response) -> GatewayError {
    let status = response.status();
    let text = bounded_error_text(response);
    if status.as_u16() == 401 {
        GatewayError::Authentication(text)
    } else if status.is_client_error() {
        GatewayError::Rejected(text)
    } else {
        GatewayError::Transport(text)
    }
}

fn bounded_error_text(response: Response) -> String {
    let status = response.status();
    let bytes = response.bytes().unwrap_or_default();
    let bounded = &bytes[..bytes.len().min(MAX_RESPONSE_BYTES)];
    if let Ok(error) = serde_json::from_slice::<ErrorResponse>(bounded) {
        return format!(
            "HTTP {status}: {} {} {}",
            error.code.unwrap_or_default(),
            error.message.unwrap_or_default(),
            error.details.unwrap_or_default()
        )
        .trim()
        .to_owned();
    }
    format!("HTTP {status}: {}", String::from_utf8_lossy(bounded).trim())
}

#[cfg(test)]
mod tests {
    use dms_domain::TimestampNs;

    use super::*;

    fn intent(side: Side, verb: OrderVerb, price: i64) -> OrderIntent {
        OrderIntent {
            client_order_id: "client-1".to_owned(),
            ticker: "TICKER".to_owned(),
            side,
            verb,
            quantity: CountMicros::new(1_250_000).unwrap(),
            limit_price: PriceMicros::new(price).unwrap(),
            time_in_force: TimeInForce::ImmediateOrCancel,
            post_only: false,
            reduce_only: false,
            cancel_on_pause: true,
            created_at: TimestampNs::new(1).unwrap(),
            thesis_id: "thesis".to_owned(),
            information_impulse_ids: vec!["impulse".to_owned()],
            valid_until: TimestampNs::new(2).unwrap(),
        }
    }

    fn temporary_lease_path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "dms-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system clock")
                .as_nanos()
        ))
    }

    #[test]
    fn stale_lease_file_is_recovered_but_an_active_lease_is_exclusive() {
        let path = temporary_lease_path("writer-lease");
        fs::write(&path, "stale-process-nonce").expect("seed stale lease");

        let lease = FleetWriteLease::acquire(&path).expect("recover stale lease");
        lease.verify_owned().expect("retained lease verifies");
        assert!(FleetWriteLease::acquire(&path).is_err());

        drop(lease);
        assert!(!path.exists());
        let replacement = FleetWriteLease::acquire(&path).expect("reacquire after drop");
        drop(replacement);
        assert!(!path.exists());
    }

    #[test]
    fn signature_material_excludes_query_and_has_no_separators() {
        let path = "/trade-api/v2/portfolio/orders";
        assert_eq!(
            signing_message("123", "GET", path),
            "123GET/trade-api/v2/portfolio/orders"
        );
    }

    #[test]
    fn v2_single_yes_book_mapping_is_side_symmetric() {
        let yes = build_create_request(
            &intent(Side::Yes, OrderVerb::Buy, 370_000),
            None,
            0,
            SelfTradePrevention::TakerAtCross,
        )
        .unwrap();
        let no = build_create_request(
            &intent(Side::No, OrderVerb::Buy, 630_000),
            None,
            0,
            SelfTradePrevention::TakerAtCross,
        )
        .unwrap();
        assert_eq!(yes.side, "bid");
        assert_eq!(yes.price, "0.3700");
        assert_eq!(no.side, "ask");
        assert_eq!(no.price, "0.3700");
        assert_eq!(yes.count, "1.25");
    }

    #[test]
    fn response_fee_is_scaled_by_fractional_fill_exactly() {
        assert_eq!(
            total_from_per_contract("0.0100", CountMicros::new(1_250_000).unwrap()).unwrap(),
            12_500
        );
    }

    #[test]
    fn authoritative_endpoint_costs_override_only_the_matching_route() {
        let costs = endpoint_costs_from_response(&EndpointCostsResponse {
            default_cost: 10,
            endpoint_costs: vec![WireEndpointCost {
                method: "DELETE".to_owned(),
                path: "/trade-api/v2/portfolio/events/orders/:order_id".to_owned(),
                cost: 2,
            }],
        })
        .unwrap();
        assert_eq!(
            costs,
            EndpointCosts {
                create: 10,
                amend: 10,
                decrease: 10,
                cancel: 2,
            }
        );
        assert!(
            RATE_LIMIT_RETRY_DELAYS
                .windows(2)
                .all(|pair| pair[0] < pair[1])
        );
    }

    #[test]
    fn portfolio_fill_normalization_matches_private_stream_identity_and_units() {
        let wire: WirePortfolioFill = serde_json::from_value(serde_json::json!({
            "fill_id": "fill-1",
            "trade_id": "trade-1",
            "order_id": "order-1",
            "ticker": "KXBTC15M-TEST",
            "market_ticker": "KXBTC15M-TEST",
            "side": "no",
            "action": "buy",
            "outcome_side": "no",
            "book_side": "ask",
            "count_fp": "1.25",
            "yes_price_dollars": "0.3500",
            "fee_cost": "0.012345",
            "created_time": "2026-08-02T09:00:01.123Z",
            "subaccount_number": 0
        }))
        .unwrap();
        let fill = normalize_portfolio_fill(wire, "KXBTC15M-TEST").unwrap();
        assert_eq!(fill.trade_id, "trade-1");
        assert_eq!(fill.side, Side::No);
        assert_eq!(fill.yes_price.raw(), 350_000);
        assert_eq!(fill.quantity.raw(), 1_250_000);
        assert_eq!(fill.fee_micros, 12_345);
        assert!(fill.fee_reported);
        assert_eq!(fill.matched_at_ms, 1_785_661_201_123);
    }

    #[test]
    fn active_market_discovery_binds_exchange_contract_geometry() {
        let contract = discovered_contract(
            WireMarket {
                ticker: "KXBTC15M-26AUG020900-09".to_owned(),
                status: "active".to_owned(),
                event_ticker: Some("KXBTC15M-26AUG020900".to_owned()),
                open_time: Some("2026-08-02T09:00:00Z".parse().unwrap()),
                close_time: "2026-08-02T09:15:00Z".parse().unwrap(),
                expected_expiration_time: Some("2026-08-02T09:15:02Z".parse().unwrap()),
                latest_expiration_time: Some("2026-08-02T09:20:00Z".parse().unwrap()),
                expiration_time: Some("2026-08-02T09:20:30Z".parse().unwrap()),
                settlement_timer_seconds: Some(30),
                floor_strike: Some(63_479.74),
                cap_strike: None,
                strike_type: Some("greater_or_equal".to_owned()),
                rules_primary: Some("final BRTI average is at least the opening target".to_owned()),
                rules_secondary: None,
                price_ranges: Vec::new(),
            },
            "KXBTC15M",
        )
        .unwrap();

        assert_eq!(
            contract.market_close_ns - contract.market_open_ns,
            900_000_000_000
        );
        assert_eq!(contract.target_micros, 63_479_740_000);
        assert_eq!(contract.final_averaging_window_ns, 60_000_000_000);
        assert_eq!(contract.final_observation_count, 60);
        assert_eq!(contract.settlement_timer_ns, Some(30_000_000_000));
        assert_eq!(
            contract.comparison,
            dms_math::settlement::SettlementComparison::GreaterOrEqual
        );
    }

    #[test]
    fn btc_fifteen_minute_discovery_rejects_wrong_contract_duration() {
        let error = discovered_contract(
            WireMarket {
                ticker: "KXBTC15M-WRONG-DURATION".to_owned(),
                status: "active".to_owned(),
                event_ticker: Some("KXBTC15M-EVENT".to_owned()),
                open_time: Some("2026-08-02T09:00:00Z".parse().unwrap()),
                close_time: "2026-08-02T09:16:00Z".parse().unwrap(),
                expected_expiration_time: None,
                latest_expiration_time: None,
                expiration_time: None,
                settlement_timer_seconds: Some(30),
                floor_strike: Some(63_479.74),
                cap_strike: None,
                strike_type: Some("greater_or_equal".to_owned()),
                rules_primary: None,
                rules_secondary: None,
                price_ranges: Vec::new(),
            },
            "KXBTC15M",
        )
        .unwrap_err();

        assert!(matches!(error, GatewayError::Schema(message) if
            message.contains("exactly fifteen minutes")));
    }

    #[test]
    fn less_contract_discovery_uses_cap_strike_and_preserves_direction() {
        let contract = discovered_contract(
            WireMarket {
                ticker: "KXBTC15M-LESS".to_owned(),
                status: "active".to_owned(),
                event_ticker: Some("KXBTC15M-EVENT".to_owned()),
                open_time: Some("2026-08-02T09:00:00Z".parse().unwrap()),
                close_time: "2026-08-02T09:15:00Z".parse().unwrap(),
                expected_expiration_time: None,
                latest_expiration_time: None,
                expiration_time: None,
                settlement_timer_seconds: Some(30),
                floor_strike: None,
                cap_strike: Some(63_000.25),
                strike_type: Some("less_or_equal".to_owned()),
                rules_primary: None,
                rules_secondary: None,
                price_ranges: Vec::new(),
            },
            "KXBTC15M",
        )
        .unwrap();

        assert_eq!(contract.target_micros, 63_000_250_000);
        assert_eq!(
            contract.comparison,
            dms_math::settlement::SettlementComparison::LessOrEqual
        );
    }

    #[test]
    fn canonical_v2_readback_recovers_no_buy_from_yes_book_ask() {
        let wire: WireOrder = serde_json::from_value(serde_json::json!({
            "order_id": "order-1",
            "client_order_id": "client-1",
            "ticker": "KXBTC15M-TEST",
            "outcome_side": "no",
            "book_side": "ask",
            "price": "0.3700",
            "initial_count": "1.25",
            "status": "resting",
            "fill_count": "0.25",
            "remaining_count": "1.00",
            "last_update_time": "2026-08-02T09:00:01Z"
        }))
        .unwrap();

        let order = normalize_startup_order(&wire).unwrap();
        assert_eq!(order.side, Side::No);
        assert_eq!(order.verb, OrderVerb::Buy);
        assert_eq!(order.price.raw(), 630_000);
        assert_eq!(order.initial.raw(), 1_250_000);
        assert_eq!(order.authoritative.filled.raw(), 250_000);
    }

    #[test]
    fn canonical_v2_readback_recovers_reduce_only_sell_yes() {
        let wire: WireOrder = serde_json::from_value(serde_json::json!({
            "order_id": "order-sell-yes",
            "client_order_id": "client-sell-yes",
            "ticker": "KXBTC15M-TEST",
            "outcome_side": "no",
            "book_side": "ask",
            "reduce_only": true,
            "price": "0.3700",
            "initial_count": "1.00",
            "status": "resting",
            "fill_count": "0.00",
            "remaining_count": "1.00",
            "last_update_time": "2026-08-02T09:00:01Z"
        }))
        .unwrap();

        let order = normalize_startup_order(&wire).unwrap();
        assert_eq!(order.side, Side::Yes);
        assert_eq!(order.verb, OrderVerb::Sell);
        assert_eq!(order.price.raw(), 370_000);
        assert_eq!(order.authoritative.yes_book_price.unwrap().raw(), 370_000);
    }

    #[test]
    fn canonical_v2_readback_recovers_reduce_only_sell_no() {
        let wire: WireOrder = serde_json::from_value(serde_json::json!({
            "order_id": "order-sell-no",
            "client_order_id": "client-sell-no",
            "ticker": "KXBTC15M-TEST",
            "outcome_side": "yes",
            "book_side": "bid",
            "reduce_only": true,
            "price": "0.3700",
            "initial_count": "1.00",
            "status": "resting",
            "fill_count": "0.00",
            "remaining_count": "1.00",
            "last_update_time": "2026-08-02T09:00:01Z"
        }))
        .unwrap();

        let order = normalize_startup_order(&wire).unwrap();
        assert_eq!(order.side, Side::No);
        assert_eq!(order.verb, OrderVerb::Sell);
        assert_eq!(order.price.raw(), 630_000);
        assert_eq!(order.authoritative.yes_book_price.unwrap().raw(), 370_000);
    }
}
