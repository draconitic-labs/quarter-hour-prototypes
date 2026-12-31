//! Authenticated Kalshi V2 event-order transport.
//!
//! Construction requires a retained exclusive write lease before credential bytes are
//! loaded. The module is inert until an operator explicitly builds and entitles it.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::{DateTime, Utc};
use dms_domain::{CountMicros, MICROS_PER_DOLLAR, PriceMicros, Side};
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
    AmendRequest, ClientOrderLookup, DurableOrder, ExecutionError, FinalWriteGuard,
    GatewayAmendOutcome, GatewayCreateOutcome, GatewayError, GatewayImmediateFill, MarketRules,
    OrderGateway, OrderIntent, OrderVerb, PriceRange, ReconciledOrder, ReconciledStatus,
    TimeInForce,
};

const CREATE_PATH: &str = "/trade-api/v2/portfolio/events/orders";
const LIST_PATH: &str = "/trade-api/v2/portfolio/orders";
const MAX_RESPONSE_BYTES: usize = 1_048_576;
/// Kalshi fixed-point contract counts accept two fractional decimal places.
pub const KALSHI_CONTRACT_GRANULARITY_MICROS: i64 = 10_000;

pub struct FleetWriteLease {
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
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| {
                GatewayError::Authentication(format!(
                    "exclusive write lease {} unavailable: {error}",
                    path.display()
                ))
            })?;
        file.write_all(nonce.as_bytes())
            .and_then(|()| file.sync_data())
            .map_err(|error| GatewayError::Authentication(error.to_string()))?;
        Ok(Self {
            path,
            file: Some(file),
            nonce,
        })
    }

    fn verify_owned(&self) -> Result<(), ExecutionError> {
        if self.file.is_none() {
            return Err(ExecutionError::InvalidOrder(
                "write lease is not retained".to_owned(),
            ));
        }
        let current = fs::read_to_string(&self.path).map_err(|error| {
            ExecutionError::InvalidOrder(format!("write lease cannot be verified: {error}"))
        })?;
        if current != self.nonce {
            return Err(ExecutionError::InvalidOrder(
                "write lease ownership changed".to_owned(),
            ));
        }
        Ok(())
    }
}

impl Drop for FleetWriteLease {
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
    lease_path: PathBuf,
    lease_nonce: String,
    kill_path: PathBuf,
}

impl OwnedLeaseKillGuard {
    fn verify_owned(&self) -> Result<(), ExecutionError> {
        let current = fs::read_to_string(&self.lease_path).map_err(|error| {
            ExecutionError::InvalidOrder(format!("write lease cannot be verified: {error}"))
        })?;
        if current != self.lease_nonce {
            return Err(ExecutionError::InvalidOrder(
                "write lease ownership changed".to_owned(),
            ));
        }
        Ok(())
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
            lease_path: self.path.clone(),
            lease_nonce: self.nonce.clone(),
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
    yes_price_dollars: Option<String>,
    #[serde(default)]
    initial_count_fp: Option<String>,
    status: Option<String>,
    fill_count_fp: String,
    remaining_count_fp: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct MarketResponse {
    market: WireMarket,
}

#[derive(Debug, Serialize, Deserialize)]
struct WireMarket {
    ticker: String,
    status: String,
    close_time: DateTime<Utc>,
    price_ranges: Vec<WirePriceRange>,
}

#[derive(Debug, Serialize, Deserialize)]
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarketPositionSnapshot {
    pub ticker: String,
    pub signed_position_micros: i64,
    pub position_cost_micros: i64,
    pub resting_orders_count: Option<u64>,
    pub fees_paid_micros: i64,
    pub realized_pnl_micros: i64,
}

#[derive(Debug, Deserialize)]
struct PositionsResponse {
    market_positions: Vec<WirePosition>,
    cursor: Option<String>,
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
            subaccount,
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
            balance,
            position,
            orders,
        })
    }

    pub fn current_position(
        &self,
        market_ticker: &str,
    ) -> Result<MarketPositionSnapshot, GatewayError> {
        self.resolve_position(market_ticker)
    }

    fn resolve_market_rules(&self, ticker: &str) -> Result<MarketRules, GatewayError> {
        let path = format!("/trade-api/v2/markets/{ticker}");
        let response = self
            .request(Method::GET, &path)?
            .send()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
        if !response.status().is_success() {
            return Err(error_from_response(response));
        }
        let body: MarketResponse = decode_response(response)?;
        if body.market.ticker != ticker || body.market.status != "open" {
            return Err(GatewayError::Schema(
                "selected market is not the requested open market".to_owned(),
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
        let response = self
            .request(Method::GET, &path)?
            .send()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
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
        let response = self
            .request(Method::GET, path)?
            .query(&[
                ("series_ticker", series_ticker),
                ("show_historical", "true"),
            ])
            .send()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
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
        let response = self
            .request(Method::GET, path)?
            .send()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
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

    fn resolve_balance(&self) -> Result<AccountBalanceSnapshot, GatewayError> {
        let path = "/trade-api/v2/portfolio/balance";
        let mut request = self.request(Method::GET, path)?;
        if let Some(subaccount) = self.subaccount {
            request = request.query(&[("subaccount", subaccount)]);
        }
        let response = request
            .send()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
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
        let response = self
            .request(Method::GET, path)?
            .query(&query)
            .send()
            .map_err(|error| GatewayError::Transport(error.to_string()))?;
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
        let response = self.request(Method::GET, &path)?.send().map_err(|error| {
            GatewayError::Transport(format!("order readback transport: {error}"))
        })?;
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
            let response = self
                .request(Method::GET, LIST_PATH)?
                .query(&query)
                .send()
                .map_err(|error| GatewayError::Transport(error.to_string()))?;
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
        let response = self
            .request(Method::POST, CREATE_PATH)?
            .header(CONTENT_TYPE, "application/json")
            .json(&request)
            .send();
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
            let remaining = parse_count(&body.remaining_count)?;
            let filled = parse_count(&body.fill_count)?;
            let immediate_fill = if filled.is_zero() {
                None
            } else {
                let fee_micros = body
                    .average_fee_paid
                    .as_deref()
                    .map(|average| total_from_per_contract(average, filled))
                    .transpose()?
                    .unwrap_or_default();
                Some(GatewayImmediateFill {
                    fill_id: format!("create:{}:{}", body.order_id, body.ts_ms),
                    quantity: filled,
                    fee_micros,
                })
            };
            return Ok(GatewayCreateOutcome::Accepted {
                exchange_order_id: body.order_id,
                remaining,
                immediate_fill,
            });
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
        let response = self
            .request(Method::POST, &path)?
            .header(CONTENT_TYPE, "application/json")
            .json(&body)
            .send()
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
        let readback = if response.remaining_count.is_none() {
            Some(self.read_order(exchange_order_id)?)
        } else {
            None
        };
        let remaining = response
            .remaining_count
            .as_deref()
            .map(parse_count)
            .transpose()?
            .or_else(|| readback.as_ref().map(|order| order.remaining))
            .ok_or_else(|| GatewayError::Schema("amend remaining count is unknown".to_owned()))?;
        let filled = response
            .fill_count
            .as_deref()
            .map(parse_count)
            .transpose()?
            .unwrap_or(CountMicros::ZERO);
        let immediate_fill = if filled.is_zero() {
            None
        } else {
            let fee_micros = response
                .average_fee_paid
                .as_deref()
                .map(|average| total_from_per_contract(average, filled))
                .transpose()?
                .unwrap_or_default();
            Some(GatewayImmediateFill {
                fill_id: format!("amend:{}:{}", response.order_id, response.ts_ms),
                quantity: filled,
                fee_micros,
            })
        };
        Ok(GatewayAmendOutcome {
            remaining,
            immediate_fill,
        })
    }

    fn decrease(
        &mut self,
        exchange_order_id: &str,
        reduce_to: CountMicros,
    ) -> Result<ReconciledOrder, GatewayError> {
        let path = format!("{CREATE_PATH}/{exchange_order_id}/decrease");
        let body = DecreaseOrderV2 {
            reduce_to: format_fixed(reduce_to.raw(), 2),
            exchange_index: self.exchange_index,
        };
        let response = self
            .request(Method::POST, &path)?
            .header(CONTENT_TYPE, "application/json")
            .json(&body)
            .send()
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
        let readback = self.read_order(exchange_order_id)?;
        if readback.remaining != remaining {
            return Err(GatewayError::Schema(
                "decrease response and authoritative readback disagree".to_owned(),
            ));
        }
        Ok(readback)
    }

    fn cancel(&mut self, exchange_order_id: &str) -> Result<ReconciledOrder, GatewayError> {
        let path = format!("{CREATE_PATH}/{exchange_order_id}");
        let response = self
            .request(Method::DELETE, &path)?
            .send()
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
        self.read_order(exchange_order_id)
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

fn normalize_startup_order(order: &WireOrder) -> Result<StartupOrder, GatewayError> {
    let client_order_id = required_wire_field(order.client_order_id.as_deref(), "client_order_id")?;
    let ticker = required_wire_field(order.ticker.as_deref(), "ticker")?;
    let side = match required_wire_field(order.side.as_deref(), "side")?.as_str() {
        "yes" => Side::Yes,
        "no" => Side::No,
        other => {
            return Err(GatewayError::Schema(format!(
                "unknown startup order side {other}"
            )));
        }
    };
    let verb = match required_wire_field(order.action.as_deref(), "action")?.as_str() {
        "buy" => OrderVerb::Buy,
        "sell" => OrderVerb::Sell,
        other => {
            return Err(GatewayError::Schema(format!(
                "unknown startup order action {other}"
            )));
        }
    };
    let price = PriceMicros::new(
        parse_decimal_micros(&required_wire_field(
            order.yes_price_dollars.as_deref(),
            "yes_price_dollars",
        )?)
        .map_err(|error| GatewayError::Schema(error.to_string()))?,
    )
    .map_err(|error| GatewayError::Schema(error.to_string()))?;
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
}
