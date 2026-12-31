use std::{fmt, str::FromStr, sync::Arc};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use reqwest::Method;
use rsa::{
    pkcs8::DecodePrivateKey,
    pss::{Signature, SigningKey},
    signature::{RandomizedSigner, SignatureEncoding, Verifier},
    RsaPrivateKey, RsaPublicKey,
};
use rust_decimal::Decimal;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::Sha256;
use thiserror::Error;

use crate::domain::{ContractSide, OrderAction};

use super::{
    GatewayClock, ReconciliationRequest, SelfTradePrevention, SubmissionOutcome, VenueAmendRequest,
    VenueGateway, VenueOrderRequest, VenueTimeInForce,
};

pub const API_PREFIX: &str = "/trade-api/v2";
pub const CREATE_ORDER_PATH: &str = "/trade-api/v2/portfolio/events/orders";
pub const GET_ORDERS_PATH: &str = "/trade-api/v2/portfolio/orders";
pub const GET_POSITIONS_PATH: &str = "/trade-api/v2/portfolio/positions";
pub const GET_FILLS_PATH: &str = "/trade-api/v2/portfolio/fills";
pub const GET_BALANCE_PATH: &str = "/trade-api/v2/portfolio/balance";

/// Official GET-order path. Sign this full `/trade-api/v2/...` string.
pub fn get_order_path(order_id: &str) -> String {
    format!("{GET_ORDERS_PATH}/{order_id}")
}

/// Join a REST base that may already include `/trade-api/v2` with a sign path
/// that always starts at `/trade-api/v2/...`. Signing still uses `path`.
pub fn join_http_url(base_url: &str, path: &str) -> String {
    let base = base_url.trim_end_matches('/');
    let path = path.trim();
    if path.starts_with("https://") || path.starts_with("http://") {
        return path.to_owned();
    }
    let path = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    };
    if base.ends_with(API_PREFIX) {
        if let Some(route) = path.strip_prefix(API_PREFIX) {
            return format!("{base}{route}");
        }
    }
    format!("{base}{path}")
}

/// Keep venue `code`/`message` (and short plaintext). Never echo secrets.
pub fn venue_error_reason(status: u16, body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return format!("empty venue error (status {status})");
    }
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(trimmed) {
        let err = value.get("error").unwrap_or(&value);
        if let Some(code) = err.get("code").and_then(|value| value.as_str()) {
            if !code.is_empty() && !looks_secret(code) {
                return code.chars().take(80).collect();
            }
        }
        return format!("status {status}");
    }
    if trimmed.eq_ignore_ascii_case("404 page not found") {
        return trimmed.to_owned();
    }
    format!("status {status} non-json body")
}

fn looks_secret(text: &str) -> bool {
    let upper = text.to_ascii_uppercase();
    upper.contains("BEGIN ")
        || upper.contains("PRIVATE KEY")
        || upper.contains("KALSHI-ACCESS")
        || upper.contains("BEARER ")
        || text.contains("-----")
}

#[derive(Clone)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Result<Self, KalshiGatewayError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(KalshiGatewayError::InvalidCredentials);
        }
        Ok(Self(value))
    }

    fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretString {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

#[derive(Debug, Clone)]
pub struct AuthHeaders {
    pub key_id: SecretString,
    pub timestamp_ms: String,
    pub signature: SecretString,
}

impl AuthHeaders {
    /// Values for an authenticated WebSocket upgrade. They remain secret
    /// bearing and must never be formatted or logged by callers.
    pub fn websocket_values(&self) -> (&str, &str, &str) {
        (
            self.key_id.expose(),
            self.timestamp_ms.as_str(),
            self.signature.expose(),
        )
    }
}

#[derive(Clone)]
pub struct RsaPssSigner {
    key_id: SecretString,
    private_key: RsaPrivateKey,
}

impl fmt::Debug for RsaPssSigner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RsaPssSigner")
            .field("key_id", &self.key_id)
            .field("private_key", &"[REDACTED]")
            .finish()
    }
}

impl RsaPssSigner {
    pub fn from_pkcs8_pem(
        key_id: impl Into<String>,
        private_key_pem: &str,
    ) -> Result<Self, KalshiGatewayError> {
        Ok(Self {
            key_id: SecretString::new(key_id)?,
            private_key: RsaPrivateKey::from_pkcs8_pem(private_key_pem)
                .map_err(|_| KalshiGatewayError::InvalidCredentials)?,
        })
    }

    pub fn signing_message(timestamp_ms: &str, method: &Method, path: &str) -> Vec<u8> {
        let path_without_query = path.split('?').next().unwrap_or(path);
        format!(
            "{}{}{}",
            timestamp_ms,
            method.as_str().to_ascii_uppercase(),
            path_without_query
        )
        .into_bytes()
    }

    pub fn sign(
        &self,
        timestamp_ms: &str,
        method: &Method,
        path: &str,
    ) -> Result<AuthHeaders, KalshiGatewayError> {
        let message = Self::signing_message(timestamp_ms, method, path);
        let signing_key = SigningKey::<Sha256>::new(self.private_key.clone());
        let signature: Signature = signing_key.sign_with_rng(&mut rsa::rand_core::OsRng, &message);
        Ok(AuthHeaders {
            key_id: self.key_id.clone(),
            timestamp_ms: timestamp_ms.to_owned(),
            signature: SecretString::new(BASE64.encode(signature.to_bytes()))?,
        })
    }

    pub fn public_key(&self) -> RsaPublicKey {
        RsaPublicKey::from(&self.private_key)
    }
}

impl AuthHeaders {
    pub fn verify(&self, public_key: &RsaPublicKey, method: &Method, path: &str) -> bool {
        let Ok(bytes) = BASE64.decode(self.signature.expose()) else {
            return false;
        };
        let Ok(signature) = Signature::try_from(bytes.as_slice()) else {
            return false;
        };
        let verifying_key = rsa::pss::VerifyingKey::<Sha256>::new(public_key.clone());
        verifying_key
            .verify(
                &RsaPssSigner::signing_message(&self.timestamp_ms, method, path),
                &signature,
            )
            .is_ok()
    }
}

#[derive(Debug, Clone)]
pub struct TransportRequest {
    pub method: Method,
    pub path: String,
    pub body: Option<String>,
    pub headers: AuthHeaders,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportResponse {
    pub status: u16,
    pub body: String,
}

#[async_trait]
pub trait KalshiTransport: Send + Sync {
    async fn execute(
        &self,
        request: TransportRequest,
    ) -> Result<TransportResponse, KalshiGatewayError>;
}

#[derive(Clone)]
pub struct ReqwestTransport {
    base_url: String,
    client: reqwest::Client,
}

impl fmt::Debug for ReqwestTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReqwestTransport")
            .field("base_url", &self.base_url)
            .field("client", &"reqwest::Client")
            .finish()
    }
}

impl ReqwestTransport {
    pub fn new(base_url: impl Into<String>) -> Result<Self, KalshiGatewayError> {
        let base_url = base_url.into();
        if !base_url.starts_with("https://") {
            return Err(KalshiGatewayError::InvalidBaseUrl);
        }
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_owned(),
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|_| KalshiGatewayError::Transport("client construction failed".into()))?,
        })
    }
}

#[async_trait]
impl KalshiTransport for ReqwestTransport {
    async fn execute(
        &self,
        request: TransportRequest,
    ) -> Result<TransportResponse, KalshiGatewayError> {
        let mut builder = self
            .client
            .request(request.method, join_http_url(&self.base_url, &request.path))
            .header("KALSHI-ACCESS-KEY", request.headers.key_id.expose())
            .header("KALSHI-ACCESS-TIMESTAMP", request.headers.timestamp_ms)
            .header(
                "KALSHI-ACCESS-SIGNATURE",
                request.headers.signature.expose(),
            );
        if let Some(body) = request.body {
            builder = builder
                .header("Content-Type", "application/json")
                .body(body);
        }
        let response = builder
            .send()
            .await
            .map_err(|_| KalshiGatewayError::Transport("request failed".into()))?;
        let status = response.status().as_u16();
        let body = response
            .text()
            .await
            .map_err(|_| KalshiGatewayError::Transport("response read failed".into()))?;
        Ok(TransportResponse { status, body })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum V2BookSide {
    Bid,
    Ask,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2CreateOrderRequest {
    pub ticker: String,
    pub client_order_id: String,
    pub side: V2BookSide,
    pub count: String,
    pub price: String,
    pub time_in_force: String,
    pub self_trade_prevention_type: String,
    pub post_only: bool,
    pub cancel_order_on_pause: bool,
    pub reduce_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration_time: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subaccount: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_group_id: Option<String>,
    pub exchange_index: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2AmendOrderRequest {
    pub ticker: String,
    pub side: V2BookSide,
    pub price: String,
    pub count: String,
    pub client_order_id: String,
    pub updated_client_order_id: String,
    pub exchange_index: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2OrderMutationResponse {
    pub order_id: String,
    pub client_order_id: String,
    #[serde(default, alias = "remaining_count_fp")]
    pub remaining_count: Option<String>,
    #[serde(default, alias = "fill_count_fp")]
    pub fill_count: Option<String>,
    #[serde(default)]
    pub average_fill_price: Option<String>,
    #[serde(default)]
    pub average_fee_paid: Option<String>,
    pub ts_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2CancelResponse {
    pub order_id: String,
    pub client_order_id: String,
    pub reduced_by: String,
    pub ts_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2OrdersResponse {
    pub orders: Vec<V2OrderRecord>,
    pub cursor: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2GetOrderResponse {
    pub order: V2OrderSnapshot,
}

/// GET `/portfolio/orders/{order_id}` body. Extra venue fields are ignored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct V2OrderSnapshot {
    pub order_id: String,
    #[serde(default)]
    pub ticker: String,
    #[serde(default)]
    pub fill_count_fp: String,
    #[serde(default)]
    pub remaining_count_fp: String,
    #[serde(default)]
    pub yes_price_dollars: String,
    #[serde(default)]
    pub no_price_dollars: String,
    #[serde(default)]
    pub taker_fees_dollars: Option<String>,
    #[serde(default)]
    pub maker_fees_dollars: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub outcome_side: Option<String>,
    #[serde(default)]
    pub book_side: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2OrderRecord {
    pub order_id: String,
    pub user_id: String,
    pub client_order_id: String,
    pub ticker: String,
    pub yes_price_dollars: String,
    pub no_price_dollars: String,
    pub fill_count_fp: String,
    pub remaining_count_fp: String,
    pub initial_count_fp: String,
    pub taker_fill_cost_dollars: String,
    pub maker_fill_cost_dollars: String,
    pub taker_fees_dollars: String,
    pub maker_fees_dollars: String,
    pub expiration_time: String,
    pub created_time: String,
    pub last_update_time: String,
    pub order_group_id: String,
    pub cancel_order_on_pause: bool,
    pub subaccount_number: u32,
    pub exchange_index: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2PositionsResponse {
    pub market_positions: Vec<V2MarketPositionRecord>,
    pub event_positions: Vec<V2EventPositionRecord>,
    pub cursor: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2MarketPositionRecord {
    pub ticker: String,
    pub total_traded_dollars: String,
    pub position_fp: String,
    pub market_exposure_dollars: String,
    pub realized_pnl_dollars: String,
    pub fees_paid_dollars: String,
    pub last_updated_ts: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2EventPositionRecord {
    pub event_ticker: String,
    pub total_cost_dollars: String,
    pub total_cost_shares_fp: String,
    pub event_exposure_dollars: String,
    pub realized_pnl_dollars: String,
    pub fees_paid_dollars: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2FillsResponse {
    pub fills: Vec<V2FillRecord>,
    pub cursor: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2FillRecord {
    pub fill_id: String,
    pub trade_id: String,
    pub order_id: String,
    pub ticker: String,
    pub market_ticker: String,
    pub count_fp: String,
    pub yes_price_dollars: String,
    pub no_price_dollars: String,
    pub is_taker: bool,
    pub fee_cost: String,
    pub created_time: String,
    pub subaccount_number: u32,
    pub ts: i64,
    /// Venue outcome side (YES/NO). Kept distinct from book side.
    #[serde(default, alias = "side")]
    pub outcome_side: Option<String>,
    /// Venue book side (bid/ask). Kept distinct from outcome side.
    #[serde(default)]
    pub book_side: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct V2ReconciliationBundle {
    pub orders: V2OrdersResponse,
    pub fills: V2FillsResponse,
    pub positions: V2PositionsResponse,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct V2BalanceResponse {
    #[serde(default)]
    pub balance: Option<i64>,
    #[serde(default)]
    pub balance_dollars: Option<String>,
    #[serde(default)]
    pub portfolio_value: Option<i64>,
    #[serde(default)]
    pub updated_ts: Option<i64>,
}

impl V2BalanceResponse {
    pub fn available_dollars(&self) -> Result<Decimal, KalshiGatewayError> {
        if let Some(text) = self
            .balance_dollars
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
        {
            return Decimal::from_str(text).map_err(|_| KalshiGatewayError::Schema);
        }
        if let Some(cents) = self.balance {
            return Ok(Decimal::new(cents, 2));
        }
        Err(KalshiGatewayError::Schema)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PrivateExecutionMessage {
    Order {
        payload: serde_json::Value,
    },
    Fill {
        payload: serde_json::Value,
    },
    Position {
        payload: serde_json::Value,
    },
    ReconciliationWatermark {
        order_watermark: String,
        fill_watermark: String,
    },
}

pub trait PrivateExecutionEventPort: Send {
    type Error: std::error::Error + Send + Sync + 'static;

    fn ingest(&mut self, message: PrivateExecutionMessage) -> Result<(), Self::Error>;
}

#[derive(Clone)]
pub struct KalshiV2Gateway<T: KalshiTransport> {
    transport: Arc<T>,
    signer: RsaPssSigner,
}

impl<T: KalshiTransport> fmt::Debug for KalshiV2Gateway<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KalshiV2Gateway")
            .field("transport", &"injected transport")
            .field("signer", &self.signer)
            .finish()
    }
}

impl<T: KalshiTransport> KalshiV2Gateway<T> {
    pub fn new(transport: Arc<T>, signer: RsaPssSigner) -> Self {
        Self { transport, signer }
    }

    pub fn encode_order(request: &VenueOrderRequest) -> V2CreateOrderRequest {
        let (side, yes_price) =
            yes_book_side_and_price(request.contract_side, request.action, request.limit_price);
        V2CreateOrderRequest {
            ticker: request.market_ticker.clone(),
            client_order_id: request.client_order_id.clone(),
            side,
            count: format_fixed(request.quantity, 2),
            price: format_fixed(yes_price, 4),
            time_in_force: match request.time_in_force {
                VenueTimeInForce::GoodTillCanceled => "good_till_canceled",
                VenueTimeInForce::ImmediateOrCancel => "immediate_or_cancel",
                VenueTimeInForce::FillOrKill => "fill_or_kill",
            }
            .into(),
            self_trade_prevention_type: match request.self_trade_prevention {
                SelfTradePrevention::TakerAtCross => "taker_at_cross",
                SelfTradePrevention::Maker => "maker",
            }
            .into(),
            post_only: request.post_only,
            cancel_order_on_pause: request.cancel_order_on_pause,
            reduce_only: request.reduce_only,
            expiration_time: request.expiration_unix_seconds,
            subaccount: request.subaccount,
            order_group_id: request.order_group_id.clone(),
            exchange_index: -1,
        }
    }

    async fn request<R: DeserializeOwned>(
        &self,
        method: Method,
        path: String,
        timestamp_ms: String,
        body: Option<String>,
    ) -> Result<R, KalshiGatewayError> {
        let headers = self.signer.sign(&timestamp_ms, &method, &path)?;
        let response = self
            .transport
            .execute(TransportRequest {
                method,
                path,
                body,
                headers,
            })
            .await?;
        if !(200..300).contains(&response.status) {
            return Err(KalshiGatewayError::Venue {
                status: response.status,
                reason: venue_error_reason(response.status, &response.body),
            });
        }
        serde_json::from_str(&response.body).map_err(|_| KalshiGatewayError::Schema)
    }

    pub async fn get_orders(
        &self,
        timestamp_ms: String,
    ) -> Result<V2OrdersResponse, KalshiGatewayError> {
        self.request(Method::GET, GET_ORDERS_PATH.into(), timestamp_ms, None)
            .await
    }

    pub async fn get_order(
        &self,
        order_id: &str,
        timestamp_ms: String,
    ) -> Result<V2OrderSnapshot, KalshiGatewayError> {
        if order_id.trim().is_empty() {
            return Err(KalshiGatewayError::InvalidOrder);
        }
        let response: V2GetOrderResponse = self
            .request(Method::GET, get_order_path(order_id), timestamp_ms, None)
            .await?;
        Ok(response.order)
    }

    pub async fn get_positions(
        &self,
        timestamp_ms: String,
    ) -> Result<V2PositionsResponse, KalshiGatewayError> {
        self.request(Method::GET, GET_POSITIONS_PATH.into(), timestamp_ms, None)
            .await
    }

    pub async fn get_fills(
        &self,
        timestamp_ms: String,
    ) -> Result<V2FillsResponse, KalshiGatewayError> {
        self.request(Method::GET, GET_FILLS_PATH.into(), timestamp_ms, None)
            .await
    }

    pub async fn get_balance(&self, timestamp_ms: String) -> Result<Decimal, KalshiGatewayError> {
        let response: V2BalanceResponse = self
            .request(Method::GET, GET_BALANCE_PATH.into(), timestamp_ms, None)
            .await?;
        response.available_dollars()
    }

    pub async fn get_orders_page(
        &self,
        timestamp_ms: String,
        ticker: &str,
        cursor: Option<&str>,
    ) -> Result<V2OrdersResponse, KalshiGatewayError> {
        self.request(
            Method::GET,
            ticker_cursor_path(GET_ORDERS_PATH, ticker, cursor),
            timestamp_ms,
            None,
        )
        .await
    }

    pub async fn get_fills_page(
        &self,
        timestamp_ms: String,
        ticker: &str,
        cursor: Option<&str>,
    ) -> Result<V2FillsResponse, KalshiGatewayError> {
        self.request(
            Method::GET,
            ticker_cursor_path(GET_FILLS_PATH, ticker, cursor),
            timestamp_ms,
            None,
        )
        .await
    }

    pub async fn get_positions_page(
        &self,
        timestamp_ms: String,
        ticker: &str,
        cursor: Option<&str>,
    ) -> Result<V2PositionsResponse, KalshiGatewayError> {
        self.request(
            Method::GET,
            ticker_cursor_path(GET_POSITIONS_PATH, ticker, cursor),
            timestamp_ms,
            None,
        )
        .await
    }

    pub async fn reconcile(
        &self,
        timestamp_ms: String,
    ) -> Result<V2ReconciliationBundle, KalshiGatewayError> {
        Ok(V2ReconciliationBundle {
            orders: self.get_orders(timestamp_ms.clone()).await?,
            fills: self.get_fills(timestamp_ms.clone()).await?,
            positions: self.get_positions(timestamp_ms).await?,
        })
    }

    /// Ticker-scoped paginated recon. Does not invent cash.
    pub async fn reconcile_ticker(
        &self,
        timestamp_ms: String,
        ticker: &str,
    ) -> Result<V2ReconciliationBundle, KalshiGatewayError> {
        Ok(V2ReconciliationBundle {
            orders: paginate_orders(self, timestamp_ms.clone(), ticker).await?,
            fills: paginate_fills(self, timestamp_ms.clone(), ticker).await?,
            positions: paginate_positions(self, timestamp_ms, ticker).await?,
        })
    }
}

#[async_trait]
impl<T: KalshiTransport> VenueGateway for KalshiV2Gateway<T> {
    type Error = KalshiGatewayError;

    async fn submit(
        &self,
        request: &VenueOrderRequest,
        clock: GatewayClock,
    ) -> Result<SubmissionOutcome, Self::Error> {
        validate_venue_order(request)?;
        let body = serde_json::to_string(&Self::encode_order(request))
            .map_err(|_| KalshiGatewayError::Schema)?;
        let response: V2OrderMutationResponse = self
            .request(
                Method::POST,
                CREATE_ORDER_PATH.into(),
                clock.unix_time_ms.to_string(),
                Some(body),
            )
            .await?;
        Ok(submission_from_mutation(&response, clock.monotonic_ns))
    }

    async fn cancel(&self, order_id: &str, clock: GatewayClock) -> Result<(), Self::Error> {
        if order_id.trim().is_empty() {
            return Err(KalshiGatewayError::InvalidOrder);
        }
        let _: V2CancelResponse = self
            .request(
                Method::DELETE,
                format!("{CREATE_ORDER_PATH}/{order_id}"),
                clock.unix_time_ms.to_string(),
                None,
            )
            .await?;
        Ok(())
    }

    async fn amend(
        &self,
        request: &VenueAmendRequest,
        clock: GatewayClock,
    ) -> Result<SubmissionOutcome, Self::Error> {
        if request.order_id.trim().is_empty()
            || request.market_ticker.trim().is_empty()
            || request.original_client_order_id.trim().is_empty()
            || request.updated_client_order_id.trim().is_empty()
            || request.updated_total_quantity <= Decimal::ZERO
            || !(Decimal::ZERO..=Decimal::ONE).contains(&request.updated_price)
        {
            return Err(KalshiGatewayError::InvalidOrder);
        }
        let (side, price) =
            yes_book_side_and_price(request.contract_side, request.action, request.updated_price);
        let body = serde_json::to_string(&V2AmendOrderRequest {
            ticker: request.market_ticker.clone(),
            side,
            price: price.normalize().to_string(),
            count: request.updated_total_quantity.normalize().to_string(),
            client_order_id: request.original_client_order_id.clone(),
            updated_client_order_id: request.updated_client_order_id.clone(),
            exchange_index: 0,
        })
        .map_err(|_| KalshiGatewayError::Schema)?;
        let response: V2OrderMutationResponse = self
            .request(
                Method::POST,
                format!("{CREATE_ORDER_PATH}/{}/amend", request.order_id),
                clock.unix_time_ms.to_string(),
                Some(body),
            )
            .await?;
        Ok(submission_from_mutation(&response, clock.monotonic_ns))
    }

    async fn request_reconciliation(
        &self,
        _request: &ReconciliationRequest,
        clock: GatewayClock,
    ) -> Result<(), Self::Error> {
        self.reconcile(clock.unix_time_ms.to_string()).await?;
        Ok(())
    }
}

fn validate_venue_order(request: &VenueOrderRequest) -> Result<(), KalshiGatewayError> {
    if request.market_ticker.trim().is_empty()
        || request.client_order_id.trim().is_empty()
        || request.quantity <= Decimal::ZERO
        || !(Decimal::ZERO..=Decimal::ONE).contains(&request.limit_price)
        || (request.time_in_force == VenueTimeInForce::ImmediateOrCancel
            && request.expiration_unix_seconds.is_some())
        || (request.post_only && request.time_in_force != VenueTimeInForce::GoodTillCanceled)
    {
        return Err(KalshiGatewayError::InvalidOrder);
    }
    Ok(())
}

fn ticker_cursor_path(base: &str, ticker: &str, cursor: Option<&str>) -> String {
    let mut path = format!("{base}?ticker={ticker}&limit=200");
    if let Some(cursor) = cursor.filter(|cursor| !cursor.is_empty()) {
        path.push_str("&cursor=");
        path.push_str(cursor);
    }
    path
}

async fn paginate_orders<T: KalshiTransport>(
    gateway: &KalshiV2Gateway<T>,
    timestamp_ms: String,
    ticker: &str,
) -> Result<V2OrdersResponse, KalshiGatewayError> {
    let mut orders = Vec::new();
    let mut cursor = None;
    let mut last_cursor = String::new();
    loop {
        let page = gateway
            .get_orders_page(timestamp_ms.clone(), ticker, cursor.as_deref())
            .await?;
        orders.extend(page.orders);
        if page.cursor.is_empty() || page.cursor == last_cursor {
            last_cursor = page.cursor;
            break;
        }
        last_cursor = page.cursor.clone();
        cursor = Some(page.cursor);
    }
    Ok(V2OrdersResponse {
        orders,
        cursor: last_cursor,
    })
}

async fn paginate_fills<T: KalshiTransport>(
    gateway: &KalshiV2Gateway<T>,
    timestamp_ms: String,
    ticker: &str,
) -> Result<V2FillsResponse, KalshiGatewayError> {
    let mut fills = Vec::new();
    let mut cursor = None;
    let mut last_cursor = String::new();
    loop {
        let page = gateway
            .get_fills_page(timestamp_ms.clone(), ticker, cursor.as_deref())
            .await?;
        fills.extend(page.fills);
        if page.cursor.is_empty() || page.cursor == last_cursor {
            last_cursor = page.cursor;
            break;
        }
        last_cursor = page.cursor.clone();
        cursor = Some(page.cursor);
    }
    Ok(V2FillsResponse {
        fills,
        cursor: last_cursor,
    })
}

async fn paginate_positions<T: KalshiTransport>(
    gateway: &KalshiV2Gateway<T>,
    timestamp_ms: String,
    ticker: &str,
) -> Result<V2PositionsResponse, KalshiGatewayError> {
    let mut market_positions = Vec::new();
    let mut event_positions = Vec::new();
    let mut cursor = None;
    let mut last_cursor = String::new();
    loop {
        let page = gateway
            .get_positions_page(timestamp_ms.clone(), ticker, cursor.as_deref())
            .await?;
        market_positions.extend(page.market_positions);
        event_positions.extend(page.event_positions);
        if page.cursor.is_empty() || page.cursor == last_cursor {
            last_cursor = page.cursor;
            break;
        }
        last_cursor = page.cursor.clone();
        cursor = Some(page.cursor);
    }
    Ok(V2PositionsResponse {
        market_positions,
        event_positions,
        cursor: last_cursor,
    })
}

fn format_fixed(value: Decimal, scale: u32) -> String {
    let rounded = value.round_dp(scale);
    let scale = scale as usize;
    format!("{rounded:.scale$}")
}

fn parse_decimal_string(text: Option<&str>) -> Option<Decimal> {
    Decimal::from_str(text?.trim()).ok()
}

fn submission_from_mutation(
    response: &V2OrderMutationResponse,
    accepted_monotonic_ns: u64,
) -> SubmissionOutcome {
    SubmissionOutcome::AcceptedForProcessing {
        order_id: response.order_id.clone(),
        client_order_id: response.client_order_id.clone(),
        accepted_monotonic_ns,
        filled_quantity: parse_decimal_string(response.fill_count.as_deref())
            .unwrap_or(Decimal::ZERO),
        remaining_quantity: parse_decimal_string(response.remaining_count.as_deref())
            .unwrap_or(Decimal::ZERO),
        fill_price: parse_decimal_string(response.average_fill_price.as_deref()),
        fill_fee: parse_decimal_string(response.average_fee_paid.as_deref()),
    }
}

fn yes_book_side_and_price(
    side: ContractSide,
    action: OrderAction,
    side_price: Decimal,
) -> (V2BookSide, Decimal) {
    match (side, action) {
        (ContractSide::Yes, OrderAction::Buy) => (V2BookSide::Bid, side_price),
        (ContractSide::Yes, OrderAction::Sell) => (V2BookSide::Ask, side_price),
        (ContractSide::No, OrderAction::Buy) => (V2BookSide::Ask, Decimal::ONE - side_price),
        (ContractSide::No, OrderAction::Sell) => (V2BookSide::Bid, Decimal::ONE - side_price),
    }
}

#[derive(Debug, Error)]
pub enum KalshiGatewayError {
    #[error("invalid or unavailable signing credentials")]
    InvalidCredentials,
    #[error("base URL must use HTTPS")]
    InvalidBaseUrl,
    #[error("order request is invalid")]
    InvalidOrder,
    #[error("transport failure: {0}")]
    Transport(String),
    #[error("strict venue response schema mismatch")]
    Schema,
    #[error("venue request failed with status {status}: {reason}")]
    Venue { status: u16, reason: String },
}

impl KalshiGatewayError {
    pub fn venue_status(&self) -> Option<u16> {
        match self {
            Self::Venue { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// Path miss / auth failure: retrying the same request will not create an order.
    pub fn blocks_further_submits(&self) -> bool {
        matches!(self.venue_status(), Some(401 | 403 | 404 | 410))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_http_url_does_not_double_trade_api_prefix() {
        let base = "https://external-api.kalshi.com/trade-api/v2";
        assert_eq!(
            join_http_url(base, CREATE_ORDER_PATH),
            "https://external-api.kalshi.com/trade-api/v2/portfolio/events/orders"
        );
        assert_eq!(
            join_http_url(base, GET_ORDERS_PATH),
            "https://external-api.kalshi.com/trade-api/v2/portfolio/orders"
        );
        assert_eq!(
            join_http_url(base, GET_BALANCE_PATH),
            "https://external-api.kalshi.com/trade-api/v2/portfolio/balance"
        );
        assert_eq!(
            join_http_url(
                base,
                "/trade-api/v2/portfolio/orders?ticker=KXHYPE15M-M0&limit=200"
            ),
            "https://external-api.kalshi.com/trade-api/v2/portfolio/orders?ticker=KXHYPE15M-M0&limit=200"
        );
        assert_eq!(
            join_http_url("https://external-api.kalshi.com", CREATE_ORDER_PATH),
            "https://external-api.kalshi.com/trade-api/v2/portfolio/events/orders"
        );
        assert_ne!(
            join_http_url(base, CREATE_ORDER_PATH),
            "https://external-api.kalshi.com/trade-api/v2/trade-api/v2/portfolio/events/orders"
        );
    }

    #[test]
    fn venue_error_reason_keeps_code_message_and_short_plaintext() {
        assert_eq!(
            venue_error_reason(404, "404 page not found"),
            "404 page not found"
        );
        assert_eq!(
            venue_error_reason(
                401,
                r#"{"error":{"code":"token_authentication_failure","message":"token authentication failure"}}"#
            ),
            "token_authentication_failure"
        );
        assert_eq!(
            venue_error_reason(500, ""),
            "empty venue error (status 500)"
        );
        assert!(!venue_error_reason(409, "must remain redacted").contains("must remain redacted"));
        let hidden = venue_error_reason(500, "-----BEGIN PRIVATE KEY-----\nSECRET\n");
        assert_eq!(hidden, "status 500 non-json body");
        assert!(!hidden.to_ascii_uppercase().contains("PRIVATE"));
    }

    #[test]
    fn balance_dollars_preferred_over_cents() {
        let parsed = V2BalanceResponse {
            balance: Some(123),
            balance_dollars: Some("12.3400".into()),
            ..V2BalanceResponse::default()
        };
        assert_eq!(parsed.available_dollars().unwrap().to_string(), "12.3400");
    }

    #[test]
    fn create_response_fill_is_kept_on_the_outcome() {
        let response: V2OrderMutationResponse = serde_json::from_str(
            r#"{"order_id":"00000000-0000-4000-8000-000000000001","client_order_id":"c","fill_count":"0.37","remaining_count":"0.00","average_fill_price":"0.2700","average_fee_paid":"0.0050","ts_ms":1}"#,
        )
        .unwrap();
        let SubmissionOutcome::AcceptedForProcessing {
            filled_quantity,
            remaining_quantity,
            fill_price,
            fill_fee,
            ..
        } = submission_from_mutation(&response, 1)
        else {
            panic!("expected accept");
        };
        assert_eq!(filled_quantity.to_string(), "0.37");
        assert_eq!(remaining_quantity.to_string(), "0.00");
        assert_eq!(fill_price.unwrap().to_string(), "0.2700");
        assert_eq!(fill_fee.unwrap().to_string(), "0.0050");
        assert_eq!(format_fixed(Decimal::new(2, 0), 2), "2.00");
        assert_eq!(format_fixed(Decimal::new(6, 1), 4), "0.6000");
        let aliased: V2OrderMutationResponse = serde_json::from_str(
            r#"{"order_id":"o","client_order_id":"c","fill_count_fp":"0.37","remaining_count_fp":"0.00","ts_ms":1}"#,
        )
        .unwrap();
        assert_eq!(aliased.fill_count.as_deref(), Some("0.37"));
        assert_eq!(aliased.remaining_count.as_deref(), Some("0.00"));
    }

    #[test]
    fn encode_order_cannot_emit_one_decimal_even_cent_price() {
        // 17:30:48 NO buy walked YES 0.70 → encode YES ask 0.70. normalize()
        // would emit "0.7", which V2 FixedPointDollars rejects (needs 2-4 dp).
        let request = VenueOrderRequest {
            market_ticker: "KXHYPE15M-26AUG161345-45".into(),
            market_generation: "KXHYPE15M-26AUG161345-45".into(),
            transition_id: "t".into(),
            target_version: 1,
            client_order_id: "00000000-0000-4000-8000-000000000002".into(),
            contract_side: ContractSide::No,
            action: OrderAction::Buy,
            quantity: Decimal::new(33, 2),
            limit_price: Decimal::new(30, 2),
            time_in_force: VenueTimeInForce::ImmediateOrCancel,
            post_only: false,
            self_trade_prevention: SelfTradePrevention::TakerAtCross,
            cancel_order_on_pause: true,
            reduce_only: false,
            order_group_id: None,
            subaccount: None,
            expiration_unix_seconds: None,
        };
        let encoded = KalshiV2Gateway::<ReqwestTransport>::encode_order(&request);
        assert_eq!(encoded.side, V2BookSide::Ask);
        assert_eq!(encoded.price, "0.7000");
        assert_ne!(encoded.price, "0.7");
        assert_eq!(encoded.count, "0.33");
        assert_eq!(format_fixed(Decimal::new(70, 2), 4), "0.7000");
        assert_eq!(Decimal::new(70, 2).normalize().to_string(), "0.7");
    }

    #[test]
    fn get_order_path_joins_without_doubling_trade_api() {
        let path = get_order_path("00000000-0000-4000-8000-000000000001");
        assert_eq!(
            path,
            "/trade-api/v2/portfolio/orders/00000000-0000-4000-8000-000000000001"
        );
        assert_eq!(
            join_http_url("https://external-api.kalshi.com/trade-api/v2", &path),
            "https://external-api.kalshi.com/trade-api/v2/portfolio/orders/00000000-0000-4000-8000-000000000001"
        );
        assert!(
            !join_http_url("https://external-api.kalshi.com/trade-api/v2", &path)
                .contains("/trade-api/v2/trade-api/v2/")
        );
    }
}
