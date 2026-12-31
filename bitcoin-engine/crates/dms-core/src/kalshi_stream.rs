//! Authenticated Kalshi WebSocket stream and exact message normalization.
//!
//! The stream is inert until `run_once` is called. Credentials can only be created through
//! the retained-writer-lease path in [`crate::kalshi`]. Every received payload is appended
//! to the critical journal before parsing or dispatch.

use std::collections::BTreeMap;
use std::io;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use dms_domain::{CountMicros, PriceMicros, Side, TimestampNs};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tungstenite::client::IntoClientRequest;
use tungstenite::http::HeaderValue;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket, connect};
use url::Url;

use crate::adapters::{AdapterError, ExactDecimal, OfficialBenchmarkFrame, decode_official_relay};
use crate::kalshi::{KalshiCredentials, KalshiReadCredentials, KalshiSigner, MillisClock};
use crate::recorder::{
    CriticalRecorder, JournalPayload, OversizedRawFrameRecord, RawFrameRecord, RecorderError,
    WireEncoding,
};
use crate::transport::{
    FrameProcessingGate, ReceiveClock, RunDisposition, SystemReceiveClock, TransportError,
};

const WEBSOCKET_SIGNING_PATH: &str = "/trade-api/ws/v2";
const READ_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
/// A decoded order-book level in its native outcome-bid coordinate.
///
/// The live subscriptions request Kalshi's unified YES-price wire format. The
/// decoder therefore complements NO-side wire prices exactly once so every
/// downstream consumer sees ordinary YES bids and NO bids.
pub struct KalshiBookLevel {
    pub price: PriceMicros,
    pub quantity: CountMicros,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiOrderbookSnapshot {
    pub market_ticker: String,
    pub subscription_id: u64,
    pub stream_sequence: u64,
    pub yes_bids: Vec<KalshiBookLevel>,
    pub no_bids: Vec<KalshiBookLevel>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiOrderbookDelta {
    pub market_ticker: String,
    pub subscription_id: u64,
    pub stream_sequence: u64,
    pub side: Side,
    pub price: PriceMicros,
    pub quantity_delta_micros: i64,
    pub matching_engine_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiPrivateFill {
    pub trade_id: String,
    pub exchange_order_id: String,
    pub market_ticker: String,
    pub side: Side,
    pub action: String,
    pub price: PriceMicros,
    pub quantity: CountMicros,
    pub fee_micros: i64,
    /// `true` only when the WebSocket payload carried an exchange fee field.
    /// Current Kalshi fill frames may omit it; zero must not be presented as
    /// an exchange-reported fee in that case.
    pub fee_reported: bool,
    pub matching_engine_ts_ms: i64,
    pub post_position_micros: Option<i64>,
    pub subaccount: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiPublicTrade {
    pub trade_id: String,
    pub market_ticker: String,
    /// Canonical YES-leg price. Kalshi public trades use one price scale for
    /// both directional outcomes.
    pub yes_price: PriceMicros,
    pub quantity: CountMicros,
    /// The outcome held by the taker: YES is upward pressure and NO is
    /// downward pressure in the contract payoff coordinate.
    pub taker_outcome_side: Option<Side>,
    pub matching_engine_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiUserOrder {
    pub exchange_order_id: String,
    pub client_order_id: String,
    pub market_ticker: String,
    pub status: String,
    /// Backward-compatible order-leg side. When a legacy `side` is present it
    /// wins; canonical direction is retained separately because sells point
    /// toward the opposite resulting exposure.
    pub side: Side,
    pub leg_side: Option<Side>,
    pub canonical_direction: Option<Side>,
    pub price: PriceMicros,
    pub initial: CountMicros,
    pub filled: CountMicros,
    pub remaining: CountMicros,
    pub updated_ts_ms: Option<i64>,
    pub subaccount: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiMarketPosition {
    pub market_ticker: String,
    pub signed_position_micros: i64,
    pub position_cost_micros: i64,
    pub realized_pnl_micros: i64,
    pub fees_paid_micros: i64,
    pub position_fee_cost_micros: i64,
    pub subaccount: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiPythValue {
    pub underlying_ticker: String,
    pub value_usd: ExactDecimal,
    pub source_ts_ms: i64,
    pub relay_received_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiPythUnderlyingList {
    pub underlying_tickers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum KalshiStreamEvent {
    Subscribed(Value),
    OrderbookSnapshot(KalshiOrderbookSnapshot),
    OrderbookDelta(KalshiOrderbookDelta),
    PublicTrade(KalshiPublicTrade),
    Fill(KalshiPrivateFill),
    UserOrder(KalshiUserOrder),
    OfficialBenchmark(OfficialBenchmarkFrame),
    PythValue(KalshiPythValue),
    PythUnderlyingList(KalshiPythUnderlyingList),
    OptionalPublicTradeFailure {
        reason: String,
    },
    OptionalPythDecodeFailure {
        message_type: String,
        reason: String,
    },
    MarketLifecycle(Value),
    MarketPosition(KalshiMarketPosition),
    ProtocolError(Value),
    Other(Value),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiEventContext {
    pub connection_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub subscription_id: Option<u64>,
    pub stream_sequence: Option<u64>,
}

#[derive(Debug, Error)]
pub enum KalshiStreamError {
    #[error("Kalshi WebSocket endpoint must be an absolute wss URL")]
    InsecureEndpoint,
    #[error("Kalshi WebSocket frame limit must be positive")]
    InvalidFrameLimit,
    #[error("Kalshi WebSocket request is invalid: {0}")]
    Request(String),
    #[error("Kalshi authentication failed: {0}")]
    Authentication(String),
    #[error("Kalshi WebSocket transport failed: {0}")]
    WebSocket(#[from] tungstenite::Error),
    #[error("Kalshi WebSocket JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("critical Kalshi frame recording failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("Kalshi frame exceeds configured maximum: {actual} > {maximum} bytes")]
    FrameTooLarge { actual: usize, maximum: usize },
    #[error("Kalshi message schema failed: {0}")]
    Schema(String),
    #[error(
        "Kalshi subscription {subscription_id} sequence gap: expected {expected}, got {actual}"
    )]
    SubscriptionSequenceGap {
        subscription_id: u64,
        expected: u64,
        actual: u64,
    },
    #[error("Kalshi message handler failed: {0}")]
    Handler(String),
    #[error("receive clock failed: {0}")]
    Clock(String),
}

pub trait KalshiEventHandler {
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_event(
        &mut self,
        context: &KalshiEventContext,
        event: &KalshiStreamEvent,
    ) -> Result<(), Self::Error>;
}

#[derive(Debug, Error)]
pub enum NoKalshiHandlerError {}

#[derive(Debug, Default)]
pub struct NoKalshiHandler;

impl KalshiEventHandler for NoKalshiHandler {
    type Error = NoKalshiHandlerError;

    fn on_event(
        &mut self,
        _context: &KalshiEventContext,
        _event: &KalshiStreamEvent,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}

pub struct AuthenticatedKalshiStream<R, H, S, C = SystemReceiveClock> {
    endpoint: Url,
    subscriptions: Vec<Value>,
    maximum_frame_bytes: usize,
    signer: KalshiSigner<S>,
    recorder: R,
    handler: H,
    receive_clock: C,
    receive_sequence: u64,
    connection_number: u64,
    subscription_sequences: BTreeMap<u64, u64>,
    processing_gate: Option<FrameProcessingGate>,
    transport_activity_ns: Option<Arc<AtomicI64>>,
}

impl<R, H, S> AuthenticatedKalshiStream<R, H, S, SystemReceiveClock>
where
    R: CriticalRecorder,
    H: KalshiEventHandler,
    S: MillisClock,
{
    pub fn new(
        endpoint: Url,
        market_ticker: &str,
        credentials: KalshiCredentials,
        signing_clock: S,
        maximum_frame_bytes: usize,
        recorder: R,
        handler: H,
    ) -> Result<Self, KalshiStreamError> {
        Self::with_clock(
            endpoint,
            required_subscriptions(market_ticker)?,
            KalshiSigner::new(credentials, signing_clock),
            maximum_frame_bytes,
            recorder,
            handler,
            SystemReceiveClock,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_read_only(
        endpoint: Url,
        market_ticker: &str,
        sibling_market_tickers: &[String],
        credentials: KalshiReadCredentials,
        signing_clock: S,
        maximum_frame_bytes: usize,
        recorder: R,
        handler: H,
    ) -> Result<Self, KalshiStreamError> {
        Self::with_clock(
            endpoint,
            read_only_subscriptions(market_ticker, sibling_market_tickers)?,
            KalshiSigner::new_read_only(credentials, signing_clock),
            maximum_frame_bytes,
            recorder,
            handler,
            SystemReceiveClock,
        )
    }
}

impl<R, H, S, C> AuthenticatedKalshiStream<R, H, S, C>
where
    R: CriticalRecorder,
    H: KalshiEventHandler,
    S: MillisClock,
    C: ReceiveClock,
{
    pub fn with_clock(
        endpoint: Url,
        subscriptions: Vec<Value>,
        signer: KalshiSigner<S>,
        maximum_frame_bytes: usize,
        recorder: R,
        handler: H,
        receive_clock: C,
    ) -> Result<Self, KalshiStreamError> {
        if endpoint.scheme() != "wss" || endpoint.host_str().is_none() {
            return Err(KalshiStreamError::InsecureEndpoint);
        }
        if maximum_frame_bytes == 0 {
            return Err(KalshiStreamError::InvalidFrameLimit);
        }
        Ok(Self {
            endpoint,
            subscriptions,
            maximum_frame_bytes,
            signer,
            recorder,
            handler,
            receive_clock,
            receive_sequence: 0,
            connection_number: 0,
            subscription_sequences: BTreeMap::new(),
            processing_gate: None,
            transport_activity_ns: None,
        })
    }

    #[must_use]
    pub fn with_processing_gate(mut self, gate: FrameProcessingGate) -> Self {
        self.processing_gate = Some(gate);
        self
    }

    #[must_use]
    pub fn with_transport_activity(mut self, activity_ns: Arc<AtomicI64>) -> Self {
        self.transport_activity_ns = Some(activity_ns);
        self
    }

    pub fn run_once(
        &mut self,
        stop: &Arc<AtomicBool>,
    ) -> Result<RunDisposition, KalshiStreamError> {
        self.subscription_sequences.clear();
        let mut request = self
            .endpoint
            .as_str()
            .into_client_request()
            .map_err(|error| KalshiStreamError::Request(error.to_string()))?;
        let signed = self
            .signer
            .sign(&Method::GET, WEBSOCKET_SIGNING_PATH)
            .map_err(|error| KalshiStreamError::Authentication(error.to_string()))?;
        let (key_id, timestamp, signature) = signed.into_parts();
        let headers = request.headers_mut();
        headers.insert(
            "KALSHI-ACCESS-KEY",
            HeaderValue::from_str(&key_id)
                .map_err(|error| KalshiStreamError::Authentication(error.to_string()))?,
        );
        headers.insert(
            "KALSHI-ACCESS-TIMESTAMP",
            HeaderValue::from_str(&timestamp)
                .map_err(|error| KalshiStreamError::Authentication(error.to_string()))?,
        );
        headers.insert(
            "KALSHI-ACCESS-SIGNATURE",
            HeaderValue::from_str(&signature)
                .map_err(|error| KalshiStreamError::Authentication(error.to_string()))?,
        );
        let (connect_tx, connect_rx) = mpsc::sync_channel(1);
        std::thread::spawn(move || {
            let _ = connect_tx.send(connect(request));
        });
        let (mut socket, _) = loop {
            if stop.load(Ordering::Acquire) {
                return Ok(RunDisposition::Stopped);
            }
            match connect_rx.recv_timeout(READ_POLL_INTERVAL) {
                Ok(result) => break result?,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(KalshiStreamError::Request(
                        "Kalshi connection worker ended without a result".to_owned(),
                    ));
                }
            }
        };
        set_read_timeout(&mut socket, READ_POLL_INTERVAL)?;
        for subscription in &self.subscriptions {
            socket.send(Message::Text(serde_json::to_string(subscription)?.into()))?;
        }
        self.connection_number = self.connection_number.saturating_add(1);
        while !stop.load(Ordering::Acquire) {
            let message = match socket.read() {
                Ok(message) => Some(message),
                Err(error) if is_read_poll_timeout(&error) => None,
                Err(error) => return Err(error.into()),
            };
            let Some(message) = message else {
                continue;
            };
            if let Some(activity) = self.transport_activity_ns.as_ref() {
                let observed_at = self
                    .receive_clock
                    .now()
                    .map_err(|error| KalshiStreamError::Clock(error.to_string()))?;
                activity.store(observed_at.raw(), Ordering::Release);
            }
            match message {
                Message::Text(payload) => {
                    self.process_wire_frame(WireEncoding::TextUtf8, payload.as_bytes())?;
                }
                Message::Binary(payload) => {
                    self.process_wire_frame(WireEncoding::Binary, &payload)?;
                }
                Message::Ping(payload) => socket.send(Message::Pong(payload))?,
                Message::Close(_) => return Ok(RunDisposition::RemoteClosed),
                Message::Pong(_) | Message::Frame(_) => {}
            }
        }
        socket.close(None)?;
        Ok(RunDisposition::Stopped)
    }

    pub fn process_wire_frame(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<KalshiStreamEvent, KalshiStreamError> {
        let processing_gate = self.processing_gate.clone();
        let _processing_guard = processing_gate
            .as_ref()
            .map(|gate| {
                gate.lock().map_err(|_| {
                    KalshiStreamError::Handler("frame processing gate was poisoned".to_owned())
                })
            })
            .transpose()?;
        self.process_wire_frame_ordered(encoding, payload)
    }

    fn process_wire_frame_ordered(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<KalshiStreamEvent, KalshiStreamError> {
        let received_at = self
            .receive_clock
            .now()
            .map_err(|error| KalshiStreamError::Clock(error.to_string()))?;
        let receive_sequence = self.receive_sequence;
        if payload.len() > self.maximum_frame_bytes {
            self.recorder.append(
                received_at,
                JournalPayload::OversizedRawFrame(OversizedRawFrameRecord {
                    source_id: "kalshi".to_owned(),
                    connection_id: format!("kalshi-ws#{}", self.connection_number),
                    receive_sequence,
                    received_at,
                    wire_encoding: encoding,
                    payload_bytes: payload.len(),
                    payload_sha256: format!("{:x}", Sha256::digest(payload)),
                }),
            )?;
            self.receive_sequence = self.receive_sequence.saturating_add(1);
            return Err(KalshiStreamError::FrameTooLarge {
                actual: payload.len(),
                maximum: self.maximum_frame_bytes,
            });
        }
        self.recorder.append(
            received_at,
            JournalPayload::RawFrame(RawFrameRecord {
                source_id: "kalshi".to_owned(),
                connection_id: format!("kalshi-ws#{}", self.connection_number),
                receive_sequence,
                received_at,
                wire_encoding: encoding,
                payload_base64: BASE64.encode(payload),
            }),
        )?;
        self.receive_sequence = self.receive_sequence.saturating_add(1);
        let mut decoded = decode_kalshi_envelope(receive_sequence, received_at, payload)?;
        if let (Some(subscription_id), Some(stream_sequence)) =
            (decoded.subscription_id, decoded.stream_sequence)
            && let Err(error) = validate_subscription_sequence(
                &mut self.subscription_sequences,
                subscription_id,
                stream_sequence,
            )
        {
            self.recorder.append(
                received_at,
                JournalPayload::HealthChange(serde_json::json!({
                    "source_id": "kalshi",
                    "connection_id": format!("kalshi-ws#{}", self.connection_number),
                    "source_receive_sequence": receive_sequence,
                    "status": "degraded",
                    "reason": error.to_string()
                })),
            )?;
            if let Some(event) = optional_sequence_failure(&decoded.event, &error) {
                decoded.event = event;
            } else {
                return Err(error);
            }
        }
        let context = KalshiEventContext {
            connection_id: format!("kalshi-ws#{}", self.connection_number),
            receive_sequence,
            received_at,
            subscription_id: decoded.subscription_id,
            stream_sequence: decoded.stream_sequence,
        };
        self.handler
            .on_event(&context, &decoded.event)
            .map_err(|error| KalshiStreamError::Handler(error.to_string()))?;
        Ok(decoded.event)
    }
}

struct DecodedKalshiEnvelope {
    event: KalshiStreamEvent,
    subscription_id: Option<u64>,
    stream_sequence: Option<u64>,
}

fn validate_subscription_sequence(
    sequences: &mut BTreeMap<u64, u64>,
    subscription_id: u64,
    stream_sequence: u64,
) -> Result<(), KalshiStreamError> {
    if let Some(previous) = sequences.get(&subscription_id).copied() {
        let expected = previous.saturating_add(1);
        if stream_sequence != expected {
            sequences.remove(&subscription_id);
            return Err(KalshiStreamError::SubscriptionSequenceGap {
                subscription_id,
                expected,
                actual: stream_sequence,
            });
        }
    }
    sequences.insert(subscription_id, stream_sequence);
    Ok(())
}

fn optional_sequence_failure(
    event: &KalshiStreamEvent,
    error: &KalshiStreamError,
) -> Option<KalshiStreamEvent> {
    matches!(
        event,
        KalshiStreamEvent::PublicTrade(_) | KalshiStreamEvent::OptionalPublicTradeFailure { .. }
    )
    .then(|| KalshiStreamEvent::OptionalPublicTradeFailure {
        reason: error.to_string(),
    })
}

fn set_read_timeout(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    timeout: Duration,
) -> Result<(), KalshiStreamError> {
    let result = match socket.get_mut() {
        MaybeTlsStream::Plain(stream) => stream.set_read_timeout(Some(timeout)),
        MaybeTlsStream::Rustls(stream) => stream.sock.set_read_timeout(Some(timeout)),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported Kalshi TLS stream",
        )),
    };
    result.map_err(|error| KalshiStreamError::WebSocket(tungstenite::Error::Io(error)))
}

fn is_read_poll_timeout(error: &tungstenite::Error) -> bool {
    matches!(
        error,
        tungstenite::Error::Io(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            )
    )
}

pub fn required_subscriptions(market_ticker: &str) -> Result<Vec<Value>, KalshiStreamError> {
    if market_ticker.trim().is_empty() {
        return Err(KalshiStreamError::Schema(
            "market ticker must not be empty".to_owned(),
        ));
    }
    Ok(vec![
        serde_json::json!({
            "id": 1,
            "cmd": "subscribe",
            "params": {
                "channels": ["orderbook_delta", "fill", "user_orders", "market_positions"],
                "market_tickers": [market_ticker],
                "use_yes_price": true
            }
        }),
        serde_json::json!({
            "id": 2,
            "cmd": "subscribe",
            "params": {
                "channels": ["cfbenchmarks_value"],
                "index_ids": ["BRTI"]
            }
        }),
        serde_json::json!({
            "id": 3,
            "cmd": "subscribe",
            "params": {
                "channels": ["market_lifecycle_v2"]
            }
        }),
        serde_json::json!({
            "id": 4,
            "cmd": "subscribe",
            "params": {
                "channels": ["pyth_value"],
                "underlying_tickers": ["Crypto.BTC/USD"]
            }
        }),
        serde_json::json!({
            "id": 5,
            "cmd": "subscribe",
            "params": {
                "channels": ["trade"],
                "market_tickers": [market_ticker]
            }
        }),
    ])
}

pub fn read_only_subscriptions(
    market_ticker: &str,
    sibling_market_tickers: &[String],
) -> Result<Vec<Value>, KalshiStreamError> {
    if market_ticker.trim().is_empty()
        || sibling_market_tickers
            .iter()
            .any(|ticker| ticker.trim().is_empty())
    {
        return Err(KalshiStreamError::Schema(
            "market tickers must not be empty".to_owned(),
        ));
    }
    let mut market_tickers = vec![market_ticker.to_owned()];
    market_tickers.extend(
        sibling_market_tickers
            .iter()
            .filter(|ticker| ticker.as_str() != market_ticker)
            .cloned(),
    );
    market_tickers.sort();
    market_tickers.dedup();
    Ok(vec![
        serde_json::json!({
            "id": 1,
            "cmd": "subscribe",
            "params": {
                "channels": ["orderbook_delta"],
                "market_tickers": market_tickers.clone(),
                "use_yes_price": true
            }
        }),
        serde_json::json!({
            "id": 2,
            "cmd": "subscribe",
            "params": {
                "channels": ["cfbenchmarks_value"],
                "index_ids": ["BRTI"]
            }
        }),
        serde_json::json!({
            "id": 3,
            "cmd": "subscribe",
            "params": {
                "channels": ["market_lifecycle_v2"]
            }
        }),
        serde_json::json!({
            "id": 4,
            "cmd": "subscribe",
            "params": {
                "channels": ["pyth_value"],
                "underlying_tickers": ["Crypto.BTC/USD"]
            }
        }),
        serde_json::json!({
            "id": 5,
            "cmd": "subscribe",
            "params": {
                "channels": ["trade"],
                "market_tickers": market_tickers
            }
        }),
    ])
}

#[allow(clippy::too_many_lines)]
pub fn decode_kalshi_stream(
    receive_sequence: u64,
    received_at: TimestampNs,
    raw: &[u8],
) -> Result<KalshiStreamEvent, KalshiStreamError> {
    Ok(decode_kalshi_envelope(receive_sequence, received_at, raw)?.event)
}

#[allow(clippy::too_many_lines)]
fn decode_kalshi_envelope(
    receive_sequence: u64,
    received_at: TimestampNs,
    raw: &[u8],
) -> Result<DecodedKalshiEnvelope, KalshiStreamError> {
    let value: Value = serde_json::from_slice(raw)?;
    let subscription_id = value.get("sid").and_then(Value::as_u64);
    let stream_sequence = value.get("seq").and_then(Value::as_u64);
    let message_type = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| KalshiStreamError::Schema("message type is missing".to_owned()))?;
    let message = value.get("msg").unwrap_or(&Value::Null);
    let event = match message_type {
        "subscribed" => Ok(KalshiStreamEvent::Subscribed(value)),
        "error" => Ok(KalshiStreamEvent::ProtocolError(value)),
        "orderbook_snapshot" => Ok(KalshiStreamEvent::OrderbookSnapshot(
            KalshiOrderbookSnapshot {
                market_ticker: required_string(message, "market_ticker")?,
                subscription_id: required_u64(&value, "sid")?,
                stream_sequence: required_u64(&value, "seq")?,
                yes_bids: decode_book_levels(message.get("yes_dollars_fp"))?,
                no_bids: decode_native_no_bid_levels(message.get("no_dollars_fp"))?,
            },
        )),
        "orderbook_delta" => {
            let side = parse_side(message.get("side"))?;
            let wire_price = parse_price(message.get("price_dollars"))?;
            let price = native_bid_price(side, wire_price)?;
            Ok(KalshiStreamEvent::OrderbookDelta(KalshiOrderbookDelta {
                market_ticker: required_string(message, "market_ticker")?,
                subscription_id: required_u64(&value, "sid")?,
                stream_sequence: required_u64(&value, "seq")?,
                side,
                price,
                quantity_delta_micros: parse_signed_decimal(message.get("delta_fp"), "delta_fp")?,
                matching_engine_ts_ms: optional_i64(message.get("ts_ms")),
            }))
        }
        "trade" => decode_kalshi_public_trade(message)
            .map(KalshiStreamEvent::PublicTrade)
            .or_else(|error| {
                Ok(KalshiStreamEvent::OptionalPublicTradeFailure {
                    reason: error.to_string(),
                })
            }),
        "fill" => {
            let fee = message.get("fee_cost");
            Ok(KalshiStreamEvent::Fill(KalshiPrivateFill {
                trade_id: required_string(message, "trade_id")?,
                exchange_order_id: required_string(message, "order_id")?,
                market_ticker: required_string(message, "market_ticker")?,
                side: parse_fill_direction(message)?,
                action: message
                    .get("action")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                price: parse_price(message.get("yes_price_dollars"))?,
                quantity: parse_count(message.get("count_fp"), "count_fp")?,
                fee_micros: fee
                    .map(|fee| parse_signed_decimal(Some(fee), "fee_cost"))
                    .transpose()?
                    .unwrap_or_default(),
                fee_reported: fee.is_some(),
                matching_engine_ts_ms: optional_i64(message.get("ts_ms"))
                    .ok_or_else(|| KalshiStreamError::Schema("fill.ts_ms is missing".to_owned()))?,
                post_position_micros: message
                    .get("post_position_fp")
                    .map(|position| parse_signed_decimal(Some(position), "post_position_fp"))
                    .transpose()?,
                subaccount: optional_subaccount(
                    message
                        .get("subaccount_number")
                        .or_else(|| message.get("subaccount")),
                )?,
            }))
        }
        "user_order" => {
            let (side, leg_side, canonical_direction) = parse_user_order_directions(message)?;
            Ok(KalshiStreamEvent::UserOrder(KalshiUserOrder {
                exchange_order_id: required_string(message, "order_id")?,
                client_order_id: required_string(message, "client_order_id")?,
                market_ticker: required_string(message, "ticker")?,
                status: required_string(message, "status")?,
                side,
                leg_side,
                canonical_direction,
                price: parse_price(message.get("yes_price_dollars"))?,
                initial: parse_count(message.get("initial_count_fp"), "initial_count_fp")?,
                filled: parse_count(message.get("fill_count_fp"), "fill_count_fp")?,
                remaining: parse_count(message.get("remaining_count_fp"), "remaining_count_fp")?,
                updated_ts_ms: optional_i64(message.get("last_updated_ts_ms")),
                subaccount: optional_subaccount(
                    message
                        .get("subaccount_number")
                        .or_else(|| message.get("subaccount")),
                )?,
            }))
        }
        "cfbenchmarks_value" => {
            decode_official_relay("kalshi-cfbenchmarks", receive_sequence, received_at, raw)
                .map(KalshiStreamEvent::OfficialBenchmark)
                .map_err(schema_adapter)
        }
        "pyth_value" => decode_kalshi_pyth_value(message)
            .map(KalshiStreamEvent::PythValue)
            .or_else(|error| {
                Ok(KalshiStreamEvent::OptionalPythDecodeFailure {
                    message_type: message_type.to_owned(),
                    reason: error.to_string(),
                })
            }),
        "pyth_value_underlying_list" => decode_kalshi_pyth_underlying_list(message)
            .map(KalshiStreamEvent::PythUnderlyingList)
            .or_else(|error| {
                Ok(KalshiStreamEvent::OptionalPythDecodeFailure {
                    message_type: message_type.to_owned(),
                    reason: error.to_string(),
                })
            }),
        "market_lifecycle_v2" | "event_lifecycle" | "event_fee_update" => {
            Ok(KalshiStreamEvent::MarketLifecycle(value))
        }
        "market_position" => Ok(KalshiStreamEvent::MarketPosition(KalshiMarketPosition {
            market_ticker: required_string(message, "market_ticker")?,
            signed_position_micros: parse_signed_decimal(
                message.get("position_fp"),
                "position_fp",
            )?,
            position_cost_micros: parse_signed_decimal(
                message.get("position_cost_dollars"),
                "position_cost_dollars",
            )?,
            realized_pnl_micros: parse_signed_decimal(
                message.get("realized_pnl_dollars"),
                "realized_pnl_dollars",
            )?,
            fees_paid_micros: parse_signed_decimal(
                message.get("fees_paid_dollars"),
                "fees_paid_dollars",
            )?,
            position_fee_cost_micros: parse_signed_decimal(
                message.get("position_fee_cost_dollars"),
                "position_fee_cost_dollars",
            )?,
            subaccount: optional_subaccount(message.get("subaccount"))?,
        })),
        _ => Ok(KalshiStreamEvent::Other(value)),
    }?;
    Ok(DecodedKalshiEnvelope {
        event,
        subscription_id,
        stream_sequence,
    })
}

fn decode_kalshi_pyth_value(message: &Value) -> Result<KalshiPythValue, KalshiStreamError> {
    let source_ts_ms = optional_i64(message.get("source_ts_ms")).ok_or_else(|| {
        KalshiStreamError::Schema("pyth_value.source_ts_ms is missing".to_owned())
    })?;
    let relay_received_at_ms = optional_i64(message.get("received_at"));
    if source_ts_ms < 0 || relay_received_at_ms.is_some_and(|timestamp| timestamp < 0) {
        return Err(KalshiStreamError::Schema(
            "pyth_value timestamps must be non-negative".to_owned(),
        ));
    }
    Ok(KalshiPythValue {
        underlying_ticker: required_string(message, "underlying_ticker")?,
        value_usd: ExactDecimal::parse(
            message
                .get("value_usd")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    KalshiStreamError::Schema("pyth_value.value_usd is missing".to_owned())
                })?,
        )
        .map_err(schema_adapter)?,
        source_ts_ms,
        relay_received_at_ms,
    })
}

fn decode_kalshi_pyth_underlying_list(
    message: &Value,
) -> Result<KalshiPythUnderlyingList, KalshiStreamError> {
    let underlying_tickers = message
        .get("underlying_tickers")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            KalshiStreamError::Schema(
                "pyth_value_underlying_list.underlying_tickers is missing".to_owned(),
            )
        })?
        .iter()
        .map(|ticker| {
            ticker
                .as_str()
                .filter(|ticker| !ticker.trim().is_empty())
                .map(ToOwned::to_owned)
                .ok_or_else(|| {
                    KalshiStreamError::Schema(
                        "Pyth underlying ticker must be a non-empty string".to_owned(),
                    )
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(KalshiPythUnderlyingList { underlying_tickers })
}

fn decode_book_levels(value: Option<&Value>) -> Result<Vec<KalshiBookLevel>, KalshiStreamError> {
    let levels = value
        .and_then(Value::as_array)
        .ok_or_else(|| KalshiStreamError::Schema("orderbook levels are missing".to_owned()))?;
    levels
        .iter()
        .map(|level| {
            let row = level.as_array().ok_or_else(|| {
                KalshiStreamError::Schema("orderbook level is not an array".to_owned())
            })?;
            Ok(KalshiBookLevel {
                price: parse_price(row.first())?,
                quantity: parse_count(row.get(1), "orderbook quantity")?,
            })
        })
        .collect()
}

fn decode_native_no_bid_levels(
    value: Option<&Value>,
) -> Result<Vec<KalshiBookLevel>, KalshiStreamError> {
    decode_book_levels(value)?
        .into_iter()
        .map(|mut level| {
            level.price = native_bid_price(Side::No, level.price)?;
            Ok(level)
        })
        .collect()
}

fn decode_kalshi_public_trade(message: &Value) -> Result<KalshiPublicTrade, KalshiStreamError> {
    Ok(KalshiPublicTrade {
        trade_id: required_string(message, "trade_id")?,
        market_ticker: required_string(message, "market_ticker")?,
        yes_price: parse_price(message.get("yes_price_dollars"))?,
        quantity: parse_count(message.get("count_fp"), "count_fp")?,
        taker_outcome_side: parse_trade_direction(message),
        matching_engine_ts_ms: optional_i64(message.get("ts_ms"))
            .filter(|timestamp| *timestamp >= 0),
    })
}

fn native_bid_price(
    side: Side,
    unified_yes_price: PriceMicros,
) -> Result<PriceMicros, KalshiStreamError> {
    match side {
        Side::Yes => Ok(unified_yes_price),
        Side::No => unified_yes_price
            .complement()
            .map_err(|error| KalshiStreamError::Schema(error.to_string())),
    }
}

fn parse_price(value: Option<&Value>) -> Result<PriceMicros, KalshiStreamError> {
    let micros = parse_unsigned_decimal(value, "price")?;
    PriceMicros::new(micros).map_err(|error| KalshiStreamError::Schema(error.to_string()))
}

fn parse_count(
    value: Option<&Value>,
    field: &'static str,
) -> Result<CountMicros, KalshiStreamError> {
    let micros = parse_unsigned_decimal(value, field)?;
    CountMicros::new(micros).map_err(|error| KalshiStreamError::Schema(error.to_string()))
}

fn parse_unsigned_decimal(
    value: Option<&Value>,
    field: &'static str,
) -> Result<i64, KalshiStreamError> {
    let text = value
        .and_then(Value::as_str)
        .ok_or_else(|| KalshiStreamError::Schema(format!("{field} is missing")))?;
    crate::adapters::parse_decimal_micros(text).map_err(schema_adapter)
}

fn parse_signed_decimal(
    value: Option<&Value>,
    field: &'static str,
) -> Result<i64, KalshiStreamError> {
    let text = value
        .and_then(Value::as_str)
        .ok_or_else(|| KalshiStreamError::Schema(format!("{field} is missing")))?;
    if let Some(unsigned) = text.strip_prefix('-') {
        return crate::adapters::parse_decimal_micros(unsigned)
            .and_then(|parsed| {
                parsed.checked_neg().ok_or_else(|| AdapterError::Invalid {
                    field: "signed decimal",
                    reason: "fixed-point underflow".to_owned(),
                })
            })
            .map_err(schema_adapter);
    }
    crate::adapters::parse_decimal_micros(text).map_err(schema_adapter)
}

fn parse_side(value: Option<&Value>) -> Result<Side, KalshiStreamError> {
    match value.and_then(Value::as_str) {
        Some("yes") => Ok(Side::Yes),
        Some("no") => Ok(Side::No),
        _ => Err(KalshiStreamError::Schema(
            "side must be yes or no".to_owned(),
        )),
    }
}

fn optional_side(
    value: Option<&Value>,
    field: &'static str,
) -> Result<Option<Side>, KalshiStreamError> {
    value
        .map(|value| {
            parse_side(Some(value))
                .map_err(|_| KalshiStreamError::Schema(format!("{field} must be yes or no")))
        })
        .transpose()
}

fn canonical_private_direction(message: &Value) -> Result<Option<Side>, KalshiStreamError> {
    let outcome = optional_side(message.get("outcome_side"), "outcome_side")?;
    let book = match message.get("book_side").and_then(Value::as_str) {
        Some("bid") => Some(Side::Yes),
        Some("ask") => Some(Side::No),
        Some(_) => {
            return Err(KalshiStreamError::Schema(
                "book_side must be bid or ask".to_owned(),
            ));
        }
        None => None,
    };
    match (outcome, book) {
        (Some(outcome), Some(book)) if outcome == book => Ok(Some(outcome)),
        (Some(_), Some(_)) => Err(KalshiStreamError::Schema(
            "outcome_side and book_side disagree".to_owned(),
        )),
        (Some(outcome), None) => Ok(Some(outcome)),
        (None, Some(book)) => Ok(Some(book)),
        (None, None) => Ok(None),
    }
}

fn parse_fill_direction(message: &Value) -> Result<Side, KalshiStreamError> {
    let canonical = canonical_private_direction(message)?;
    let legacy_side = optional_side(message.get("side"), "side")?;
    let legacy_action = message.get("action").and_then(Value::as_str);
    let legacy = match (legacy_side, legacy_action) {
        (Some(side), Some(action)) => Some(match (side, action) {
            (Side::Yes, "buy") | (Side::No, "sell") => Side::Yes,
            (Side::No, "buy") | (Side::Yes, "sell") => Side::No,
            (_, _) => {
                return Err(KalshiStreamError::Schema(
                    "fill action must be buy or sell".to_owned(),
                ));
            }
        }),
        (None, None) => None,
        _ if canonical.is_some() => None,
        _ => {
            return Err(KalshiStreamError::Schema(
                "legacy fill side/action must either both be present or both be absent".to_owned(),
            ));
        }
    };
    reconcile_private_direction(canonical, legacy, "fill")
}

fn parse_user_order_directions(
    message: &Value,
) -> Result<(Side, Option<Side>, Option<Side>), KalshiStreamError> {
    let canonical = canonical_private_direction(message)?;
    let leg = optional_side(message.get("side"), "side")?;
    let side = leg
        .or(canonical)
        .ok_or_else(|| KalshiStreamError::Schema("user_order direction is missing".to_owned()))?;
    // Canonical direction describes the resulting exposure, whereas legacy
    // `side` describes the order leg. They intentionally differ for sells and
    // must be reconciled against the owned ledger intent, not each other.
    Ok((side, leg, canonical))
}

fn reconcile_private_direction(
    canonical: Option<Side>,
    legacy: Option<Side>,
    message_type: &'static str,
) -> Result<Side, KalshiStreamError> {
    match (canonical, legacy) {
        (Some(canonical), Some(legacy)) if canonical != legacy => Err(KalshiStreamError::Schema(
            format!("{message_type} canonical and legacy directions disagree"),
        )),
        (Some(canonical), _) => Ok(canonical),
        (None, Some(legacy)) => Ok(legacy),
        (None, None) => Err(KalshiStreamError::Schema(format!(
            "{message_type} direction is missing"
        ))),
    }
}

fn optional_subaccount(value: Option<&Value>) -> Result<Option<u32>, KalshiStreamError> {
    value
        .map(|value| {
            value
                .as_u64()
                .ok_or_else(|| KalshiStreamError::Schema("subaccount must be unsigned".to_owned()))
                .and_then(|subaccount| {
                    u32::try_from(subaccount)
                        .map_err(|error| KalshiStreamError::Schema(error.to_string()))
                })
        })
        .transpose()
}

fn parse_trade_direction(message: &Value) -> Option<Side> {
    let outcome_side = message
        .get("taker_outcome_side")
        .and_then(|value| parse_side(Some(value)).ok());
    let book_side = match message.get("taker_book_side").and_then(Value::as_str) {
        Some("bid") => Some(Side::Yes),
        Some("ask") => Some(Side::No),
        Some(_) => None,
        None => None,
    };
    let legacy = message
        .get("taker_side")
        .and_then(|value| parse_side(Some(value)).ok());
    // The currently documented trade payload carries `taker_side`; accept
    // the normalized outcome/book vocabulary as a forward-compatible
    // fallback. A missing or malformed direction never discards price, size,
    // or cadence. Conflicting auxiliary vocabularies become unknown instead
    // of rejecting the event.
    legacy.or(match (outcome_side, book_side) {
        (Some(outcome), Some(book)) if outcome == book => Some(outcome),
        (Some(_), Some(_)) => None,
        (Some(outcome), None) => Some(outcome),
        (None, Some(book)) => Some(book),
        (None, None) => None,
    })
}

fn required_string(value: &Value, field: &'static str) -> Result<String, KalshiStreamError> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| KalshiStreamError::Schema(format!("{field} is missing")))
}

fn required_u64(value: &Value, field: &'static str) -> Result<u64, KalshiStreamError> {
    value
        .get(field)
        .and_then(Value::as_u64)
        .ok_or_else(|| KalshiStreamError::Schema(format!("{field} is missing")))
}

fn optional_i64(value: Option<&Value>) -> Option<i64> {
    value.and_then(|value| {
        value
            .as_i64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
    })
}

#[allow(clippy::needless_pass_by_value)]
fn schema_adapter(error: AdapterError) -> KalshiStreamError {
    KalshiStreamError::Schema(error.to_string())
}

impl From<TransportError> for KalshiStreamError {
    fn from(error: TransportError) -> Self {
        Self::Clock(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documented_orderbook_delta_keeps_signed_fixed_point() {
        let event = decode_kalshi_stream(
            9,
            TimestampNs::new(10).unwrap(),
            br#"{
                "type":"orderbook_delta",
                "sid":2,
                "seq":3,
                "msg":{
                    "market_ticker":"FED-23DEC-T3.00",
                    "price_dollars":"0.960",
                    "delta_fp":"-54.00",
                    "side":"yes",
                    "ts_ms":1669149841000
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::OrderbookDelta(delta) = event else {
            panic!("expected delta");
        };
        assert_eq!(delta.subscription_id, 2);
        assert_eq!(delta.price.raw(), 960_000);
        assert_eq!(delta.quantity_delta_micros, -54_000_000);
        assert_eq!(delta.matching_engine_ts_ms, Some(1_669_149_841_000));
    }

    #[test]
    fn unified_yes_price_snapshot_decodes_no_levels_as_native_no_bids() {
        let event = decode_kalshi_stream(
            10,
            TimestampNs::new(11).unwrap(),
            br#"{
                "type":"orderbook_snapshot",
                "sid":2,
                "seq":4,
                "msg":{
                    "market_ticker":"BTC-MARKET",
                    "yes_dollars_fp":[["0.400000","2.000000"]],
                    "no_dollars_fp":[["0.700000","3.000000"],["0.750000","4.000000"]]
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::OrderbookSnapshot(snapshot) = event else {
            panic!("expected snapshot");
        };
        assert_eq!(snapshot.yes_bids[0].price.raw(), 400_000);
        assert_eq!(snapshot.no_bids[0].price.raw(), 300_000);
        assert_eq!(snapshot.no_bids[1].price.raw(), 250_000);
    }

    #[test]
    fn unified_yes_price_no_delta_updates_the_native_no_bid_level() {
        let event = decode_kalshi_stream(
            11,
            TimestampNs::new(12).unwrap(),
            br#"{
                "type":"orderbook_delta",
                "sid":2,
                "seq":5,
                "msg":{
                    "market_ticker":"BTC-MARKET",
                    "price_dollars":"0.650000",
                    "delta_fp":"1.500000",
                    "side":"no",
                    "ts_ms":1669149841001
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::OrderbookDelta(delta) = event else {
            panic!("expected delta");
        };
        assert_eq!(delta.side, Side::No);
        assert_eq!(delta.price.raw(), 350_000);
        assert_eq!(delta.quantity_delta_micros, 1_500_000);
    }

    #[test]
    fn canonical_public_trade_preserves_direction_price_quantity_and_source_time() {
        let event = decode_kalshi_stream(
            10,
            TimestampNs::new(20).unwrap(),
            br#"{
                "type":"trade",
                "sid":11,
                "seq":4,
                "msg":{
                    "trade_id":"trade-public-1",
                    "market_ticker":"BTC-MARKET",
                    "yes_price_dollars":"0.410000",
                    "no_price_dollars":"0.590000",
                    "count_fp":"1.250000",
                    "taker_outcome_side":"no",
                    "taker_book_side":"ask",
                    "ts_ms":1671899397000
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::PublicTrade(trade) = event else {
            panic!("expected public trade");
        };
        assert_eq!(trade.trade_id, "trade-public-1");
        assert_eq!(trade.yes_price.raw(), 410_000);
        assert_eq!(trade.quantity.raw(), 1_250_000);
        assert_eq!(trade.taker_outcome_side, Some(Side::No));
        assert_eq!(trade.matching_engine_ts_ms, Some(1_671_899_397_000));
    }

    #[test]
    fn public_trade_keeps_price_and_size_when_direction_fields_disagree() {
        let event = decode_kalshi_stream(
            10,
            TimestampNs::new(20).unwrap(),
            br#"{
                "type":"trade",
                "sid":11,
                "seq":4,
                "msg":{
                    "trade_id":"trade-public-2",
                    "market_ticker":"BTC-MARKET",
                    "yes_price_dollars":"0.410000",
                    "no_price_dollars":"0.590000",
                    "count_fp":"1.250000",
                    "taker_outcome_side":"yes",
                    "taker_book_side":"ask",
                    "ts_ms":1671899397000
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::PublicTrade(trade) = event else {
            panic!("expected public trade");
        };
        assert_eq!(trade.taker_outcome_side, None);
        assert_eq!(trade.yes_price.raw(), 410_000);
        assert_eq!(trade.quantity.raw(), 1_250_000);
    }

    #[test]
    fn sparse_public_trade_remains_active_without_direction_or_source_time() {
        let event = decode_kalshi_stream(
            11,
            TimestampNs::new(21).unwrap(),
            br#"{
                "type":"trade",
                "sid":11,
                "seq":5,
                "msg":{
                    "trade_id":"trade-public-sparse",
                    "market_ticker":"BTC-MARKET",
                    "yes_price_dollars":"0.420000",
                    "no_price_dollars":"0.580000",
                    "count_fp":"0.250000"
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::PublicTrade(trade) = event else {
            panic!("expected public trade");
        };
        assert_eq!(trade.taker_outcome_side, None);
        assert_eq!(trade.matching_engine_ts_ms, None);
    }

    #[test]
    fn documented_public_trade_taker_side_is_used_directly() {
        let event = decode_kalshi_stream(
            12,
            TimestampNs::new(22).unwrap(),
            br#"{
                "type":"trade",
                "sid":11,
                "msg":{
                    "trade_id":"d91bc706-ee49-470d-82d8-11418bda6fed",
                    "market_ticker":"HIGHNY-22DEC23-B53.5",
                    "yes_price_dollars":"0.360",
                    "no_price_dollars":"0.640",
                    "count_fp":"136.00",
                    "taker_side":"no",
                    "ts":1669149841,
                    "ts_ms":1669149841000
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::PublicTrade(trade) = event else {
            panic!("expected public trade");
        };
        assert_eq!(trade.taker_outcome_side, Some(Side::No));
        assert_eq!(trade.yes_price.raw(), 360_000);
        assert_eq!(trade.quantity.raw(), 136_000_000);
    }

    #[test]
    fn multiplexed_subscription_sequence_is_global_across_market_messages() {
        let mut sequences = BTreeMap::new();
        validate_subscription_sequence(&mut sequences, 7, 1).unwrap();
        validate_subscription_sequence(&mut sequences, 7, 2).unwrap();
        validate_subscription_sequence(&mut sequences, 7, 3).unwrap();
        let error = validate_subscription_sequence(&mut sequences, 7, 5).unwrap_err();
        assert!(matches!(
            error,
            KalshiStreamError::SubscriptionSequenceGap {
                subscription_id: 7,
                expected: 4,
                actual: 5
            }
        ));
        assert!(!sequences.contains_key(&7));
    }

    #[test]
    fn public_trade_sequence_gap_is_lane_local_while_critical_gap_is_not() {
        let mut sequences = BTreeMap::new();
        validate_subscription_sequence(&mut sequences, 11, 1).unwrap();
        let trade_gap = validate_subscription_sequence(&mut sequences, 11, 3).unwrap_err();
        let trade = KalshiStreamEvent::PublicTrade(KalshiPublicTrade {
            trade_id: "trade".to_owned(),
            market_ticker: "BTC-MARKET".to_owned(),
            yes_price: PriceMicros::new(400_000).unwrap(),
            quantity: CountMicros::new(1_000_000).unwrap(),
            taker_outcome_side: Some(Side::Yes),
            matching_engine_ts_ms: Some(1),
        });
        assert!(matches!(
            optional_sequence_failure(&trade, &trade_gap),
            Some(KalshiStreamEvent::OptionalPublicTradeFailure { .. })
        ));
        assert!(!sequences.contains_key(&11));

        validate_subscription_sequence(&mut sequences, 1, 1).unwrap();
        validate_subscription_sequence(&mut sequences, 1, 2).unwrap();
        let critical_gap = validate_subscription_sequence(&mut sequences, 1, 4).unwrap_err();
        let critical = KalshiStreamEvent::Other(Value::Null);
        assert!(optional_sequence_failure(&critical, &critical_gap).is_none());
    }

    #[test]
    fn documented_fill_requires_matching_engine_timestamp() {
        let event = decode_kalshi_stream(
            1,
            TimestampNs::new(2).unwrap(),
            br#"{
                "type":"fill",
                "sid":13,
                "msg":{
                    "trade_id":"trade-1",
                    "order_id":"order-1",
                    "market_ticker":"BTC-MARKET",
                    "is_taker":true,
                    "side":"yes",
                    "yes_price_dollars":"0.750",
                    "count_fp":"278.00",
                    "action":"buy",
                    "ts_ms":1671899397000,
                    "post_position_fp":"500.00",
                    "subaccount":3
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::Fill(fill) = event else {
            panic!("expected fill");
        };
        assert_eq!(fill.price.raw(), 750_000);
        assert_eq!(fill.quantity.raw(), 278_000_000);
        assert_eq!(fill.fee_micros, 0);
        assert_eq!(fill.post_position_micros, Some(500_000_000));
    }

    #[test]
    fn current_fill_fee_cost_is_parsed_as_fixed_point_dollars() {
        let event = decode_kalshi_stream(
            1,
            TimestampNs::new(2).unwrap(),
            br#"{
                "type":"fill",
                "sid":13,
                "msg":{
                    "trade_id":"trade-fee",
                    "order_id":"order-fee",
                    "market_ticker":"BTC-MARKET",
                    "side":"no",
                    "yes_price_dollars":"0.410000",
                    "count_fp":"1.250000",
                    "action":"buy",
                    "fee_cost":"0.017500",
                    "ts_ms":1671899397000
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::Fill(fill) = event else {
            panic!("expected fill");
        };
        assert_eq!(fill.fee_micros, 17_500);
        assert!(fill.fee_reported);
    }

    #[test]
    fn canonical_only_private_frames_decode_without_legacy_direction_fields() {
        let fill = decode_kalshi_stream(
            1,
            TimestampNs::new(2).unwrap(),
            br#"{
                "type":"fill",
                "sid":13,
                "msg":{
                    "trade_id":"canonical-fill",
                    "order_id":"order-1",
                    "market_ticker":"BTC-MARKET",
                    "outcome_side":"no",
                    "book_side":"ask",
                    "yes_price_dollars":"0.410000",
                    "count_fp":"1.250000",
                    "ts_ms":1671899397000,
                    "subaccount":2
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::Fill(fill) = fill else {
            panic!("expected fill");
        };
        assert_eq!(fill.side, Side::No);
        assert_eq!(fill.action, "");
        assert!(!fill.fee_reported);
        assert_eq!(fill.subaccount, Some(2));

        let order = decode_kalshi_stream(
            2,
            TimestampNs::new(3).unwrap(),
            br#"{
                "type":"user_order",
                "sid":14,
                "msg":{
                    "order_id":"order-1",
                    "client_order_id":"client-1",
                    "ticker":"BTC-MARKET",
                    "status":"resting",
                    "outcome_side":"yes",
                    "book_side":"bid",
                    "yes_price_dollars":"0.520000",
                    "initial_count_fp":"1.000000",
                    "fill_count_fp":"0.000000",
                    "remaining_count_fp":"1.000000",
                    "last_updated_ts_ms":1671899397001,
                    "subaccount_number":2
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::UserOrder(order) = order else {
            panic!("expected user order");
        };
        assert_eq!(order.side, Side::Yes);
        assert_eq!(order.leg_side, None);
        assert_eq!(order.canonical_direction, Some(Side::Yes));
        assert_eq!(order.subaccount, Some(2));
    }

    #[test]
    fn user_order_sell_frames_keep_leg_and_resulting_direction_distinct() {
        for (legacy_side, outcome_side, book_side, expected_leg, expected_direction) in [
            ("yes", "no", "ask", Side::Yes, Side::No),
            ("no", "yes", "bid", Side::No, Side::Yes),
        ] {
            let wire = serde_json::json!({
                "type": "user_order",
                "sid": 14,
                "msg": {
                    "order_id": format!("sell-{legacy_side}"),
                    "client_order_id": format!("client-{legacy_side}"),
                    "ticker": "BTC-MARKET",
                    "status": "resting",
                    "side": legacy_side,
                    "outcome_side": outcome_side,
                    "book_side": book_side,
                    "yes_price_dollars": "0.520000",
                    "initial_count_fp": "1.000000",
                    "fill_count_fp": "0.000000",
                    "remaining_count_fp": "1.000000",
                    "last_updated_ts_ms": 1_671_899_397_001_i64
                }
            });
            let event = decode_kalshi_stream(
                2,
                TimestampNs::new(3).unwrap(),
                &serde_json::to_vec(&wire).unwrap(),
            )
            .unwrap();
            let KalshiStreamEvent::UserOrder(order) = event else {
                panic!("expected user order");
            };
            assert_eq!(order.side, expected_leg);
            assert_eq!(order.leg_side, Some(expected_leg));
            assert_eq!(order.canonical_direction, Some(expected_direction));
        }
    }

    #[test]
    fn conflicting_canonical_and_legacy_private_direction_is_rejected() {
        let error = decode_kalshi_stream(
            1,
            TimestampNs::new(2).unwrap(),
            br#"{
                "type":"fill",
                "sid":13,
                "msg":{
                    "trade_id":"conflict",
                    "order_id":"order-1",
                    "market_ticker":"BTC-MARKET",
                    "outcome_side":"yes",
                    "book_side":"bid",
                    "side":"no",
                    "action":"buy",
                    "yes_price_dollars":"0.410000",
                    "count_fp":"1.000000",
                    "ts_ms":1671899397000
                }
            }"#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("directions disagree"));
    }

    #[test]
    fn user_order_creation_time_is_not_reused_as_update_authority() {
        let event = decode_kalshi_stream(
            1,
            TimestampNs::new(30_000_000).unwrap(),
            br#"{
                "type":"user_order",
                "sid":14,
                "msg":{
                    "order_id":"order-1",
                    "client_order_id":"client-1",
                    "ticker":"BTC-MARKET",
                    "status":"canceled",
                    "side":"yes",
                    "yes_price_dollars":"0.500000",
                    "initial_count_fp":"1.000000",
                    "fill_count_fp":"0.500000",
                    "remaining_count_fp":"0.000000",
                    "created_ts_ms":10
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::UserOrder(order) = event else {
            panic!("expected user order");
        };
        assert_eq!(order.updated_ts_ms, None);
        assert_eq!(order.subaccount, None);
    }

    #[test]
    fn current_market_position_preserves_signed_dollar_fields() {
        let event = decode_kalshi_stream(
            1,
            TimestampNs::new(2).unwrap(),
            br#"{
                "type":"market_position",
                "msg":{
                    "market_ticker":"BTC-MARKET",
                    "position_fp":"-2.500000",
                    "position_cost_dollars":"-1.025000",
                    "realized_pnl_dollars":"-0.125500",
                    "fees_paid_dollars":"0.012500",
                    "position_fee_cost_dollars":"0.007500"
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::MarketPosition(position) = event else {
            panic!("expected position");
        };
        assert_eq!(position.signed_position_micros, -2_500_000);
        assert_eq!(position.position_cost_micros, -1_025_000);
        assert_eq!(position.realized_pnl_micros, -125_500);
        assert_eq!(position.fees_paid_micros, 12_500);
        assert_eq!(position.position_fee_cost_micros, 7_500);
        assert_eq!(position.subaccount, None);
    }

    #[test]
    fn required_subscription_set_covers_execution_and_official_truth() {
        let subscriptions = required_subscriptions("BTC-MARKET").unwrap();
        let encoded = serde_json::to_string(&subscriptions).unwrap();
        for channel in [
            "orderbook_delta",
            "trade",
            "fill",
            "user_orders",
            "market_positions",
            "cfbenchmarks_value",
            "market_lifecycle_v2",
            "pyth_value",
        ] {
            assert!(encoded.contains(channel));
        }
        assert_eq!(
            subscriptions[3]
                .pointer("/params/underlying_tickers/0")
                .and_then(Value::as_str),
            Some("Crypto.BTC/USD")
        );
        assert_eq!(subscriptions[4].get("id").and_then(Value::as_u64), Some(5));
        assert_eq!(
            subscriptions[4]
                .pointer("/params/channels/0")
                .and_then(Value::as_str),
            Some("trade")
        );
        assert!(!subscriptions[0].to_string().contains("\"trade\""));
    }

    #[test]
    fn read_only_subscription_set_captures_siblings_without_private_channels() {
        let subscriptions = read_only_subscriptions(
            "BTC-100",
            &[
                "BTC-90".to_owned(),
                "BTC-110".to_owned(),
                "BTC-100".to_owned(),
            ],
        )
        .unwrap();
        let encoded = serde_json::to_string(&subscriptions).unwrap();
        assert!(encoded.contains("BTC-90"));
        assert!(encoded.contains("BTC-100"));
        assert!(encoded.contains("BTC-110"));
        assert!(encoded.contains("orderbook_delta"));
        assert!(encoded.contains("\"trade\""));
        assert!(!encoded.contains("\"fill\""));
        assert!(!encoded.contains("user_orders"));
        assert!(!encoded.contains("market_positions"));
    }

    #[test]
    fn documented_pyth_value_preserves_decimal_and_source_time() {
        let event = decode_kalshi_stream(
            4,
            TimestampNs::new(5).unwrap(),
            br#"{
                "type":"pyth_value",
                "sid":1,
                "seq":42,
                "msg":{
                    "underlying_ticker":"Crypto.BTC/USD",
                    "value_usd":"64697.12345000",
                    "source_ts_ms":1710000000100,
                    "received_at":1710000000123
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::PythValue(frame) = event else {
            panic!("expected Pyth value");
        };
        assert_eq!(frame.underlying_ticker, "Crypto.BTC/USD");
        assert_eq!(frame.value_usd.mantissa, 6_469_712_345_000);
        assert_eq!(frame.value_usd.scale, 8);
        assert_eq!(frame.source_ts_ms, 1_710_000_000_100);
    }

    #[test]
    fn malformed_optional_pyth_frame_is_lane_local() {
        let event = decode_kalshi_stream(
            4,
            TimestampNs::new(5).unwrap(),
            br#"{"type":"pyth_value","msg":{"underlying_ticker":"Crypto.BTC/USD"}}"#,
        )
        .unwrap();
        let KalshiStreamEvent::OptionalPythDecodeFailure {
            message_type,
            reason,
        } = event
        else {
            panic!("expected lane-local optional Pyth failure");
        };
        assert_eq!(message_type, "pyth_value");
        assert!(reason.contains("source_ts_ms"));
    }

    #[test]
    fn malformed_optional_public_trade_frame_is_lane_local() {
        let event = decode_kalshi_stream(
            5,
            TimestampNs::new(6).unwrap(),
            br#"{
                "type":"trade",
                "sid":5,
                "seq":1,
                "msg":{
                    "trade_id":"broken-trade",
                    "market_ticker":"BTC-MARKET",
                    "count_fp":"1.000000"
                }
            }"#,
        )
        .unwrap();
        let KalshiStreamEvent::OptionalPublicTradeFailure { reason } = event else {
            panic!("expected lane-local optional public-trade failure");
        };
        assert!(reason.contains("price"));
    }
}
