//! Authenticated Kalshi WebSocket stream and exact message normalization.
//!
//! The stream is inert until `run_once` is called. Credentials can only be created through
//! the retained-writer-lease path in [`crate::kalshi`]. Every received payload is appended
//! to the critical journal before parsing or dispatch.

use std::collections::BTreeMap;
use std::io;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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
    pub matching_engine_ts_ms: i64,
    pub post_position_micros: Option<i64>,
    pub subaccount: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiUserOrder {
    pub exchange_order_id: String,
    pub client_order_id: String,
    pub market_ticker: String,
    pub status: String,
    pub side: Side,
    pub price: PriceMicros,
    pub initial: CountMicros,
    pub filled: CountMicros,
    pub remaining: CountMicros,
    pub updated_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KalshiMarketPosition {
    pub market_ticker: String,
    pub signed_position_micros: i64,
    pub position_cost_micros: i64,
    pub realized_pnl_micros: i64,
    pub fees_paid_micros: i64,
    pub position_fee_cost_micros: i64,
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
    Fill(KalshiPrivateFill),
    UserOrder(KalshiUserOrder),
    OfficialBenchmark(OfficialBenchmarkFrame),
    PythValue(KalshiPythValue),
    PythUnderlyingList(KalshiPythUnderlyingList),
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
        })
    }

    #[must_use]
    pub fn with_processing_gate(mut self, gate: FrameProcessingGate) -> Self {
        self.processing_gate = Some(gate);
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
        let (mut socket, _) = connect(request)?;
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
        let decoded = decode_kalshi_envelope(receive_sequence, received_at, payload)?;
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
            return Err(error);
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
                "market_tickers": market_tickers,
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
                no_bids: decode_book_levels(message.get("no_dollars_fp"))?,
            },
        )),
        "orderbook_delta" => Ok(KalshiStreamEvent::OrderbookDelta(KalshiOrderbookDelta {
            market_ticker: required_string(message, "market_ticker")?,
            subscription_id: required_u64(&value, "sid")?,
            stream_sequence: required_u64(&value, "seq")?,
            side: parse_side(message.get("side"))?,
            price: parse_price(message.get("price_dollars"))?,
            quantity_delta_micros: parse_signed_decimal(message.get("delta_fp"), "delta_fp")?,
            matching_engine_ts_ms: optional_i64(message.get("ts_ms")),
        })),
        "fill" => Ok(KalshiStreamEvent::Fill(KalshiPrivateFill {
            trade_id: required_string(message, "trade_id")?,
            exchange_order_id: required_string(message, "order_id")?,
            market_ticker: required_string(message, "market_ticker")?,
            side: parse_side(message.get("side"))?,
            action: required_string(message, "action")?,
            price: parse_price(message.get("yes_price_dollars"))?,
            quantity: parse_count(message.get("count_fp"), "count_fp")?,
            fee_micros: message
                .get("fee_cost")
                .map(|fee| parse_signed_decimal(Some(fee), "fee_cost"))
                .transpose()?
                .unwrap_or_default(),
            matching_engine_ts_ms: optional_i64(message.get("ts_ms"))
                .ok_or_else(|| KalshiStreamError::Schema("fill.ts_ms is missing".to_owned()))?,
            post_position_micros: message
                .get("post_position_fp")
                .map(|position| parse_signed_decimal(Some(position), "post_position_fp"))
                .transpose()?,
            subaccount: message
                .get("subaccount")
                .and_then(Value::as_u64)
                .map(u32::try_from)
                .transpose()
                .map_err(|error| KalshiStreamError::Schema(error.to_string()))?,
        })),
        "user_order" => Ok(KalshiStreamEvent::UserOrder(KalshiUserOrder {
            exchange_order_id: required_string(message, "order_id")?,
            client_order_id: required_string(message, "client_order_id")?,
            market_ticker: required_string(message, "ticker")?,
            status: required_string(message, "status")?,
            side: parse_side(message.get("side"))?,
            price: parse_price(message.get("yes_price_dollars"))?,
            initial: parse_count(message.get("initial_count_fp"), "initial_count_fp")?,
            filled: parse_count(message.get("fill_count_fp"), "fill_count_fp")?,
            remaining: parse_count(message.get("remaining_count_fp"), "remaining_count_fp")?,
            updated_ts_ms: optional_i64(message.get("last_updated_ts_ms"))
                .or_else(|| optional_i64(message.get("created_ts_ms"))),
        })),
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
    }

    #[test]
    fn required_subscription_set_covers_execution_and_official_truth() {
        let subscriptions = required_subscriptions("BTC-MARKET").unwrap();
        let encoded = serde_json::to_string(&subscriptions).unwrap();
        for channel in [
            "orderbook_delta",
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
}
