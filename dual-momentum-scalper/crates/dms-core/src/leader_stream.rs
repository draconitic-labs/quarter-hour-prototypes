//! Optional external leader streams.
//!
//! These feeds are never benchmark constituents and never execution truth. Raw bytes
//! are persisted before protocol-specific normalization. Authentication is supplied
//! only by the live service; configuration validation never reads token files.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use std::{io, net::TcpStream};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use dms_domain::{LaneHealth, LaneKind, TimestampNs};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use tungstenite::client::IntoClientRequest;
use tungstenite::http::HeaderValue;
use tungstenite::http::header::AUTHORIZATION;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket, connect};
use url::Url;

use crate::adapters::{LaneHealthTracker, parse_decimal_micros};
use crate::config::LeaderProtocol;
use crate::recorder::{
    CriticalRecorder, JournalPayload, OversizedRawFrameRecord, RawFrameRecord, RecorderError,
    WireEncoding,
};
use crate::transport::FrameProcessingGate;
use crate::transport::{ReceiveClock, RunDisposition, SystemReceiveClock, TransportError};

const ALLTICK_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(8);
const LEADER_READ_POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaderQuoteFrame {
    pub source_id: String,
    pub pair: String,
    pub connection_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub source_sequence: Option<u64>,
    pub source_time_ns: Option<i64>,
    pub bid_price_micros: Option<i64>,
    pub ask_price_micros: Option<i64>,
    pub bid_quantity_micros: Option<i64>,
    pub ask_quantity_micros: Option<i64>,
    pub mid_price_micros: i64,
}

#[derive(Debug, Clone)]
pub enum LeaderConnectionAuthentication {
    None,
    Bearer(String),
    Query { parameter: String, token: String },
}

#[derive(Debug, Error)]
pub enum LeaderStreamError {
    #[error("leader source identity is empty")]
    EmptyIdentity,
    #[error("leader WebSocket endpoint must be an absolute wss URL")]
    InsecureEndpoint,
    #[error("leader stream configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("leader WebSocket request is invalid: {0}")]
    Request(String),
    #[error("leader WebSocket authentication is invalid: {0}")]
    Authentication(String),
    #[error("leader WebSocket transport failed: {0}")]
    WebSocket(#[from] tungstenite::Error),
    #[error("leader subscription JSON failed: {0}")]
    SubscriptionJson(#[from] serde_json::Error),
    #[error("critical leader frame recording failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("leader frame exceeds configured maximum: {actual} > {maximum} bytes")]
    FrameTooLarge { actual: usize, maximum: usize },
    #[error("leader frame schema failed: {0}")]
    Schema(String),
    #[error("leader frame handler failed: {0}")]
    Handler(String),
    #[error("leader receive clock failed: {0}")]
    Clock(String),
}

pub trait LeaderFrameHandler {
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_frame(&mut self, frame: &LeaderQuoteFrame) -> Result<(), Self::Error>;
}

#[derive(Debug, Error)]
pub enum NoLeaderHandlerError {}

#[derive(Debug, Default)]
pub struct NoLeaderHandler;

impl LeaderFrameHandler for NoLeaderHandler {
    type Error = NoLeaderHandlerError;

    fn on_frame(&mut self, _frame: &LeaderQuoteFrame) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[allow(clippy::struct_excessive_bools)]
pub struct LeaderSourceSupervisor<R, H, C = SystemReceiveClock> {
    source_id: String,
    connection_id: String,
    protocol: LeaderProtocol,
    endpoint: Url,
    subscriptions: Vec<Value>,
    pair: String,
    authentication: LeaderConnectionAuthentication,
    pyth_price_feed_id: Option<u64>,
    pyth_price_exponent: Option<i8>,
    maximum_frame_bytes: usize,
    recorder: R,
    handler: H,
    clock: C,
    receive_sequence: u64,
    session_number: u64,
    active_connection_id: String,
    health: LaneHealthTracker,
    processing_gate: Option<FrameProcessingGate>,
}

impl<R, H> LeaderSourceSupervisor<R, H, SystemReceiveClock>
where
    R: CriticalRecorder,
    H: LeaderFrameHandler,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new_system_clock(
        source_id: String,
        connection_id: String,
        protocol: LeaderProtocol,
        endpoint: Url,
        subscriptions: Vec<Value>,
        pair: String,
        authentication: LeaderConnectionAuthentication,
        pyth_price_feed_id: Option<u64>,
        pyth_price_exponent: Option<i8>,
        maximum_frame_bytes: usize,
        recovery_valid_frames: u64,
        recorder: R,
        handler: H,
        now: TimestampNs,
    ) -> Result<Self, LeaderStreamError> {
        Self::new(
            source_id,
            connection_id,
            protocol,
            endpoint,
            subscriptions,
            pair,
            authentication,
            pyth_price_feed_id,
            pyth_price_exponent,
            maximum_frame_bytes,
            recovery_valid_frames,
            recorder,
            handler,
            SystemReceiveClock,
            now,
        )
    }
}

impl<R, H, C> LeaderSourceSupervisor<R, H, C>
where
    R: CriticalRecorder,
    H: LeaderFrameHandler,
    C: ReceiveClock,
{
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        source_id: String,
        connection_id: String,
        protocol: LeaderProtocol,
        endpoint: Url,
        subscriptions: Vec<Value>,
        pair: String,
        authentication: LeaderConnectionAuthentication,
        pyth_price_feed_id: Option<u64>,
        pyth_price_exponent: Option<i8>,
        maximum_frame_bytes: usize,
        recovery_valid_frames: u64,
        recorder: R,
        handler: H,
        clock: C,
        now: TimestampNs,
    ) -> Result<Self, LeaderStreamError> {
        if source_id.trim().is_empty() || connection_id.trim().is_empty() || pair.trim().is_empty()
        {
            return Err(LeaderStreamError::EmptyIdentity);
        }
        if endpoint.scheme() != "wss" || endpoint.host_str().is_none() {
            return Err(LeaderStreamError::InsecureEndpoint);
        }
        if subscriptions.is_empty() || maximum_frame_bytes == 0 {
            return Err(LeaderStreamError::InvalidConfig(
                "subscriptions and maximum frame bytes must be nonzero",
            ));
        }
        let active_connection_id = connection_id.clone();
        Ok(Self {
            health: LaneHealthTracker::new(
                LaneKind::Leader,
                source_id.clone(),
                recovery_valid_frames,
                now,
            ),
            source_id,
            connection_id,
            protocol,
            endpoint,
            subscriptions,
            pair,
            authentication,
            pyth_price_feed_id,
            pyth_price_exponent,
            maximum_frame_bytes,
            recorder,
            handler,
            clock,
            receive_sequence: 0,
            session_number: 0,
            active_connection_id,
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
    ) -> Result<RunDisposition, LeaderStreamError> {
        let result = self.run_once_inner(stop);
        if let Err(error) = &result
            && !matches!(
                error,
                LeaderStreamError::Recorder(_)
                    | LeaderStreamError::Handler(_)
                    | LeaderStreamError::Clock(_)
            )
            && let Ok(now) = self.clock.now()
        {
            self.health
                .observe_failure(now, leader_transport_failure_code(error).to_owned());
        }
        result
    }

    fn run_once_inner(
        &mut self,
        stop: &Arc<AtomicBool>,
    ) -> Result<RunDisposition, LeaderStreamError> {
        self.session_number = self.session_number.saturating_add(1);
        self.active_connection_id = format!("{}#{}", self.connection_id, self.session_number);
        let mut endpoint = self.endpoint.clone();
        if let LeaderConnectionAuthentication::Query { parameter, token } = &self.authentication {
            endpoint.query_pairs_mut().append_pair(parameter, token);
        }
        let mut request = endpoint
            .as_str()
            .into_client_request()
            .map_err(|error| LeaderStreamError::Request(error.to_string()))?;
        if let LeaderConnectionAuthentication::Bearer(token) = &self.authentication {
            request.headers_mut().insert(
                AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {token}"))
                    .map_err(|error| LeaderStreamError::Authentication(error.to_string()))?,
            );
        }
        let (mut socket, _) = connect(request)?;
        set_leader_read_timeout(&mut socket, LEADER_READ_POLL_INTERVAL)?;
        for subscription in &self.subscriptions {
            socket.send(Message::Text(serde_json::to_string(subscription)?.into()))?;
        }
        let mut last_alltick_heartbeat = Instant::now();
        while !stop.load(Ordering::Acquire) {
            let message = match socket.read() {
                Ok(message) => Some(message),
                Err(error) if is_read_poll_timeout(&error) => None,
                Err(error) => return Err(error.into()),
            };
            if let Some(message) = message {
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
            if self.protocol == LeaderProtocol::AllTick
                && last_alltick_heartbeat.elapsed() >= ALLTICK_HEARTBEAT_INTERVAL
            {
                socket.send(Message::Text(
                    serde_json::json!({
                        "cmd_id": 22000,
                        "seq_id": self.receive_sequence,
                        "trace": "dms-heartbeat",
                        "data": {}
                    })
                    .to_string()
                    .into(),
                ))?;
                last_alltick_heartbeat = Instant::now();
            }
        }
        socket.close(None)?;
        Ok(RunDisposition::Stopped)
    }

    pub fn process_wire_frame(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<Option<LeaderQuoteFrame>, LeaderStreamError> {
        let processing_gate = self.processing_gate.clone();
        let _processing_guard = processing_gate
            .as_ref()
            .map(|gate| {
                gate.lock().map_err(|_| {
                    LeaderStreamError::Handler("frame processing gate was poisoned".to_owned())
                })
            })
            .transpose()?;
        self.process_wire_frame_ordered(encoding, payload)
    }

    fn process_wire_frame_ordered(
        &mut self,
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<Option<LeaderQuoteFrame>, LeaderStreamError> {
        let now = self
            .clock
            .now()
            .map_err(|error| LeaderStreamError::Clock(error.to_string()))?;
        let receive_sequence = self.receive_sequence;
        if payload.len() > self.maximum_frame_bytes {
            self.recorder.append(
                now,
                JournalPayload::OversizedRawFrame(OversizedRawFrameRecord {
                    source_id: self.source_id.clone(),
                    connection_id: self.active_connection_id.clone(),
                    receive_sequence,
                    received_at: now,
                    wire_encoding: encoding,
                    payload_bytes: payload.len(),
                    payload_sha256: format!("{:x}", Sha256::digest(payload)),
                }),
            )?;
            self.receive_sequence = self.receive_sequence.saturating_add(1);
            self.health.observe_failure(
                now,
                format!(
                    "frame size {} exceeded {}",
                    payload.len(),
                    self.maximum_frame_bytes
                ),
            );
            return Err(LeaderStreamError::FrameTooLarge {
                actual: payload.len(),
                maximum: self.maximum_frame_bytes,
            });
        }
        let received_at = now;
        self.recorder.append(
            received_at,
            JournalPayload::RawFrame(RawFrameRecord {
                source_id: self.source_id.clone(),
                connection_id: self.active_connection_id.clone(),
                receive_sequence,
                received_at,
                wire_encoding: encoding,
                payload_base64: BASE64.encode(payload),
            }),
        )?;
        self.receive_sequence = self.receive_sequence.saturating_add(1);
        let decoded = decode_leader_frame(
            self.protocol,
            &self.source_id,
            &self.pair,
            &self.active_connection_id,
            receive_sequence,
            received_at,
            self.pyth_price_feed_id,
            self.pyth_price_exponent,
            payload,
        );
        let frame = match decoded {
            Ok(frame) => frame,
            Err(error) => {
                self.health.observe_failure(received_at, error.to_string());
                self.recorder.append(
                    received_at,
                    JournalPayload::HealthChange(serde_json::json!({
                        "source_id": self.source_id,
                        "connection_id": self.active_connection_id,
                        "source_receive_sequence": receive_sequence,
                        "status": "degraded",
                        "reason": error.to_string()
                    })),
                )?;
                return Err(error);
            }
        };
        if let Some(frame) = frame.as_ref() {
            self.handler
                .on_frame(frame)
                .map_err(|error| LeaderStreamError::Handler(error.to_string()))?;
            self.health.observe_success(received_at, 0.0);
        }
        Ok(frame)
    }

    #[must_use]
    pub fn lane_health(&self, now: TimestampNs) -> LaneHealth {
        self.health.snapshot(now)
    }
}

fn set_leader_read_timeout(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    timeout: Duration,
) -> Result<(), LeaderStreamError> {
    let result = match socket.get_mut() {
        MaybeTlsStream::Plain(stream) => stream.set_read_timeout(Some(timeout)),
        MaybeTlsStream::Rustls(stream) => stream.sock.set_read_timeout(Some(timeout)),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported leader TLS transport",
        )),
    };
    result.map_err(|error| LeaderStreamError::WebSocket(tungstenite::Error::Io(error)))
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

#[allow(clippy::too_many_arguments)]
pub fn decode_leader_frame(
    protocol: LeaderProtocol,
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    pyth_price_feed_id: Option<u64>,
    pyth_price_exponent: Option<i8>,
    payload: &[u8],
) -> Result<Option<LeaderQuoteFrame>, LeaderStreamError> {
    let value: Value = serde_json::from_slice(payload)?;
    match protocol {
        LeaderProtocol::PythPro => decode_pyth(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            pyth_price_feed_id
                .ok_or(LeaderStreamError::InvalidConfig("Pyth feed ID is missing"))?,
            pyth_price_exponent.ok_or(LeaderStreamError::InvalidConfig(
                "Pyth price exponent is missing",
            ))?,
            &value,
        ),
        LeaderProtocol::AllTick => decode_alltick(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        LeaderProtocol::BinanceSpot => decode_binance(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
        LeaderProtocol::GeminiSpot => decode_gemini(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            &value,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_pyth(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    feed_id: u64,
    exponent: i8,
    value: &Value,
) -> Result<Option<LeaderQuoteFrame>, LeaderStreamError> {
    if value.get("type").and_then(Value::as_str) != Some("streamUpdated") {
        return Ok(None);
    }
    let feeds = value
        .pointer("/parsed/priceFeeds")
        .and_then(Value::as_array)
        .ok_or_else(|| LeaderStreamError::Schema("Pyth priceFeeds are missing".to_owned()))?;
    let Some(feed) = feeds
        .iter()
        .find(|feed| value_u64(feed.get("priceFeedId")) == Some(feed_id))
    else {
        return Ok(None);
    };
    let price = value_i128(feed.get("price"), "Pyth price")?;
    let bid = optional_i128(feed.get("bestBidPrice"))?;
    let ask = optional_i128(feed.get("bestAskPrice"))?;
    let mid_raw = match (bid, ask) {
        (Some(bid), Some(ask)) if bid <= ask => midpoint_i128(bid, ask)?,
        (Some(_), Some(_)) => {
            return Err(LeaderStreamError::Schema(
                "Pyth best bid exceeds best ask".to_owned(),
            ));
        }
        _ => price,
    };
    let source_time_us = value_i64(feed.get("feedUpdateTimestamp"))
        .or_else(|| value_i64(value.pointer("/parsed/timestampUs")));
    if source_time_us.is_some_and(|timestamp| timestamp < 0) {
        return Err(LeaderStreamError::Schema(
            "Pyth source timestamp must be non-negative".to_owned(),
        ));
    }
    Ok(Some(LeaderQuoteFrame {
        source_id: source_id.to_owned(),
        pair: pair.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        // Pyth sends the same logical update over every redundant endpoint.
        // The source timestamp is shared across those transports; the local
        // subscription ID is not and therefore cannot deduplicate them.
        source_sequence: source_time_us.and_then(|time| u64::try_from(time).ok()),
        source_time_ns: source_time_us.and_then(|time| time.checked_mul(1_000)),
        bid_price_micros: bid
            .map(|raw| exponent_to_micros(raw, exponent))
            .transpose()?,
        ask_price_micros: ask
            .map(|raw| exponent_to_micros(raw, exponent))
            .transpose()?,
        bid_quantity_micros: None,
        ask_quantity_micros: None,
        mid_price_micros: exponent_to_micros(mid_raw, exponent)?,
    }))
}

fn decode_alltick(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Option<LeaderQuoteFrame>, LeaderStreamError> {
    if value_u64(value.get("cmd_id")) != Some(22_999) {
        return Ok(None);
    }
    let data = value
        .get("data")
        .ok_or_else(|| LeaderStreamError::Schema("AllTick data are missing".to_owned()))?;
    if data.get("code").and_then(Value::as_str) != Some(pair) {
        return Ok(None);
    }
    let bid = first_price_micros(data.get("bids"), "AllTick bids")?;
    let ask = first_price_micros(data.get("asks"), "AllTick asks")?;
    if bid > ask {
        return Err(LeaderStreamError::Schema(
            "AllTick best bid exceeds best ask".to_owned(),
        ));
    }
    let tick_time = value_i64(data.get("tick_time"));
    let source_time_ns = tick_time.and_then(|time| {
        if time >= 1_000_000_000_000 {
            time.checked_mul(1_000_000)
        } else {
            time.checked_mul(1_000_000_000)
        }
    });
    Ok(Some(LeaderQuoteFrame {
        source_id: source_id.to_owned(),
        pair: pair.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        source_sequence: value_u64(data.get("seq")),
        source_time_ns,
        bid_price_micros: Some(bid),
        ask_price_micros: Some(ask),
        bid_quantity_micros: first_quantity_micros(data.get("bids"))?,
        ask_quantity_micros: first_quantity_micros(data.get("asks"))?,
        mid_price_micros: midpoint_i64(bid, ask)?,
    }))
}

fn decode_binance(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Option<LeaderQuoteFrame>, LeaderStreamError> {
    let data = value.get("data").unwrap_or(value);
    if data.get("s").and_then(Value::as_str) != Some(pair) {
        return Ok(None);
    }
    let bid = decimal_string_micros(data.get("b"), "Binance bid")?;
    let ask = decimal_string_micros(data.get("a"), "Binance ask")?;
    if bid > ask {
        return Err(LeaderStreamError::Schema(
            "Binance best bid exceeds best ask".to_owned(),
        ));
    }
    Ok(Some(LeaderQuoteFrame {
        source_id: source_id.to_owned(),
        pair: pair.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        source_sequence: value_u64(data.get("u")),
        source_time_ns: value_i64(data.get("E")).and_then(|time| time.checked_mul(1_000_000)),
        bid_price_micros: Some(bid),
        ask_price_micros: Some(ask),
        bid_quantity_micros: optional_decimal_string_micros(data.get("B"), "Binance bid quantity")?,
        ask_quantity_micros: optional_decimal_string_micros(data.get("A"), "Binance ask quantity")?,
        mid_price_micros: midpoint_i64(bid, ask)?,
    }))
}

fn decode_gemini(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    value: &Value,
) -> Result<Option<LeaderQuoteFrame>, LeaderStreamError> {
    if value.get("status").is_some() || value.get("result").is_some() {
        return Ok(None);
    }
    let Some(symbol) = value.get("s").and_then(Value::as_str) else {
        return Ok(None);
    };
    if !symbol.eq_ignore_ascii_case(pair) {
        return Ok(None);
    }
    let bid = decimal_string_micros(value.get("b"), "Gemini bid")?;
    let ask = decimal_string_micros(value.get("a"), "Gemini ask")?;
    if bid > ask {
        return Err(LeaderStreamError::Schema(
            "Gemini best bid exceeds best ask".to_owned(),
        ));
    }
    let source_time_ns = value_i64(value.get("E"));
    if source_time_ns.is_some_and(|time| time < 0) {
        return Err(LeaderStreamError::Schema(
            "Gemini source timestamp must be non-negative".to_owned(),
        ));
    }
    Ok(Some(LeaderQuoteFrame {
        source_id: source_id.to_owned(),
        pair: pair.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        source_sequence: value_u64(value.get("u")),
        source_time_ns,
        bid_price_micros: Some(bid),
        ask_price_micros: Some(ask),
        bid_quantity_micros: optional_decimal_string_micros(value.get("B"), "Gemini bid quantity")?,
        ask_quantity_micros: optional_decimal_string_micros(value.get("A"), "Gemini ask quantity")?,
        mid_price_micros: midpoint_i64(bid, ask)?,
    }))
}

fn first_quantity_micros(levels: Option<&Value>) -> Result<Option<i64>, LeaderStreamError> {
    let Some(level) = levels
        .and_then(Value::as_array)
        .and_then(|levels| levels.first())
    else {
        return Ok(None);
    };
    let quantity = level
        .get("volume")
        .or_else(|| level.get("quantity"))
        .or_else(|| level.get("qty"));
    optional_decimal_string_micros(quantity, "leader quantity")
}

fn optional_decimal_string_micros(
    value: Option<&Value>,
    field: &'static str,
) -> Result<Option<i64>, LeaderStreamError> {
    value
        .map(|value| decimal_string_micros(Some(value), field))
        .transpose()
}

fn first_price_micros(
    levels: Option<&Value>,
    field: &'static str,
) -> Result<i64, LeaderStreamError> {
    let level = levels
        .and_then(Value::as_array)
        .and_then(|levels| levels.first())
        .ok_or_else(|| LeaderStreamError::Schema(format!("{field} are missing")))?;
    decimal_string_micros(level.get("price"), field)
}

fn decimal_string_micros(
    value: Option<&Value>,
    field: &'static str,
) -> Result<i64, LeaderStreamError> {
    let text = value
        .and_then(Value::as_str)
        .ok_or_else(|| LeaderStreamError::Schema(format!("{field} is missing")))?;
    parse_decimal_micros(text).map_err(|error| LeaderStreamError::Schema(error.to_string()))
}

fn value_i128(value: Option<&Value>, field: &'static str) -> Result<i128, LeaderStreamError> {
    let parsed = value
        .and_then(|value| {
            value
                .as_i64()
                .map(i128::from)
                .or_else(|| value.as_u64().map(i128::from))
                .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
        })
        .ok_or_else(|| LeaderStreamError::Schema(format!("{field} is missing")))?;
    if parsed <= 0 {
        return Err(LeaderStreamError::Schema(format!(
            "{field} must be positive"
        )));
    }
    Ok(parsed)
}

fn optional_i128(value: Option<&Value>) -> Result<Option<i128>, LeaderStreamError> {
    value
        .map(|value| value_i128(Some(value), "optional Pyth price"))
        .transpose()
}

fn value_i64(value: Option<&Value>) -> Option<i64> {
    value.and_then(|value| {
        value
            .as_i64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
    })
}

fn value_u64(value: Option<&Value>) -> Option<u64> {
    value.and_then(|value| {
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
    })
}

fn exponent_to_micros(raw: i128, exponent: i8) -> Result<i64, LeaderStreamError> {
    let shift = i16::from(exponent) + 6;
    let micros = if shift >= 0 {
        let multiplier = 10_i128
            .checked_pow(u32::try_from(shift).expect("non-negative shift"))
            .ok_or_else(|| LeaderStreamError::Schema("Pyth exponent exceeds range".to_owned()))?;
        raw.checked_mul(multiplier)
            .ok_or_else(|| LeaderStreamError::Schema("Pyth price overflow".to_owned()))?
    } else {
        let divisor = 10_i128
            .checked_pow(u32::try_from(-shift).expect("positive divisor shift"))
            .ok_or_else(|| LeaderStreamError::Schema("Pyth exponent exceeds range".to_owned()))?;
        let quotient = raw / divisor;
        let remainder = raw % divisor;
        quotient + i128::from(remainder.saturating_mul(2) >= divisor)
    };
    i64::try_from(micros)
        .map_err(|_| LeaderStreamError::Schema("Pyth price exceeds fixed-point range".to_owned()))
}

const fn leader_transport_failure_code(error: &LeaderStreamError) -> &'static str {
    match error {
        LeaderStreamError::EmptyIdentity
        | LeaderStreamError::InsecureEndpoint
        | LeaderStreamError::InvalidConfig(_) => "leader_configuration_failure",
        LeaderStreamError::Request(_) | LeaderStreamError::Authentication(_) => {
            "leader_authentication_failure"
        }
        LeaderStreamError::WebSocket(_) => "leader_websocket_failure",
        LeaderStreamError::SubscriptionJson(_) => "leader_subscription_failure",
        LeaderStreamError::Recorder(_) => "leader_recorder_failure",
        LeaderStreamError::FrameTooLarge { .. } => "leader_oversized_frame",
        LeaderStreamError::Schema(_) => "leader_schema_failure",
        LeaderStreamError::Handler(_) => "leader_handler_failure",
        LeaderStreamError::Clock(_) => "leader_clock_failure",
    }
}

fn midpoint_i128(left: i128, right: i128) -> Result<i128, LeaderStreamError> {
    left.checked_add(right)
        .map(|sum| sum / 2)
        .ok_or_else(|| LeaderStreamError::Schema("leader midpoint overflow".to_owned()))
}

fn midpoint_i64(left: i64, right: i64) -> Result<i64, LeaderStreamError> {
    left.checked_add(right)
        .map(|sum| sum / 2)
        .ok_or_else(|| LeaderStreamError::Schema("leader midpoint overflow".to_owned()))
}

impl From<TransportError> for LeaderStreamError {
    fn from(error: TransportError) -> Self {
        Self::Clock(error.to_string())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use crate::recorder::{JournalEnvelope, RecorderError};

    use super::*;

    #[derive(Debug)]
    struct FixedClock {
        values: VecDeque<TimestampNs>,
    }

    impl ReceiveClock for FixedClock {
        fn now(&self) -> Result<TimestampNs, TransportError> {
            self.values
                .front()
                .copied()
                .ok_or_else(|| TransportError::Clock("fixed clock exhausted".to_owned()))
        }
    }

    #[derive(Debug, Default)]
    struct MemoryRecorder {
        records: Vec<JournalPayload>,
    }

    impl CriticalRecorder for MemoryRecorder {
        fn append(
            &mut self,
            recorded_at: TimestampNs,
            payload: JournalPayload,
        ) -> Result<JournalEnvelope, RecorderError> {
            self.records.push(payload.clone());
            Ok(JournalEnvelope {
                journal_sequence: self.records.len() as u64 - 1,
                recorded_at,
                previous_hash: String::new(),
                payload_hash: String::new(),
                payload,
            })
        }
    }

    #[test]
    fn pyth_btc_bbo_is_normalized_with_declared_exponent() {
        let frame = decode_leader_frame(
            LeaderProtocol::PythPro,
            "pyth",
            "Crypto.BTC/USD",
            "primary",
            4,
            TimestampNs::new(5).unwrap(),
            Some(1),
            Some(-8),
            br#"{
                "type":"streamUpdated",
                "subscriptionId":1,
                "parsed":{
                    "timestampUs":"1730986152400000",
                    "priceFeeds":[{
                        "priceFeedId":1,
                        "price":"1006900000000",
                        "bestBidPrice":"1006800000000",
                        "bestAskPrice":"1007000000000",
                        "feedUpdateTimestamp":"1730986152400000"
                    }]
                }
            }"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(frame.mid_price_micros, 10_069_000_000);
        assert_eq!(frame.bid_price_micros, Some(10_068_000_000));
        assert_eq!(frame.ask_price_micros, Some(10_070_000_000));
        assert_eq!(frame.source_time_ns, Some(1_730_986_152_400_000_000));
    }

    #[test]
    fn alltick_depth_and_seconds_timestamp_are_normalized() {
        let frame = decode_leader_frame(
            LeaderProtocol::AllTick,
            "alltick",
            "BTCUSDT",
            "trial",
            2,
            TimestampNs::new(3).unwrap(),
            None,
            None,
            br#"{
                "cmd_id":22999,
                "data":{
                    "code":"BTCUSDT",
                    "seq":1605509068000001,
                    "tick_time":1605509068,
                    "bids":[{"price":"64697.10","volume":"1.2"}],
                    "asks":[{"price":"64697.30","volume":"2.3"}]
                }
            }"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(frame.mid_price_micros, 64_697_200_000);
        assert_eq!(frame.source_time_ns, Some(1_605_509_068_000_000_000));
        assert_eq!(frame.bid_quantity_micros, Some(1_200_000));
        assert_eq!(frame.ask_quantity_micros, Some(2_300_000));
    }

    #[test]
    fn binance_book_ticker_is_exact_and_pair_checked() {
        let frame = decode_leader_frame(
            LeaderProtocol::BinanceSpot,
            "binance",
            "BTCUSDT",
            "public",
            7,
            TimestampNs::new(8).unwrap(),
            None,
            None,
            br#"{
                "u":400900217,
                "s":"BTCUSDT",
                "b":"64697.100000",
                "B":"1.25",
                "a":"64697.300000",
                "A":"2.50"
            }"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(frame.mid_price_micros, 64_697_200_000);
        assert_eq!(frame.source_sequence, Some(400_900_217));
    }

    #[test]
    fn gemini_book_ticker_preserves_nanosecond_time_and_depth() {
        let frame = decode_leader_frame(
            LeaderProtocol::GeminiSpot,
            "gemini-book-ticker",
            "BTCUSD",
            "public",
            8,
            TimestampNs::new(1_751_508_438_600_117_200).unwrap(),
            None,
            None,
            br#"{
                "u":1751505576085,
                "E":1751508438600117161,
                "s":"BTCUSD",
                "b":"64697.100000",
                "B":"1.25",
                "a":"64697.300000",
                "A":"2.50",
                "c":"64697.20",
                "C":"0.01"
            }"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(frame.mid_price_micros, 64_697_200_000);
        assert_eq!(frame.source_sequence, Some(1_751_505_576_085));
        assert_eq!(frame.source_time_ns, Some(1_751_508_438_600_117_161));
        assert_eq!(frame.bid_quantity_micros, Some(1_250_000));
        assert_eq!(frame.ask_quantity_micros, Some(2_500_000));
    }

    #[test]
    fn raw_frame_is_recorded_before_optional_ack_is_ignored() {
        let mut supervisor = LeaderSourceSupervisor::new(
            "binance".to_owned(),
            "public".to_owned(),
            LeaderProtocol::BinanceSpot,
            Url::parse("wss://example.invalid").unwrap(),
            vec![serde_json::json!({"method":"SUBSCRIBE"})],
            "BTCUSDT".to_owned(),
            LeaderConnectionAuthentication::None,
            None,
            None,
            4_096,
            1,
            MemoryRecorder::default(),
            NoLeaderHandler,
            FixedClock {
                values: VecDeque::from([TimestampNs::new(10).unwrap()]),
            },
            TimestampNs::new(1).unwrap(),
        )
        .unwrap();
        let result = supervisor
            .process_wire_frame(WireEncoding::TextUtf8, br#"{"result":null,"id":1}"#)
            .unwrap();
        assert!(result.is_none());
        assert_eq!(supervisor.recorder.records.len(), 1);
    }

    #[test]
    fn oversized_frame_records_bounded_identity_before_rejection() {
        let mut supervisor = LeaderSourceSupervisor::new(
            "binance".to_owned(),
            "public".to_owned(),
            LeaderProtocol::BinanceSpot,
            Url::parse("wss://example.invalid").unwrap(),
            vec![serde_json::json!({"method":"SUBSCRIBE"})],
            "BTCUSDT".to_owned(),
            LeaderConnectionAuthentication::None,
            None,
            None,
            4,
            1,
            MemoryRecorder::default(),
            NoLeaderHandler,
            FixedClock {
                values: VecDeque::from([TimestampNs::new(10).unwrap()]),
            },
            TimestampNs::new(1).unwrap(),
        )
        .unwrap();
        let error = supervisor
            .process_wire_frame(WireEncoding::Binary, b"12345")
            .expect_err("oversized frame");
        assert!(matches!(
            error,
            LeaderStreamError::FrameTooLarge {
                actual: 5,
                maximum: 4
            }
        ));
        let JournalPayload::OversizedRawFrame(record) = &supervisor.recorder.records[0] else {
            panic!("bounded oversized-frame evidence must be first");
        };
        assert_eq!(record.payload_bytes, 5);
        assert_eq!(record.payload_sha256.len(), 64);
        assert_eq!(supervisor.receive_sequence, 1);
    }

    #[test]
    fn extreme_pyth_exponents_fail_without_panicking() {
        assert!(matches!(
            exponent_to_micros(1, i8::MAX),
            Err(LeaderStreamError::Schema(_))
        ));
        assert!(matches!(
            exponent_to_micros(1, i8::MIN),
            Err(LeaderStreamError::Schema(_))
        ));
    }

    #[test]
    fn socket_read_poll_timeouts_are_retriable() {
        for kind in [io::ErrorKind::WouldBlock, io::ErrorKind::TimedOut] {
            let error = tungstenite::Error::Io(io::Error::from(kind));
            assert!(is_read_poll_timeout(&error));
        }
        let error = tungstenite::Error::Io(io::Error::from(io::ErrorKind::ConnectionReset));
        assert!(!is_read_poll_timeout(&error));
    }
}
