//! Public prediction-market probability stream.
//!
//! Gemini prediction instruments rotate, so each session discovers currently
//! active instruments before subscribing. Discovery responses and WebSocket
//! frames are recorded byte-for-byte before validation. These probability books
//! enter only the typed prediction-market lane; they never become BTC/USD
//! constituents, price leaders, or official settlement observations.

use std::collections::BTreeSet;
use std::io;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::NaiveDateTime;
use dms_domain::TimestampNs;
use dms_math::PredictionDirection;
use reqwest::blocking::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tungstenite::stream::MaybeTlsStream;
use tungstenite::{Message, WebSocket, connect};

use crate::config::GeminiPredictionReferenceConfig;
use crate::recorder::{
    CriticalRecorder, JournalPayload, OversizedRawFrameRecord, RawFrameRecord, RecorderError,
    WireEncoding,
};
use crate::transport::FrameProcessingGate;

const READ_POLL_INTERVAL: Duration = Duration::from_millis(250);
const SOURCE_ID: &str = "gemini-predictions-btc-public";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredictionRunDisposition {
    Stopped,
    RemoteClosed,
    DiscoveryRefreshDue,
}

#[derive(Debug, Error)]
pub enum PredictionStreamError {
    #[error("prediction discovery request failed: {0}")]
    Discovery(#[from] reqwest::Error),
    #[error("prediction discovery returned HTTP {0}")]
    DiscoveryStatus(reqwest::StatusCode),
    #[error("prediction discovery schema failed: {0}")]
    DiscoverySchema(String),
    #[error("prediction stream configuration is invalid: {0}")]
    InvalidConfig(&'static str),
    #[error("prediction WebSocket transport failed: {0}")]
    WebSocket(#[from] tungstenite::Error),
    #[error("prediction JSON failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("prediction frame schema failed: {0}")]
    FrameSchema(String),
    #[error("prediction frame handler failed: {0}")]
    Handler(String),
    #[error("critical prediction recording failed: {0}")]
    Recorder(#[from] RecorderError),
    #[error("prediction payload exceeds configured maximum: {actual} > {maximum} bytes")]
    PayloadTooLarge { actual: usize, maximum: usize },
    #[error("prediction clock failed: {0}")]
    Clock(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PredictionBookFrame {
    pub source_id: String,
    #[serde(default)]
    pub correlation_tag: String,
    pub connection_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub source_sequence: Option<u64>,
    pub source_time_ns: Option<i64>,
    pub instrument: String,
    pub direction: PredictionDirection,
    pub horizon_ns: i64,
    pub expiry_ns: i64,
    pub strike_micros: Option<i64>,
    pub bid_probability_micros: Option<i64>,
    pub ask_probability_micros: Option<i64>,
    pub bid_quantity_micros: Option<i64>,
    pub ask_quantity_micros: Option<i64>,
}

pub trait PredictionBookHandler {
    type Error: std::error::Error + Send + Sync + 'static;

    fn on_frame(&mut self, frame: &PredictionBookFrame) -> Result<(), Self::Error>;
}

pub struct GeminiPredictionReferenceSupervisor<R, H> {
    config: GeminiPredictionReferenceConfig,
    client: Client,
    recorder: R,
    handler: H,
    receive_sequence: u64,
    session_number: u64,
    processing_gate: Option<FrameProcessingGate>,
}

impl<R, H> GeminiPredictionReferenceSupervisor<R, H>
where
    R: CriticalRecorder,
    H: PredictionBookHandler,
{
    pub fn new(
        config: GeminiPredictionReferenceConfig,
        recorder: R,
        handler: H,
    ) -> Result<Self, PredictionStreamError> {
        if config.discovery_url.scheme() != "https"
            || config.discovery_url.host_str().is_none()
            || config.websocket.scheme() != "wss"
            || config.websocket.host_str().is_none()
            || config.instrument_symbol_prefixes.is_empty()
            || config.stream_suffix != "bookTicker"
        {
            return Err(PredictionStreamError::InvalidConfig(
                "secure endpoints, instrument prefixes, and the symbol-bearing bookTicker stream are required",
            ));
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_nanos(config.request_timeout_ns.get()))
            .build()?;
        Ok(Self {
            config,
            client,
            recorder,
            handler,
            receive_sequence: 0,
            session_number: 0,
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
    ) -> Result<PredictionRunDisposition, PredictionStreamError> {
        self.session_number = self.session_number.saturating_add(1);
        let connection_id = format!("gemini-predictions#{}", self.session_number);
        let instruments = self.discover(&connection_id)?;
        if instruments.is_empty() {
            return Err(PredictionStreamError::DiscoverySchema(
                "no active matching instruments were returned".to_owned(),
            ));
        }
        if instruments.len() > usize::from(self.config.maximum_contracts.get()) {
            return Err(PredictionStreamError::DiscoverySchema(format!(
                "{} matching instruments exceeds configured maximum {}",
                instruments.len(),
                self.config.maximum_contracts
            )));
        }
        self.record_manifest(&connection_id, &instruments)?;
        let subscriptions = instruments
            .iter()
            .map(|instrument| format!("{instrument}@{}", self.config.stream_suffix))
            .collect::<Vec<_>>();
        let (mut socket, _) = connect(self.config.websocket.as_str())?;
        set_read_timeout(&mut socket, READ_POLL_INTERVAL)?;
        socket.send(Message::Text(
            serde_json::json!({
                "id": format!("dms-gemini-predictions-{}", self.session_number),
                "method": "SUBSCRIBE",
                "params": subscriptions
            })
            .to_string()
            .into(),
        ))?;
        let started = Instant::now();
        let refresh_after = Duration::from_nanos(self.config.discovery_refresh_ns.get());
        while !stop.load(Ordering::Acquire) {
            if started.elapsed() >= refresh_after {
                socket.close(None)?;
                return Ok(PredictionRunDisposition::DiscoveryRefreshDue);
            }
            let message = match socket.read() {
                Ok(message) => Some(message),
                Err(error) if is_read_poll_timeout(&error) => None,
                Err(error) => return Err(error.into()),
            };
            if let Some(message) = message {
                match message {
                    Message::Text(payload) => self.process_wire_frame(
                        &connection_id,
                        &instruments,
                        WireEncoding::TextUtf8,
                        payload.as_bytes(),
                    )?,
                    Message::Binary(payload) => self.process_wire_frame(
                        &connection_id,
                        &instruments,
                        WireEncoding::Binary,
                        &payload,
                    )?,
                    Message::Ping(payload) => socket.send(Message::Pong(payload))?,
                    Message::Close(_) => return Ok(PredictionRunDisposition::RemoteClosed),
                    Message::Pong(_) | Message::Frame(_) => {}
                }
            }
        }
        socket.close(None)?;
        Ok(PredictionRunDisposition::Stopped)
    }

    fn discover(&mut self, connection_id: &str) -> Result<Vec<String>, PredictionStreamError> {
        let response = self.client.get(self.config.discovery_url.clone()).send()?;
        let status = response.status();
        let body = response.bytes()?;
        let _ = self.record_bounded(
            "gemini-predictions-discovery",
            connection_id,
            WireEncoding::TextUtf8,
            &body,
            usize::try_from(self.config.maximum_discovery_bytes.get())
                .expect("u32 limit fits usize"),
        )?;
        if !status.is_success() {
            return Err(PredictionStreamError::DiscoveryStatus(status));
        }
        discover_active_instruments(&body, &self.config.instrument_symbol_prefixes)
    }

    fn record_manifest(
        &mut self,
        connection_id: &str,
        instruments: &[String],
    ) -> Result<(), PredictionStreamError> {
        let now = timestamp_now()?;
        self.recorder.append(
            now,
            JournalPayload::Manifest(serde_json::json!({
                "source_id": SOURCE_ID,
                "connection_id": connection_id,
                "role": "prediction_market_probability_evidence",
                "instrument_symbols": instruments,
                "stream_suffix": self.config.stream_suffix
            })),
        )?;
        Ok(())
    }

    fn process_wire_frame(
        &mut self,
        connection_id: &str,
        instruments: &[String],
        encoding: WireEncoding,
        payload: &[u8],
    ) -> Result<(), PredictionStreamError> {
        let processing_gate = self.processing_gate.clone();
        let _processing_guard = processing_gate
            .as_ref()
            .map(|gate| {
                gate.lock().map_err(|_| {
                    PredictionStreamError::Handler("frame processing gate was poisoned".to_owned())
                })
            })
            .transpose()?;
        let (received_at, receive_sequence) = self.record_bounded(
            SOURCE_ID,
            connection_id,
            encoding,
            payload,
            usize::try_from(self.config.maximum_frame_bytes.get()).expect("u32 limit fits usize"),
        )?;
        if let Some(mut frame) = decode_prediction_frame(
            payload,
            instruments,
            connection_id,
            receive_sequence,
            received_at,
        )? {
            frame
                .correlation_tag
                .clone_from(&self.config.correlation_tag);
            self.handler
                .on_frame(&frame)
                .map_err(|error| PredictionStreamError::Handler(error.to_string()))?;
        }
        Ok(())
    }

    fn record_bounded(
        &mut self,
        source_id: &str,
        connection_id: &str,
        encoding: WireEncoding,
        payload: &[u8],
        maximum: usize,
    ) -> Result<(TimestampNs, u64), PredictionStreamError> {
        let now = timestamp_now()?;
        let receive_sequence = self.receive_sequence;
        let record = if payload.len() > maximum {
            JournalPayload::OversizedRawFrame(OversizedRawFrameRecord {
                source_id: source_id.to_owned(),
                connection_id: connection_id.to_owned(),
                receive_sequence,
                received_at: now,
                wire_encoding: encoding,
                payload_bytes: payload.len(),
                payload_sha256: format!("{:x}", Sha256::digest(payload)),
            })
        } else {
            JournalPayload::RawFrame(RawFrameRecord {
                source_id: source_id.to_owned(),
                connection_id: connection_id.to_owned(),
                receive_sequence,
                received_at: now,
                wire_encoding: encoding,
                payload_base64: BASE64.encode(payload),
            })
        };
        self.recorder.append(now, record)?;
        self.receive_sequence = self.receive_sequence.saturating_add(1);
        if payload.len() > maximum {
            return Err(PredictionStreamError::PayloadTooLarge {
                actual: payload.len(),
                maximum,
            });
        }
        Ok((now, receive_sequence))
    }
}

pub fn discover_active_instruments(
    payload: &[u8],
    prefixes: &[String],
) -> Result<Vec<String>, PredictionStreamError> {
    let value: serde_json::Value = serde_json::from_slice(payload)?;
    let events = value
        .get("data")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| {
            PredictionStreamError::DiscoverySchema("data array is missing".to_owned())
        })?;
    let mut instruments = BTreeSet::new();
    for event in events {
        if event.get("status").and_then(serde_json::Value::as_str) != Some("active") {
            continue;
        }
        let Some(contracts) = event.get("contracts").and_then(serde_json::Value::as_array) else {
            continue;
        };
        for contract in contracts {
            if contract.get("status").and_then(serde_json::Value::as_str) != Some("active")
                || contract
                    .get("marketState")
                    .and_then(serde_json::Value::as_str)
                    != Some("open")
            {
                continue;
            }
            let Some(symbol) = contract
                .get("instrumentSymbol")
                .and_then(serde_json::Value::as_str)
            else {
                continue;
            };
            if prefixes.iter().any(|prefix| symbol.starts_with(prefix)) {
                instruments.insert(symbol.to_owned());
            }
        }
    }
    Ok(instruments.into_iter().collect())
}

#[cfg(test)]
fn validate_prediction_frame(
    payload: &[u8],
    instruments: &[String],
) -> Result<(), PredictionStreamError> {
    decode_prediction_frame(
        payload,
        instruments,
        "validation",
        0,
        TimestampNs::new(0).expect("zero is a valid timestamp"),
    )
    .map(|_| ())
}

fn decode_prediction_frame(
    payload: &[u8],
    instruments: &[String],
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
) -> Result<Option<PredictionBookFrame>, PredictionStreamError> {
    let value: serde_json::Value = serde_json::from_slice(payload)?;
    if let Some(status) = value.get("status").and_then(serde_json::Value::as_u64) {
        return if status == 200 {
            Ok(None)
        } else {
            Err(PredictionStreamError::FrameSchema(format!(
                "subscription acknowledgement status is {status}"
            )))
        };
    }
    let symbol = value
        .get("s")
        .or_else(|| value.get("symbol"))
        .and_then(serde_json::Value::as_str)
        .map(ToOwned::to_owned)
        .or_else(|| {
            (instruments.len() == 1).then(|| {
                instruments
                    .first()
                    .expect("single-instrument collection has one element")
                    .clone()
            })
        })
        .ok_or_else(|| {
            PredictionStreamError::FrameSchema(
                "instrument symbol is missing from a multi-instrument frame".to_owned(),
            )
        })?;
    if !instruments
        .iter()
        .any(|instrument| instrument.eq_ignore_ascii_case(&symbol))
    {
        return Err(PredictionStreamError::FrameSchema(format!(
            "unrequested instrument {symbol}"
        )));
    }
    let (bid_levels, ask_levels) = if value.get("b").is_some_and(serde_json::Value::is_string)
        || value.get("a").is_some_and(serde_json::Value::is_string)
    {
        (
            parse_prediction_book_ticker_level(value.get("b"), value.get("B"), "bid")?,
            parse_prediction_book_ticker_level(value.get("a"), value.get("A"), "ask")?,
        )
    } else {
        let bids = value
            .get("b")
            .or_else(|| value.get("bids"))
            .ok_or_else(|| PredictionStreamError::FrameSchema("bids are missing".to_owned()))?;
        let asks = value
            .get("a")
            .or_else(|| value.get("asks"))
            .ok_or_else(|| PredictionStreamError::FrameSchema("asks are missing".to_owned()))?;
        (
            parse_prediction_levels(bids, "bids")?,
            parse_prediction_levels(asks, "asks")?,
        )
    };
    if bid_levels.is_empty() && ask_levels.is_empty() {
        return Err(PredictionStreamError::FrameSchema(
            "book must contain at least one level".to_owned(),
        ));
    }
    if let (Some(best_bid), Some(best_ask)) = (
        bid_levels.iter().map(|level| level.0).max(),
        ask_levels.iter().map(|level| level.0).min(),
    ) && best_bid >= best_ask
    {
        return Err(PredictionStreamError::FrameSchema(
            "prediction book is crossed".to_owned(),
        ));
    }
    let semantics = parse_prediction_instrument(&symbol)?;
    let best_bid = bid_levels.iter().max_by_key(|level| level.0);
    let best_ask = ask_levels.iter().min_by_key(|level| level.0);
    // Gemini WebSocket `E` is already epoch nanoseconds. Keep legacy
    // `eventTime` handling isolated so it cannot rescale the documented field.
    let source_time_ns = value
        .get("E")
        .and_then(serde_json::Value::as_i64)
        .or_else(|| {
            value
                .get("eventTime")
                .and_then(serde_json::Value::as_i64)
                .and_then(|milliseconds| milliseconds.checked_mul(1_000_000))
        });
    Ok(Some(PredictionBookFrame {
        source_id: SOURCE_ID.to_owned(),
        correlation_tag: SOURCE_ID.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        source_sequence: value
            .get("lastUpdateId")
            .or_else(|| value.get("u"))
            .and_then(serde_json::Value::as_u64),
        source_time_ns,
        instrument: symbol.to_ascii_uppercase(),
        direction: semantics.direction,
        horizon_ns: semantics.horizon_ns,
        expiry_ns: semantics.expiry_ns,
        strike_micros: semantics.strike_micros,
        bid_probability_micros: best_bid
            .map(|level| exact_decimal_to_micros(level.0))
            .transpose()?,
        ask_probability_micros: best_ask
            .map(|level| exact_decimal_to_micros(level.0))
            .transpose()?,
        bid_quantity_micros: best_bid
            .map(|level| exact_decimal_to_micros(level.1))
            .transpose()?,
        ask_quantity_micros: best_ask
            .map(|level| exact_decimal_to_micros(level.1))
            .transpose()?,
    }))
}

fn parse_prediction_book_ticker_level(
    price: Option<&serde_json::Value>,
    quantity: Option<&serde_json::Value>,
    side: &'static str,
) -> Result<
    Vec<(crate::adapters::ExactDecimal, crate::adapters::ExactDecimal)>,
    PredictionStreamError,
> {
    let (price, quantity) = match (price, quantity) {
        (None, None) => return Ok(Vec::new()),
        (Some(price), Some(quantity)) => (price, quantity),
        _ => {
            return Err(PredictionStreamError::FrameSchema(format!(
                "{side} book-ticker price and quantity must appear together"
            )));
        }
    };
    let price = crate::adapters::ExactDecimal::parse(price.as_str().ok_or_else(|| {
        PredictionStreamError::FrameSchema(format!(
            "{side} book-ticker price must be a decimal string"
        ))
    })?)
    .map_err(|error| {
        PredictionStreamError::FrameSchema(format!("{side} book-ticker price is invalid: {error}"))
    })?;
    let quantity = crate::adapters::ExactDecimal::parse(quantity.as_str().ok_or_else(|| {
        PredictionStreamError::FrameSchema(format!(
            "{side} book-ticker quantity must be a decimal string"
        ))
    })?)
    .map_err(|error| {
        PredictionStreamError::FrameSchema(format!(
            "{side} book-ticker quantity is invalid: {error}"
        ))
    })?;
    let one = crate::adapters::ExactDecimal::parse("1")
        .expect("the prediction-price upper bound is valid");
    if price.is_zero() || price > one || quantity.is_zero() {
        return Err(PredictionStreamError::FrameSchema(format!(
            "{side} book-ticker price must be in (0,1] and quantity must be positive"
        )));
    }
    Ok(vec![(price, quantity)])
}

fn parse_prediction_levels(
    value: &serde_json::Value,
    side: &'static str,
) -> Result<
    Vec<(crate::adapters::ExactDecimal, crate::adapters::ExactDecimal)>,
    PredictionStreamError,
> {
    let levels = value
        .as_array()
        .ok_or_else(|| PredictionStreamError::FrameSchema(format!("{side} must be an array")))?;
    let one = crate::adapters::ExactDecimal::parse("1")
        .expect("the prediction-price upper bound is valid");
    let mut parsed_levels = Vec::with_capacity(levels.len());
    for (index, level) in levels.iter().enumerate() {
        let fields = level.as_array().ok_or_else(|| {
            PredictionStreamError::FrameSchema(format!(
                "{side}[{index}] must be a price/quantity array"
            ))
        })?;
        if fields.len() < 2 {
            return Err(PredictionStreamError::FrameSchema(format!(
                "{side}[{index}] must contain price and quantity"
            )));
        }
        let mut parsed = [None, None];
        for (field_index, field_name) in [(0, "price"), (1, "quantity")] {
            let text = fields[field_index]
                .as_str()
                .map_or_else(|| fields[field_index].to_string(), ToOwned::to_owned);
            let decimal = crate::adapters::ExactDecimal::parse(&text).map_err(|error| {
                PredictionStreamError::FrameSchema(format!(
                    "{side}[{index}] {field_name} is invalid: {error}"
                ))
            })?;
            if decimal.is_zero() {
                return Err(PredictionStreamError::FrameSchema(format!(
                    "{side}[{index}] {field_name} must be positive"
                )));
            }
            if field_name == "price" {
                if decimal > one {
                    return Err(PredictionStreamError::FrameSchema(format!(
                        "{side}[{index}] price exceeds one dollar"
                    )));
                }
            }
            parsed[field_index] = Some(decimal);
        }
        parsed_levels.push((
            parsed[0].expect("price was parsed"),
            parsed[1].expect("quantity was parsed"),
        ));
    }
    Ok(parsed_levels)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PredictionInstrumentSemantics {
    direction: PredictionDirection,
    horizon_ns: i64,
    expiry_ns: i64,
    strike_micros: Option<i64>,
}

fn parse_prediction_instrument(
    symbol: &str,
) -> Result<PredictionInstrumentSemantics, PredictionStreamError> {
    let upper = symbol.to_ascii_uppercase();
    let (base, direction) = upper.rsplit_once('-').ok_or_else(|| {
        PredictionStreamError::FrameSchema(format!(
            "prediction instrument {symbol} has no direction suffix"
        ))
    })?;
    let direction = match direction {
        "UP" => PredictionDirection::Up,
        "DOWN" => PredictionDirection::Down,
        _ => {
            return Err(PredictionStreamError::FrameSchema(format!(
                "prediction instrument {symbol} has unsupported direction {direction}"
            )));
        }
    };
    let btc = base.find("BTC").ok_or_else(|| {
        PredictionStreamError::FrameSchema(format!(
            "prediction instrument {symbol} is not a BTC contract"
        ))
    })?;
    let semantic = &base[btc + 3..];
    if semantic.len() < 12 {
        return Err(PredictionStreamError::FrameSchema(format!(
            "prediction instrument {symbol} lacks horizon/expiry semantics"
        )));
    }
    let expiry_text = &semantic[semantic.len() - 10..];
    let horizon_text = &semantic[..semantic.len() - 10];
    let (horizon_digits, unit) = horizon_text.split_at(horizon_text.len() - 1);
    let horizon = horizon_digits.parse::<i64>().map_err(|_| {
        PredictionStreamError::FrameSchema(format!(
            "prediction instrument {symbol} has an invalid horizon"
        ))
    })?;
    let horizon_ns = match unit {
        "M" => horizon.checked_mul(60_000_000_000),
        "H" => horizon.checked_mul(3_600_000_000_000),
        "D" => horizon.checked_mul(86_400_000_000_000),
        _ => None,
    }
    .filter(|horizon| *horizon > 0)
    .ok_or_else(|| {
        PredictionStreamError::FrameSchema(format!(
            "prediction instrument {symbol} has an unsupported horizon"
        ))
    })?;
    let expiry = NaiveDateTime::parse_from_str(expiry_text, "%y%m%d%H%M").map_err(|error| {
        PredictionStreamError::FrameSchema(format!(
            "prediction instrument {symbol} expiry is invalid: {error}"
        ))
    })?;
    let expiry_ns = expiry.and_utc().timestamp_nanos_opt().ok_or_else(|| {
        PredictionStreamError::FrameSchema(format!(
            "prediction instrument {symbol} expiry overflows nanoseconds"
        ))
    })?;
    Ok(PredictionInstrumentSemantics {
        direction,
        horizon_ns,
        expiry_ns,
        // Gemini's rolling UP/DOWN symbol identifies an opening-reference
        // contract rather than embedding a numeric strike.
        strike_micros: None,
    })
}

fn exact_decimal_to_micros(
    decimal: crate::adapters::ExactDecimal,
) -> Result<i64, PredictionStreamError> {
    if decimal.scale <= 6 {
        decimal
            .mantissa
            .checked_mul(10_i64.pow(u32::from(6 - decimal.scale)))
            .ok_or_else(|| {
                PredictionStreamError::FrameSchema(
                    "prediction fixed-point value overflows".to_owned(),
                )
            })
    } else {
        let divisor = 10_i64.pow(u32::from(decimal.scale - 6));
        if decimal.mantissa % divisor != 0 {
            return Err(PredictionStreamError::FrameSchema(
                "prediction value is not exactly representable in micros".to_owned(),
            ));
        }
        Ok(decimal.mantissa / divisor)
    }
}

fn timestamp_now() -> Result<TimestampNs, PredictionStreamError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| PredictionStreamError::Clock(error.to_string()))?;
    let nanoseconds = i64::try_from(elapsed.as_nanos())
        .map_err(|_| PredictionStreamError::Clock("nanoseconds overflow i64".to_owned()))?;
    TimestampNs::new(nanoseconds).map_err(|error| PredictionStreamError::Clock(error.to_string()))
}

fn set_read_timeout(
    socket: &mut WebSocket<MaybeTlsStream<TcpStream>>,
    timeout: Duration,
) -> Result<(), PredictionStreamError> {
    let result = match socket.get_mut() {
        MaybeTlsStream::Plain(stream) => stream.set_read_timeout(Some(timeout)),
        MaybeTlsStream::Rustls(stream) => stream.sock.set_read_timeout(Some(timeout)),
        _ => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "unsupported prediction TLS transport",
        )),
    };
    result.map_err(|error| PredictionStreamError::WebSocket(tungstenite::Error::Io(error)))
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

#[cfg(test)]
mod tests {
    use crate::recorder::JournalEnvelope;

    use super::*;

    #[derive(Default)]
    struct MemoryRecorder(u64);

    impl CriticalRecorder for MemoryRecorder {
        fn append(
            &mut self,
            recorded_at: TimestampNs,
            payload: JournalPayload,
        ) -> Result<JournalEnvelope, RecorderError> {
            let journal_sequence = self.0;
            self.0 = self.0.saturating_add(1);
            Ok(JournalEnvelope {
                journal_sequence,
                recorded_at,
                previous_hash: String::new(),
                payload_hash: String::new(),
                payload,
            })
        }
    }

    struct GateCheckingHandler {
        gate: FrameProcessingGate,
        observed_under_gate: bool,
    }

    impl PredictionBookHandler for GateCheckingHandler {
        type Error = std::convert::Infallible;

        fn on_frame(&mut self, _frame: &PredictionBookFrame) -> Result<(), Self::Error> {
            self.observed_under_gate = self.gate.try_lock().is_err();
            Ok(())
        }
    }

    #[test]
    fn prediction_frames_are_delivered_under_the_global_processing_gate() {
        let config = GeminiPredictionReferenceConfig {
            correlation_tag: "btc-short-horizon".to_owned(),
            discovery_url: url::Url::parse("https://example.invalid/contracts").unwrap(),
            websocket: url::Url::parse("wss://example.invalid/marketdata").unwrap(),
            instrument_symbol_prefixes: vec!["GEMI-BTC".to_owned()],
            stream_suffix: "bookTicker".to_owned(),
            maximum_contracts: std::num::NonZeroU16::new(8).unwrap(),
            maximum_discovery_bytes: std::num::NonZeroU32::new(4096).unwrap(),
            maximum_frame_bytes: std::num::NonZeroU32::new(4096).unwrap(),
            discovery_refresh_ns: std::num::NonZeroU64::new(1_000_000_000).unwrap(),
            request_timeout_ns: std::num::NonZeroU64::new(1_000_000_000).unwrap(),
            reconnect_backoff_ns: std::num::NonZeroU64::new(1).unwrap(),
        };
        let gate = crate::transport::frame_processing_gate();
        let mut supervisor = GeminiPredictionReferenceSupervisor::new(
            config,
            MemoryRecorder::default(),
            GateCheckingHandler {
                gate: Arc::clone(&gate),
                observed_under_gate: false,
            },
        )
        .unwrap()
        .with_processing_gate(gate);
        let instrument = "GEMI-BTC05M2607301700-UP".to_owned();

        supervisor
            .process_wire_frame(
                "prediction#1",
                std::slice::from_ref(&instrument),
                WireEncoding::TextUtf8,
                br#"{"u":7,"E":1785430800123000000,"s":"gemi-btc05m2607301700-up","b":"0.4","B":"2","a":"0.6","A":"3"}"#,
            )
            .unwrap();

        assert!(supervisor.handler.observed_under_gate);
    }

    #[test]
    fn discovery_selects_only_active_open_matching_contracts() {
        let body = br#"{
          "data": [
            {
              "status": "active",
              "contracts": [
                {"status":"active","marketState":"open","instrumentSymbol":"GEMI-BTC05M2607301700-UP"},
                {"status":"active","marketState":"closed","instrumentSymbol":"GEMI-BTC05M2607301655-UP"},
                {"status":"active","marketState":"open","instrumentSymbol":"GEMI-ETH05M2607301700-UP"}
              ]
            },
            {
              "status": "settled",
              "contracts": [
                {"status":"active","marketState":"open","instrumentSymbol":"GEMI-BTC05M2607301600-UP"}
              ]
            }
          ]
        }"#;
        let instruments =
            discover_active_instruments(body, &["GEMI-BTC".to_owned()]).expect("discovery");
        assert_eq!(instruments, vec!["GEMI-BTC05M2607301700-UP".to_owned()]);
    }

    #[test]
    fn frames_are_restricted_to_the_discovered_instrument_set() {
        let instruments = vec!["GEMI-BTC05M2607301700-UP".to_owned()];
        validate_prediction_frame(br#"{"id":"1","status":200}"#, &instruments).unwrap();
        validate_prediction_frame(
            br#"{"lastUpdateId":1,"symbol":"gemi-btc05m2607301700-up","bids":[["0.4","2"]],"asks":[["0.6","3"]]}"#,
            &instruments,
        )
        .unwrap();
        let frame = decode_prediction_frame(
            br#"{"u":7,"E":1785430800123000000,"s":"gemi-btc05m2607301700-up","b":"0.4","B":"2","a":"0.6","A":"3"}"#,
            &instruments,
            "prediction#1",
            11,
            TimestampNs::new(1785430800124000000).unwrap(),
        )
        .unwrap()
        .expect("book frame");
        assert_eq!(frame.direction, PredictionDirection::Up);
        assert_eq!(frame.horizon_ns, 5 * 60 * 1_000_000_000);
        assert_eq!(frame.expiry_ns, 1_785_430_800_000_000_000);
        assert_eq!(frame.bid_probability_micros, Some(400_000));
        assert_eq!(frame.ask_probability_micros, Some(600_000));
        assert_eq!(frame.bid_quantity_micros, Some(2_000_000));
        assert_eq!(frame.ask_quantity_micros, Some(3_000_000));
        assert_eq!(frame.source_time_ns, Some(1_785_430_800_123_000_000));
        assert_eq!(frame.strike_micros, None);
        let depth = decode_prediction_frame(
            br#"{"lastUpdateId":8,"bids":[["0.4","2"]],"asks":[["0.6","3"]]}"#,
            &instruments,
            "prediction#1",
            12,
            TimestampNs::new(1_785_430_800_125_000_000).unwrap(),
        )
        .unwrap()
        .expect("single-instrument partial-depth frame");
        assert_eq!(depth.instrument, "GEMI-BTC05M2607301700-UP");
        assert!(
            validate_prediction_frame(
                br#"{"lastUpdateId":1,"symbol":"GEMI-ETH05M2607301700-UP","bids":[],"asks":[]}"#,
                &instruments,
            )
            .is_err()
        );
        assert!(
            validate_prediction_frame(
                br#"{"symbol":"GEMI-BTC05M2607301700-UP","bids":[],"asks":[]}"#,
                &instruments,
            )
            .is_err()
        );
        validate_prediction_frame(
            br#"{"symbol":"GEMI-BTC05M2607301700-UP","bids":[],"asks":[["0.6","3"]]}"#,
            &instruments,
        )
        .unwrap();
        assert!(
            validate_prediction_frame(
                br#"{"symbol":"GEMI-BTC05M2607301700-UP","bids":[["not-a-price","2"]],"asks":[["0.6","3"]]}"#,
                &instruments,
            )
            .is_err()
        );
    }
}
