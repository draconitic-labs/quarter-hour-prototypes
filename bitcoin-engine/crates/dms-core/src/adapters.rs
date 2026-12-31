//! Public-source normalization and independent lane health.
//!
//! Network transports preserve raw frames first, then hand bytes to these decoders.
//! Constituent membership and active pairs come from deployment manifests rather than
//! from this protocol implementation registry.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use dms_domain::{
    HealthStatus, LaneHealth, LaneKind, PPM_ONE, ProbabilityPpm, ReasonFact, ReasonScope,
    TimestampNs,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueProtocol {
    Bitstamp,
    Coinbase,
    Paxos,
    Kraken,
    Gemini,
    Bullish,
    CryptoCom,
    LmaxDigital,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ExactDecimal {
    pub mantissa: i64,
    pub scale: u8,
}

impl ExactDecimal {
    pub fn parse(value: &str) -> Result<Self, AdapterError> {
        let value = value.trim();
        if value.is_empty() || value.starts_with('-') || value.starts_with('+') {
            return Err(AdapterError::Invalid {
                field: "decimal",
                reason: "expected an unsigned decimal".to_owned(),
            });
        }
        let mut parts = value.split('.');
        let whole = parts.next().ok_or(AdapterError::Missing("decimal whole"))?;
        let fractional = parts.next().unwrap_or_default();
        if parts.next().is_some() || fractional.len() > 18 {
            return Err(AdapterError::Invalid {
                field: "decimal",
                reason: "expected at most eighteen fractional digits".to_owned(),
            });
        }
        if whole.is_empty()
            || !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fractional.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(AdapterError::Invalid {
                field: "decimal",
                reason: "contains a non-decimal character".to_owned(),
            });
        }
        let scale = u8::try_from(fractional.len()).expect("fractional length is at most eighteen");
        let digits = format!("{whole}{fractional}");
        let mantissa = digits
            .parse::<i64>()
            .map_err(|error| AdapterError::Invalid {
                field: "decimal",
                reason: error.to_string(),
            })?;
        Ok(Self { mantissa, scale })
    }

    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.mantissa == 0
    }

    #[must_use]
    pub fn to_f64(self) -> f64 {
        self.mantissa as f64 / 10_f64.powi(i32::from(self.scale))
    }

    fn scaled_mantissa(self, scale: u8) -> i128 {
        i128::from(self.mantissa) * 10_i128.pow(u32::from(scale.saturating_sub(self.scale)))
    }

    fn checksum_component(self) -> String {
        let mut digits = self.mantissa.to_string();
        let minimum_width = usize::from(self.scale).saturating_add(1);
        if digits.len() < minimum_width {
            digits = format!("{digits:0>minimum_width$}");
        }
        let trimmed = digits.trim_start_matches('0');
        if trimmed.is_empty() {
            "0".to_owned()
        } else {
            trimmed.to_owned()
        }
    }
}

impl PartialEq for ExactDecimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ExactDecimal {}

impl PartialOrd for ExactDecimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ExactDecimal {
    fn cmp(&self, other: &Self) -> Ordering {
        let common_scale = self.scale.max(other.scale);
        self.scaled_mantissa(common_scale)
            .cmp(&other.scaled_mantissa(common_scale))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: ExactDecimal,
    pub quantity: ExactDecimal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BookSide {
    Bid,
    Ask,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookChange {
    pub side: BookSide,
    pub level: BookLevel,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConstituentBookFrame {
    pub protocol: VenueProtocol,
    pub source_id: String,
    pub pair: String,
    pub connection_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub source_sequence: Option<u64>,
    pub source_time_ns: Option<i64>,
    pub checksum: Option<String>,
    pub snapshot: bool,
    pub changes: Vec<BookChange>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OfficialBenchmarkFrame {
    pub source_id: String,
    pub receive_sequence: u64,
    pub received_at: TimestampNs,
    pub raw_value: f64,
    /// The upstream calculation/effective time in epoch milliseconds, when the
    /// relay publishes one. Distinct from the local receive time.
    pub effective_time_ms: Option<i64>,
    pub average_60s: Option<f64>,
    pub final_window_average: Option<f64>,
    pub final_window_count: Option<u64>,
    pub final_window_start_ms: Option<i64>,
    pub final_window_end_ms: Option<i64>,
    pub raw_upstream: Value,
}

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("frame is not valid UTF-8 JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("missing required field {0}")]
    Missing(&'static str),
    #[error("invalid field {field}: {reason}")]
    Invalid { field: &'static str, reason: String },
    #[error("source sequence gap: expected {expected}, got {actual}")]
    SequenceGap { expected: u64, actual: u64 },
    #[error("delta arrived before a valid snapshot")]
    DeltaBeforeSnapshot,
}

#[allow(clippy::too_many_lines)]
pub fn decode_constituent_frame(
    protocol: VenueProtocol,
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    raw: &[u8],
) -> Result<Option<ConstituentBookFrame>, AdapterError> {
    if protocol == VenueProtocol::Kraken {
        return decode_kraken_constituent_frame(
            source_id,
            pair,
            connection_id,
            receive_sequence,
            received_at,
            raw,
        );
    }
    let value: Value = serde_json::from_slice(raw)?;
    if is_constituent_control_message(protocol, &value) {
        return Ok(None);
    }
    validate_constituent_pair(protocol, pair, &value)?;
    let source_sequence = constituent_source_sequence(protocol, &value);
    let source_time_ns = constituent_source_time_ns(protocol, &value)?;
    let checksum = first_value(
        &value,
        &[
            "/checksum",
            "/data/checksum",
            "/data/0/checksum",
            "/result/data/0/checksum",
            "/result/data/0/cs",
        ],
    )
    .map(value_to_string)
    .transpose()?;
    let event_type = first_value(
        &value,
        &[
            "/type",
            "/event",
            "/data/type",
            "/data/0/type",
            "/result/data/0/type",
        ],
    )
    .and_then(Value::as_str)
    .unwrap_or_default()
    .to_ascii_lowercase();
    let snapshot = matches!(
        event_type.as_str(),
        "snapshot" | "subscribed" | "book_snapshot" | "l2snapshot"
    ) || value.get("snapshot").is_some_and(Value::is_object);
    let bid_value = first_value(
        &value,
        &[
            "/bids",
            "/b",
            "/changes/bids",
            "/snapshot/bids",
            "/data/bids",
            "/data/0/bids",
            "/result/data/0/bids",
        ],
    );
    let ask_value = first_value(
        &value,
        &[
            "/asks",
            "/a",
            "/changes/asks",
            "/snapshot/asks",
            "/data/asks",
            "/data/0/asks",
            "/result/data/0/asks",
        ],
    );
    let mut changes = Vec::new();
    if let Some(bids) = bid_value {
        decode_levels(bids, BookSide::Bid, &mut changes)?;
    }
    if let Some(asks) = ask_value {
        decode_levels(asks, BookSide::Ask, &mut changes)?;
    }
    if changes.is_empty()
        && let Some(change_rows) = value.get("changes").and_then(Value::as_array)
    {
        decode_coinbase_changes(change_rows, &mut changes)?;
    }
    if changes.is_empty() && protocol == VenueProtocol::Paxos {
        decode_paxos_update(&value, &mut changes)?;
    }
    if changes.is_empty() && protocol == VenueProtocol::Coinbase {
        decode_coinbase_ticker(&value, &mut changes)?;
    }
    if changes.is_empty() {
        return Err(AdapterError::Missing("book levels"));
    }
    Ok(Some(ConstituentBookFrame {
        protocol,
        source_id: source_id.to_owned(),
        pair: pair.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        source_sequence,
        source_time_ns,
        checksum,
        snapshot,
        changes,
    }))
}

fn decode_kraken_constituent_frame(
    source_id: &str,
    pair: &str,
    connection_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    raw: &[u8],
) -> Result<Option<ConstituentBookFrame>, AdapterError> {
    let value: KrakenWireEnvelope = serde_json::from_slice(raw)?;
    if matches!(value.channel.as_deref(), Some("status" | "heartbeat"))
        || value.method.as_deref() == Some("subscribe")
    {
        return Ok(None);
    }
    let data = value
        .data
        .first()
        .ok_or(AdapterError::Missing("Kraken book data"))?;
    if data
        .symbol
        .as_deref()
        .is_some_and(|payload_pair| normalize_pair(payload_pair) != normalize_pair(pair))
    {
        return Err(AdapterError::Invalid {
            field: "pair",
            reason: "payload pair does not match configured pair".to_owned(),
        });
    }
    let source_time_ns = data
        .timestamp
        .as_deref()
        .map(|timestamp| {
            chrono::DateTime::parse_from_rfc3339(timestamp)
                .map_err(|error| AdapterError::Invalid {
                    field: "source timestamp",
                    reason: error.to_string(),
                })?
                .timestamp_nanos_opt()
                .ok_or(AdapterError::Invalid {
                    field: "source timestamp",
                    reason: "timestamp is outside nanosecond range".to_owned(),
                })
        })
        .transpose()?;
    let checksum = data.checksum.map(|checksum| checksum.to_string());
    let snapshot = value.event_type.as_deref() == Some("snapshot");
    let mut changes = Vec::new();
    decode_kraken_raw_levels(&data.bids, BookSide::Bid, &mut changes)?;
    decode_kraken_raw_levels(&data.asks, BookSide::Ask, &mut changes)?;
    if changes.is_empty() {
        return Err(AdapterError::Missing("book levels"));
    }
    Ok(Some(ConstituentBookFrame {
        protocol: VenueProtocol::Kraken,
        source_id: source_id.to_owned(),
        pair: pair.to_owned(),
        connection_id: connection_id.to_owned(),
        receive_sequence,
        received_at,
        source_sequence: None,
        source_time_ns,
        checksum,
        snapshot,
        changes,
    }))
}

#[derive(Debug, Deserialize)]
struct KrakenWireEnvelope {
    channel: Option<String>,
    method: Option<String>,
    #[serde(rename = "type")]
    event_type: Option<String>,
    #[serde(default)]
    data: Vec<KrakenWireBook>,
}

#[derive(Debug, Deserialize)]
struct KrakenWireBook {
    symbol: Option<String>,
    timestamp: Option<String>,
    checksum: Option<u32>,
    #[serde(default)]
    bids: Vec<KrakenWireLevel>,
    #[serde(default)]
    asks: Vec<KrakenWireLevel>,
}

#[derive(Debug, Deserialize)]
struct KrakenWireLevel {
    price: Box<RawValue>,
    qty: Box<RawValue>,
}

fn decode_kraken_raw_levels(
    levels: &[KrakenWireLevel],
    side: BookSide,
    output: &mut Vec<BookChange>,
) -> Result<(), AdapterError> {
    for level in levels {
        output.push(BookChange {
            side,
            level: BookLevel {
                price: raw_json_value_to_decimal(&level.price)?,
                quantity: raw_json_value_to_decimal(&level.qty)?,
            },
        });
    }
    Ok(())
}

fn raw_json_value_to_decimal(value: &RawValue) -> Result<ExactDecimal, AdapterError> {
    let raw = value.get();
    let owned;
    let text = if raw.starts_with('"') {
        owned = serde_json::from_str::<String>(raw)?;
        &owned
    } else {
        raw
    };
    ExactDecimal::parse(text)
}

fn is_constituent_control_message(protocol: VenueProtocol, value: &Value) -> bool {
    match protocol {
        VenueProtocol::Bitstamp => value
            .get("event")
            .and_then(Value::as_str)
            .is_some_and(|event| event.starts_with("bts:")),
        VenueProtocol::Coinbase => {
            value.get("type").and_then(Value::as_str) == Some("subscriptions")
        }
        VenueProtocol::Paxos => false,
        VenueProtocol::Kraken => {
            value.get("channel").and_then(Value::as_str) == Some("status")
                || value.get("channel").and_then(Value::as_str) == Some("heartbeat")
                || value.get("method").and_then(Value::as_str) == Some("subscribe")
        }
        VenueProtocol::Gemini => {
            value.get("status").and_then(Value::as_u64) == Some(200) && value.get("id").is_some()
        }
        VenueProtocol::Bullish => value
            .pointer("/result/responseCode")
            .is_some_and(|code| code.as_str() == Some("200") || code.as_u64() == Some(200)),
        VenueProtocol::CryptoCom => {
            value.get("code").and_then(Value::as_u64) == Some(0) && value.get("result").is_none()
        }
        VenueProtocol::LmaxDigital => matches!(
            value.get("type").and_then(Value::as_str),
            Some("SUBSCRIPTIONS" | "STATUS")
        ),
    }
}

fn validate_constituent_pair(
    protocol: VenueProtocol,
    configured_pair: &str,
    value: &Value,
) -> Result<(), AdapterError> {
    let payload_pair = match protocol {
        VenueProtocol::Bitstamp => None,
        VenueProtocol::Coinbase => value.get("product_id"),
        VenueProtocol::Paxos => value.get("market"),
        VenueProtocol::Kraken => value.pointer("/data/0/symbol"),
        VenueProtocol::Gemini => value.get("s"),
        VenueProtocol::Bullish => value.pointer("/data/symbol"),
        VenueProtocol::CryptoCom => value.pointer("/result/instrument_name"),
        VenueProtocol::LmaxDigital => value.get("instrument_id"),
    }
    .and_then(Value::as_str);
    if payload_pair
        .is_some_and(|payload_pair| normalize_pair(payload_pair) != normalize_pair(configured_pair))
    {
        return Err(AdapterError::Invalid {
            field: "pair",
            reason: "payload pair does not match configured pair".to_owned(),
        });
    }
    Ok(())
}

fn normalize_pair(pair: &str) -> String {
    pair.chars()
        .filter(char::is_ascii_alphanumeric)
        .flat_map(char::to_lowercase)
        .collect()
}

fn constituent_source_sequence(protocol: VenueProtocol, value: &Value) -> Option<u64> {
    match protocol {
        VenueProtocol::Bitstamp => first_u64(value, &["/data/microtimestamp"]),
        VenueProtocol::Coinbase => first_u64(value, &["/sequence"]),
        VenueProtocol::Paxos | VenueProtocol::Kraken | VenueProtocol::LmaxDigital => None,
        VenueProtocol::Gemini => first_u64(value, &["/lastUpdateId", "/u"]),
        VenueProtocol::Bullish => first_u64(
            value,
            &["/data/sequenceNumber", "/data/sequenceNumberRange/1"],
        ),
        VenueProtocol::CryptoCom => first_u64(value, &["/result/data/0/u"]),
    }
}

fn constituent_source_time_ns(
    protocol: VenueProtocol,
    value: &Value,
) -> Result<Option<i64>, AdapterError> {
    let scaled = |pointer: &str, scale: i64| -> Result<Option<i64>, AdapterError> {
        value.pointer(pointer).map_or(Ok(None), |timestamp| {
            let raw = value_as_i64(timestamp).ok_or(AdapterError::Invalid {
                field: "source timestamp",
                reason: "expected an integer timestamp".to_owned(),
            })?;
            raw.checked_mul(scale)
                .map(Some)
                .ok_or(AdapterError::Invalid {
                    field: "source timestamp",
                    reason: "timestamp scaling overflow".to_owned(),
                })
        })
    };
    let rfc3339 = |pointer: &str| -> Result<Option<i64>, AdapterError> {
        value.pointer(pointer).map_or(Ok(None), |timestamp| {
            let text = timestamp.as_str().ok_or(AdapterError::Invalid {
                field: "source timestamp",
                reason: "expected an RFC3339 timestamp".to_owned(),
            })?;
            chrono::DateTime::parse_from_rfc3339(text)
                .map_err(|error| AdapterError::Invalid {
                    field: "source timestamp",
                    reason: error.to_string(),
                })?
                .timestamp_nanos_opt()
                .ok_or(AdapterError::Invalid {
                    field: "source timestamp",
                    reason: "timestamp is outside nanosecond range".to_owned(),
                })
                .map(Some)
        })
    };
    match protocol {
        VenueProtocol::Bitstamp => scaled("/data/microtimestamp", 1_000),
        VenueProtocol::Coinbase | VenueProtocol::Paxos => rfc3339("/time"),
        VenueProtocol::Kraken => rfc3339("/data/0/timestamp"),
        VenueProtocol::Gemini => scaled("/E", 1),
        VenueProtocol::Bullish => scaled("/data/publishedAtTimestamp", 1_000_000),
        VenueProtocol::CryptoCom => scaled("/result/data/0/t", 1_000_000),
        VenueProtocol::LmaxDigital => rfc3339("/timestamp"),
    }
}

fn decode_paxos_update(value: &Value, output: &mut Vec<BookChange>) -> Result<(), AdapterError> {
    if value.get("type").and_then(Value::as_str) != Some("UPDATE") {
        return Ok(());
    }
    let side = match value.get("side").and_then(Value::as_str) {
        Some("BUY") => BookSide::Bid,
        Some("SELL") => BookSide::Ask,
        _ => {
            return Err(AdapterError::Invalid {
                field: "side",
                reason: "unknown Paxos book side".to_owned(),
            });
        }
    };
    output.push(BookChange {
        side,
        level: BookLevel {
            price: value_to_exact_decimal(
                value
                    .get("price")
                    .ok_or(AdapterError::Missing("Paxos price"))?,
            )?,
            quantity: value_to_exact_decimal(
                value
                    .get("amount")
                    .ok_or(AdapterError::Missing("Paxos amount"))?,
            )?,
        },
    });
    Ok(())
}

fn decode_coinbase_ticker(value: &Value, output: &mut Vec<BookChange>) -> Result<(), AdapterError> {
    if value.get("type").and_then(Value::as_str) != Some("ticker") {
        return Ok(());
    }
    for (side, price_field, quantity_field) in [
        (BookSide::Bid, "best_bid", "best_bid_size"),
        (BookSide::Ask, "best_ask", "best_ask_size"),
    ] {
        output.push(BookChange {
            side,
            level: BookLevel {
                price: value_to_exact_decimal(
                    value
                        .get(price_field)
                        .ok_or(AdapterError::Missing("Coinbase best price"))?,
                )?,
                quantity: value_to_exact_decimal(
                    value
                        .get(quantity_field)
                        .ok_or(AdapterError::Missing("Coinbase best quantity"))?,
                )?,
            },
        });
    }
    Ok(())
}

pub fn decode_official_relay(
    source_id: &str,
    receive_sequence: u64,
    received_at: TimestampNs,
    raw: &[u8],
) -> Result<OfficialBenchmarkFrame, AdapterError> {
    let value: Value = serde_json::from_slice(raw)?;
    let message = value
        .get("msg")
        .or_else(|| value.get("data"))
        .unwrap_or(&value);
    let upstream = match message.get("data") {
        Some(Value::String(raw_upstream)) => serde_json::from_str(raw_upstream)?,
        Some(upstream @ Value::Object(_)) => upstream.clone(),
        _ => message.clone(),
    };
    let raw_value =
        named_f64(&upstream, &["value"]).ok_or(AdapterError::Missing("cfbenchmarks value"))?;
    let effective_time_ms = named_i64(&upstream, &["time", "ts", "timestamp", "calc_time"])
        .or_else(|| named_i64(message, &["time", "ts", "timestamp"]));
    let average_60s = message
        .get("avg_60s_data")
        .and_then(|average| named_f64(average, &["value"]));
    let accumulator = message
        .get("last_60s_windowed_average_15min")
        .unwrap_or(&Value::Null);
    Ok(OfficialBenchmarkFrame {
        source_id: source_id.to_owned(),
        receive_sequence,
        received_at,
        raw_value,
        effective_time_ms,
        average_60s,
        final_window_average: named_f64(accumulator, &["value", "average"]),
        final_window_count: named_u64(accumulator, &["count", "window_size"]),
        final_window_start_ms: named_i64(
            accumulator,
            &["window_start_ts_ms", "start_ts", "start_time"],
        ),
        final_window_end_ms: named_i64(
            accumulator,
            &["window_end_ts_exclusive", "end_ts", "end_time"],
        ),
        raw_upstream: value,
    })
}

#[derive(Debug, Clone)]
pub struct ConstituentBook {
    protocol: VenueProtocol,
    pair: String,
    bids: BTreeMap<ExactDecimal, ExactDecimal>,
    asks: BTreeMap<ExactDecimal, ExactDecimal>,
    source_sequence: Option<u64>,
    synchronized: bool,
    last_received_at: Option<TimestampNs>,
    last_source_time_ns: Option<i64>,
}

impl ConstituentBook {
    #[must_use]
    pub fn new(protocol: VenueProtocol, pair: String) -> Self {
        Self {
            protocol,
            pair,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            source_sequence: None,
            synchronized: false,
            last_received_at: None,
            last_source_time_ns: None,
        }
    }

    pub fn apply(
        &mut self,
        frame: &ConstituentBookFrame,
        sequence_required: bool,
    ) -> Result<(), AdapterError> {
        if frame.protocol != self.protocol || frame.pair != self.pair {
            return Err(AdapterError::Invalid {
                field: "source identity",
                reason: "frame protocol/pair does not match this book".to_owned(),
            });
        }
        if !frame.snapshot && !self.synchronized {
            return Err(AdapterError::DeltaBeforeSnapshot);
        }
        if sequence_required {
            if let (Some(previous), Some(actual)) = (self.source_sequence, frame.source_sequence) {
                let expected = previous.saturating_add(1);
                if !frame.snapshot && actual != expected {
                    self.synchronized = false;
                    return Err(AdapterError::SequenceGap { expected, actual });
                }
            } else if !frame.snapshot {
                self.synchronized = false;
                return Err(AdapterError::Missing("source sequence"));
            }
        }
        if frame.snapshot {
            self.bids.clear();
            self.asks.clear();
        }
        for change in &frame.changes {
            let levels = match change.side {
                BookSide::Bid => &mut self.bids,
                BookSide::Ask => &mut self.asks,
            };
            if change.level.quantity.is_zero() {
                levels.remove(&change.level.price);
            } else {
                levels.insert(change.level.price, change.level.quantity);
            }
        }
        validate_uncrossed(&self.bids, &self.asks)?;
        if self.protocol == VenueProtocol::Kraken
            && let Some(expected) = frame.checksum.as_deref()
        {
            let expected = expected
                .parse::<u32>()
                .map_err(|error| AdapterError::Invalid {
                    field: "checksum",
                    reason: error.to_string(),
                })?;
            let actual = self.kraken_crc32();
            if actual != expected {
                self.synchronized = false;
                return Err(AdapterError::Invalid {
                    field: "checksum",
                    reason: format!("Kraken CRC32 expected {expected}, computed {actual}"),
                });
            }
        }
        self.source_sequence = frame.source_sequence.or(self.source_sequence);
        self.synchronized = true;
        self.last_received_at = Some(frame.received_at);
        self.last_source_time_ns = frame.source_time_ns.or(Some(frame.received_at.raw()));
        Ok(())
    }

    pub fn invalidate_for_reconnect(&mut self) {
        self.source_sequence = None;
        self.synchronized = false;
    }

    #[must_use]
    pub fn synchronized(&self) -> bool {
        self.synchronized
    }

    #[must_use]
    pub fn best_bid(&self) -> Option<BookLevel> {
        self.bids
            .last_key_value()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
    }

    #[must_use]
    pub fn best_ask(&self) -> Option<BookLevel> {
        self.asks
            .first_key_value()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
    }

    #[must_use]
    pub fn depth(&self) -> (Vec<BookLevel>, Vec<BookLevel>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .map(|(price, quantity)| BookLevel {
                price: *price,
                quantity: *quantity,
            })
            .collect();
        (bids, asks)
    }

    #[must_use]
    pub const fn last_received_at(&self) -> Option<TimestampNs> {
        self.last_received_at
    }

    #[must_use]
    pub const fn last_source_time_ns(&self) -> Option<i64> {
        self.last_source_time_ns
    }

    fn kraken_crc32(&self) -> u32 {
        let mut input = String::new();
        for (price, quantity) in self.asks.iter().take(10) {
            input.push_str(&price.checksum_component());
            input.push_str(&quantity.checksum_component());
        }
        for (price, quantity) in self.bids.iter().rev().take(10) {
            input.push_str(&price.checksum_component());
            input.push_str(&quantity.checksum_component());
        }
        crc32fast::hash(input.as_bytes())
    }
}

fn validate_uncrossed(
    bids: &BTreeMap<ExactDecimal, ExactDecimal>,
    asks: &BTreeMap<ExactDecimal, ExactDecimal>,
) -> Result<(), AdapterError> {
    if let (Some((bid, _)), Some((ask, _))) = (bids.last_key_value(), asks.first_key_value())
        && bid >= ask
    {
        return Err(AdapterError::Invalid {
            field: "book",
            reason: "normalized order book is crossed".to_owned(),
        });
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct LaneHealthTracker {
    lane: LaneKind,
    source_id: String,
    recovery_passes: u64,
    passes: u64,
    failures: u64,
    consecutive_passes: u64,
    status: HealthStatus,
    last_observed_at: TimestampNs,
    last_reason: Option<String>,
    uncertainty: f64,
}

impl LaneHealthTracker {
    #[must_use]
    pub fn new(lane: LaneKind, source_id: String, recovery_passes: u64, now: TimestampNs) -> Self {
        Self {
            lane,
            source_id,
            recovery_passes: recovery_passes.max(1),
            passes: 0,
            failures: 0,
            consecutive_passes: 0,
            status: HealthStatus::Recovering,
            last_observed_at: now,
            last_reason: None,
            uncertainty: 1.0,
        }
    }

    pub fn observe_success(&mut self, at: TimestampNs, uncertainty: f64) {
        self.passes = self.passes.saturating_add(1);
        self.consecutive_passes = self.consecutive_passes.saturating_add(1);
        self.last_observed_at = at;
        self.uncertainty = uncertainty;
        self.status = if self.consecutive_passes >= self.recovery_passes {
            HealthStatus::Healthy
        } else {
            HealthStatus::Recovering
        };
        self.last_reason = None;
    }

    pub fn observe_failure(&mut self, at: TimestampNs, reason: impl Into<String>) {
        self.failures = self.failures.saturating_add(1);
        self.consecutive_passes = 0;
        self.last_observed_at = at;
        self.uncertainty = f64::INFINITY;
        self.status = HealthStatus::Excluded;
        self.last_reason = Some(reason.into());
    }

    #[must_use]
    pub fn snapshot(&self, now: TimestampNs) -> LaneHealth {
        let total = self.passes.saturating_add(self.failures);
        let rate = self
            .passes
            .saturating_mul(u64::from(PPM_ONE))
            .checked_div(total)
            .unwrap_or(0);
        let reasons = self.last_reason.as_ref().map_or_else(Vec::new, |reason| {
            vec![ReasonFact {
                code: "SOURCE_LANE_EXCLUDED".to_owned(),
                scope: ReasonScope::Source(self.source_id.clone()),
                observed_at: self.last_observed_at,
                measured_value: None,
                threshold_or_margin: Some(self.recovery_passes as f64),
                recovery_condition: format!(
                    "after {reason}: {} consecutive valid independent frames",
                    self.recovery_passes
                ),
                pass_count: self.passes,
                fail_count: self.failures,
                recent_pass_rate: ProbabilityPpm::new(u32::try_from(rate).unwrap_or(PPM_ONE))
                    .expect("rate is bounded to one million"),
            }]
        });
        LaneHealth {
            lane: self.lane,
            source_id: Some(self.source_id.clone()),
            status: self.status,
            age_ns: Some(now.raw().saturating_sub(self.last_observed_at.raw())),
            uncertainty: self.uncertainty,
            reasons,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityMatrix {
    pub enabled_lanes: BTreeSet<String>,
    pub disabled_lanes: BTreeMap<String, String>,
    pub inventory_management_only: bool,
}

#[must_use]
pub fn capability_matrix(
    kalshi_book: bool,
    official_relay: bool,
    healthy_constituents: usize,
    healthy_leaders: usize,
    kalshi_only_enabled: bool,
) -> CapabilityMatrix {
    let mut enabled = BTreeSet::new();
    let mut disabled = BTreeMap::new();
    if kalshi_book && official_relay && healthy_constituents > 0 {
        enabled.insert("mesh_relay_kalshi".to_owned());
    } else {
        disabled.insert(
            "mesh_relay_kalshi".to_owned(),
            "requires synchronized Kalshi book, official relay, and at least one entitled constituent branch"
                .to_owned(),
        );
    }
    if kalshi_book && official_relay && healthy_leaders > 0 {
        enabled.insert("relay_leader_kalshi".to_owned());
    } else {
        disabled.insert(
            "relay_leader_kalshi".to_owned(),
            "requires synchronized Kalshi book, official relay, and a healthy configured leader"
                .to_owned(),
        );
    }
    if kalshi_book && healthy_constituents > 0 {
        enabled.insert("mesh_without_relay_accumulator".to_owned());
    }
    if kalshi_book && kalshi_only_enabled {
        enabled.insert("kalshi_liquidity_reversion".to_owned());
    }
    CapabilityMatrix {
        inventory_management_only: enabled.is_empty(),
        enabled_lanes: enabled,
        disabled_lanes: disabled,
    }
}

fn decode_levels(
    value: &Value,
    side: BookSide,
    output: &mut Vec<BookChange>,
) -> Result<(), AdapterError> {
    let levels = value.as_array().ok_or(AdapterError::Invalid {
        field: "book levels",
        reason: "expected an array".to_owned(),
    })?;
    if levels.first().is_some_and(Value::is_string) {
        if levels.len() % 2 != 0 {
            return Err(AdapterError::Invalid {
                field: "book levels",
                reason: "flattened price/quantity levels must have even length".to_owned(),
            });
        }
        for level in levels.chunks_exact(2) {
            output.push(BookChange {
                side,
                level: BookLevel {
                    price: value_to_exact_decimal(&level[0])?,
                    quantity: value_to_exact_decimal(&level[1])?,
                },
            });
        }
        return Ok(());
    }
    for level in levels {
        let (price, quantity) = if let Some(parts) = level.as_array() {
            let price = parts.first().ok_or(AdapterError::Missing("level price"))?;
            let quantity = parts
                .get(1)
                .ok_or(AdapterError::Missing("level quantity"))?;
            (
                value_to_exact_decimal(price)?,
                value_to_exact_decimal(quantity)?,
            )
        } else {
            let price = first_value(level, &["/price", "/px", "/0"])
                .ok_or(AdapterError::Missing("level price"))?;
            let quantity = first_value(level, &["/quantity", "/qty", "/size", "/amount", "/1"])
                .ok_or(AdapterError::Missing("level quantity"))?;
            (
                value_to_exact_decimal(price)?,
                value_to_exact_decimal(quantity)?,
            )
        };
        if price.is_zero() {
            return Err(AdapterError::Invalid {
                field: "book level",
                reason: "price must be positive".to_owned(),
            });
        }
        output.push(BookChange {
            side,
            level: BookLevel { price, quantity },
        });
    }
    Ok(())
}

fn decode_coinbase_changes(
    rows: &[Value],
    output: &mut Vec<BookChange>,
) -> Result<(), AdapterError> {
    for row in rows {
        let parts = row.as_array().ok_or(AdapterError::Invalid {
            field: "changes",
            reason: "expected [side, price, quantity]".to_owned(),
        })?;
        let side = match parts.first().and_then(Value::as_str) {
            Some("buy" | "bid") => BookSide::Bid,
            Some("sell" | "ask") => BookSide::Ask,
            _ => {
                return Err(AdapterError::Invalid {
                    field: "changes.side",
                    reason: "unknown book side".to_owned(),
                });
            }
        };
        let price = parts.get(1).ok_or(AdapterError::Missing("changes.price"))?;
        let quantity = parts
            .get(2)
            .ok_or(AdapterError::Missing("changes.quantity"))?;
        output.push(BookChange {
            side,
            level: BookLevel {
                price: value_to_exact_decimal(price)?,
                quantity: value_to_exact_decimal(quantity)?,
            },
        });
    }
    Ok(())
}

pub fn parse_decimal_micros(value: &str) -> Result<i64, AdapterError> {
    let parsed = ExactDecimal::parse(value)?;
    if parsed.scale <= 6 {
        return parsed
            .mantissa
            .checked_mul(10_i64.pow(u32::from(6 - parsed.scale)))
            .ok_or_else(|| AdapterError::Invalid {
                field: "decimal",
                reason: "fixed-point overflow".to_owned(),
            });
    }
    let divisor = 10_i64.pow(u32::from(parsed.scale - 6));
    if parsed.mantissa % divisor != 0 {
        return Err(AdapterError::Invalid {
            field: "decimal",
            reason: "more than six fractional digits are not representable exactly".to_owned(),
        });
    }
    Ok(parsed.mantissa / divisor)
}

fn value_to_exact_decimal(value: &Value) -> Result<ExactDecimal, AdapterError> {
    if let Some(text) = value.as_str() {
        return ExactDecimal::parse(text);
    }
    if let Value::Number(number) = value {
        return ExactDecimal::parse(&number.to_string());
    }
    Err(AdapterError::Invalid {
        field: "decimal",
        reason: "wire decimals must be strings or JSON numbers".to_owned(),
    })
}

fn first_value<'a>(value: &'a Value, pointers: &[&str]) -> Option<&'a Value> {
    pointers.iter().find_map(|pointer| value.pointer(pointer))
}

fn first_u64(value: &Value, pointers: &[&str]) -> Option<u64> {
    first_value(value, pointers).and_then(value_as_u64)
}

fn value_as_u64(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn value_as_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn value_to_string(value: &Value) -> Result<String, AdapterError> {
    value
        .as_str()
        .map(ToOwned::to_owned)
        .or_else(|| value.as_i64().map(|number| number.to_string()))
        .ok_or(AdapterError::Invalid {
            field: "checksum",
            reason: "expected a string or integer".to_owned(),
        })
}

fn named_f64(value: &Value, names: &[&str]) -> Option<f64> {
    names.iter().find_map(|name| {
        value
            .get(name)
            .and_then(|field| field.as_f64().or_else(|| field.as_str()?.parse().ok()))
    })
}

fn named_u64(value: &Value, names: &[&str]) -> Option<u64> {
    names
        .iter()
        .find_map(|name| value.get(name).and_then(value_as_u64))
}

fn named_i64(value: &Value, names: &[&str]) -> Option<i64> {
    names
        .iter()
        .find_map(|name| value.get(name).and_then(value_as_i64))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now(value: i64) -> TimestampNs {
        TimestampNs::new(value).unwrap()
    }

    #[test]
    fn wire_decimals_are_exact_and_reject_excess_precision() {
        assert_eq!(parse_decimal_micros("123.45").unwrap(), 123_450_000);
        assert_eq!(parse_decimal_micros("0.000001").unwrap(), 1);
        assert!(parse_decimal_micros("1.0000001").is_err());
        assert!(parse_decimal_micros("-1").is_err());
    }

    #[test]
    fn constituent_books_preserve_eight_decimal_quantities_without_rounding() {
        let raw = br#"{
            "type":"snapshot",
            "product_id":"BTC-USD",
            "bids":[["10101.10","0.45054140"]],
            "asks":[["10102.55","0.57753524"]]
        }"#;
        let frame = decode_constituent_frame(
            VenueProtocol::Coinbase,
            "coinbase",
            "BTC-USD",
            "primary",
            1,
            now(2),
            raw,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            frame.changes[0].level.quantity,
            ExactDecimal {
                mantissa: 4_505_414,
                scale: 7
            }
        );
        assert_eq!(
            frame.changes[1].level.quantity,
            ExactDecimal {
                mantissa: 57_753_524,
                scale: 8
            }
        );
    }

    #[test]
    fn current_direct_public_venue_book_schemas_decode() {
        let cases: &[(VenueProtocol, &str, &[u8])] = &[
            (
                VenueProtocol::Bitstamp,
                "BTCUSD",
                br#"{"event":"data","data":{"microtimestamp":"1785430017406658","bids":[["64737.04","0.5"]],"asks":[["64737.05","0.6"]]}}"#,
            ),
            (
                VenueProtocol::Coinbase,
                "BTC-USD",
                br#"{"type":"ticker","sequence":133473050138,"product_id":"BTC-USD","best_bid":"64727.04","best_bid_size":"1.1","best_ask":"64727.05","best_ask_size":"0.2","time":"2026-07-30T16:45:44.142929Z"}"#,
            ),
            (
                VenueProtocol::Paxos,
                "BTCUSD",
                br#"{"type":"SNAPSHOT","market":"BTCUSD","bids":[{"price":"64719.25","amount":"0.07"}],"asks":[{"price":"64740","amount":"0.08"}],"final_snapshot":true}"#,
            ),
            (
                VenueProtocol::Gemini,
                "BTCUSD",
                br#"{"lastUpdateId":12345678,"bids":[["64720.50","1.25"]],"asks":[["64721.00","0.75"]]}"#,
            ),
            (
                VenueProtocol::Bullish,
                "BTCUSD",
                br#"{"type":"snapshot","dataType":"V1TALevel2","data":{"symbol":"BTCUSD","bids":["64711.1000","0.02"],"asks":["64711.2000","0.03"],"sequenceNumberRange":[1370055970,1370055971],"publishedAtTimestamp":"1785429830000"}}"#,
            ),
            (
                VenueProtocol::CryptoCom,
                "BTC_USD",
                br#"{"id":-1,"method":"subscribe","code":0,"result":{"instrument_name":"BTC_USD","subscription":"book.BTC_USD.10","data":[{"asks":[["64707.96","0.37","7"]],"bids":[["64707.95","0.73","10"]],"t":1785429830150,"u":351014105178176,"cs":-2033784814}]}}"#,
            ),
            (
                VenueProtocol::LmaxDigital,
                "btc-usd",
                br#"{"type":"ORDER_BOOK","instrument_id":"btc-usd","timestamp":"2026-07-30T16:43:48.000Z","status":"OPEN","bids":[{"price":"64711.400000","quantity":"1.0000"}],"asks":[{"price":"64712.400000","quantity":"2.0000"}]}"#,
            ),
        ];
        for (index, (protocol, pair, raw)) in cases.iter().enumerate() {
            let frame = decode_constituent_frame(
                *protocol,
                &format!("source-{index}"),
                pair,
                "primary",
                index as u64,
                now(2),
                raw,
            )
            .unwrap()
            .unwrap();
            assert_eq!(frame.changes.len(), 2, "{protocol:?}");
            assert!(
                frame
                    .changes
                    .iter()
                    .all(|change| !change.level.price.is_zero()),
                "{protocol:?}"
            );
        }
    }

    #[test]
    fn paxos_incremental_update_decodes_as_one_side_change() {
        let frame = decode_constituent_frame(
            VenueProtocol::Paxos,
            "paxos",
            "BTCUSD",
            "primary",
            2,
            now(3),
            br#"{"type":"UPDATE","market":"BTCUSD","side":"BUY","price":"64716.25","amount":"0"}"#,
        )
        .unwrap()
        .unwrap();
        assert!(!frame.snapshot);
        assert_eq!(frame.changes.len(), 1);
        assert_eq!(frame.changes[0].side, BookSide::Bid);
        assert!(frame.changes[0].level.quantity.is_zero());
    }

    #[test]
    fn current_public_subscription_acknowledgements_are_ignored() {
        let controls: &[(VenueProtocol, &[u8])] = &[
            (
                VenueProtocol::Bitstamp,
                br#"{"event":"bts:subscription_succeeded","channel":"order_book_btcusd","data":{}}"#,
            ),
            (
                VenueProtocol::Coinbase,
                br#"{"type":"subscriptions","channels":[{"name":"ticker","product_ids":["BTC-USD"]}]}"#,
            ),
            (
                VenueProtocol::Kraken,
                br#"{"method":"subscribe","result":{"channel":"book"},"success":true}"#,
            ),
            (
                VenueProtocol::Kraken,
                br#"{"channel":"heartbeat"}"#,
            ),
            (
                VenueProtocol::Gemini,
                br#"{"id":"1","status":200}"#,
            ),
            (
                VenueProtocol::Bullish,
                br#"{"jsonrpc":"2.0","id":"1","result":{"responseCode":"200"}}"#,
            ),
            (
                VenueProtocol::CryptoCom,
                br#"{"id":1,"method":"subscribe","code":0,"channel":"book.BTC_USD.10"}"#,
            ),
            (
                VenueProtocol::LmaxDigital,
                br#"{"type":"SUBSCRIPTIONS","channels":[]}"#,
            ),
        ];
        for (index, (protocol, raw)) in controls.iter().enumerate() {
            assert!(
                decode_constituent_frame(
                    *protocol,
                    "source",
                    "BTCUSD",
                    "primary",
                    index as u64,
                    now(2),
                    raw,
                )
                .unwrap()
                .is_none(),
                "{protocol:?}"
            );
        }
    }

    #[test]
    fn kraken_crc32_matches_the_documented_top_ten_example() {
        let raw = br#"{
          "channel":"book",
          "type":"snapshot",
          "data":[{
            "symbol":"BTC/USD",
            "bids":[
              {"price":"45283.5","qty":"0.10000000"},
              {"price":"45283.4","qty":"1.54582015"},
              {"price":"45282.1","qty":"0.10000000"},
              {"price":"45281.0","qty":"0.10000000"},
              {"price":"45280.3","qty":"1.54592586"},
              {"price":"45279.0","qty":"0.07990000"},
              {"price":"45277.6","qty":"0.03310103"},
              {"price":"45277.5","qty":"0.30000000"},
              {"price":"45277.3","qty":"1.54602737"},
              {"price":"45276.6","qty":"0.15445238"}
            ],
            "asks":[
              {"price":"45285.2","qty":"0.00100000"},
              {"price":"45286.4","qty":"1.54571953"},
              {"price":"45286.6","qty":"1.54571109"},
              {"price":"45289.6","qty":"1.54560911"},
              {"price":"45290.2","qty":"0.15890660"},
              {"price":"45291.8","qty":"1.54553491"},
              {"price":"45294.7","qty":"0.04454749"},
              {"price":"45296.1","qty":"0.35380000"},
              {"price":"45297.5","qty":"0.09945542"},
              {"price":"45299.5","qty":"0.18772827"}
            ],
            "checksum":3310070434
          }]
        }"#;
        let frame = decode_constituent_frame(
            VenueProtocol::Kraken,
            "kraken",
            "BTC/USD",
            "primary",
            1,
            now(2),
            raw,
        )
        .unwrap()
        .unwrap();
        let mut book = ConstituentBook::new(VenueProtocol::Kraken, "BTC/USD".to_owned());
        book.apply(&frame, false).unwrap();
        assert!(book.synchronized());
        assert_eq!(book.kraken_crc32(), 3_310_070_434);
    }

    #[test]
    fn kraken_v2_numeric_decimals_preserve_the_live_wire_value() {
        let frame = decode_constituent_frame(
            VenueProtocol::Kraken,
            "kraken",
            "BTC/USD",
            "primary",
            1,
            now(2),
            br#"{
              "channel":"book",
              "type":"snapshot",
              "data":[{
                "symbol":"BTC/USD",
                "bids":[{"price":64732.5,"qty":0.03118627}],
                "asks":[{"price":64732.6,"qty":1.01929454}],
                "checksum":787694016,
                "timestamp":"2026-07-30T17:15:36.788278Z"
              }]
            }"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            frame.changes[0].level.price,
            ExactDecimal::parse("64732.5").unwrap()
        );
        assert_eq!(
            frame.changes[0].level.quantity,
            ExactDecimal::parse("0.03118627").unwrap()
        );
        let trailing_zero: Box<RawValue> = serde_json::from_str("0.0311862700").unwrap();
        assert_eq!(
            raw_json_value_to_decimal(&trailing_zero).unwrap(),
            ExactDecimal {
                mantissa: 311_862_700,
                scale: 10
            }
        );
    }

    #[test]
    fn official_relay_preserves_nested_upstream_and_accumulator_semantics() {
        let raw = br#"{
            "type":"cfbenchmarks_value",
            "sid":1,
            "seq":42,
            "msg":{
                "index_id":"BRTI",
                "received_at":1710000000123,
                "data":"{\"type\":\"value\",\"id\":\"BRTI\",\"time\":1710000000123,\"value\":\"68000.12\"}",
                "avg_60s_data":{
                    "value":"68000.12000000",
                    "window_size":3,
                    "window_start_ts_ms":1709999940123,
                    "window_end_ts_exclusive":1710000000123
                },
                "last_60s_windowed_average_15min":{
                    "value":"68000.23000000",
                    "window_size":14,
                    "window_start_ts_ms":1709999980000,
                    "window_end_ts_exclusive":1710000000123
                }
            }
        }"#;
        let frame =
            decode_official_relay("kalshi-cfbenchmarks", 7, TimestampNs::new(99).unwrap(), raw)
                .unwrap();
        assert!((frame.raw_value - 68_000.12).abs() < f64::EPSILON);
        assert!((frame.average_60s.expect("average") - 68_000.12).abs() < f64::EPSILON);
        assert!(
            (frame.final_window_average.expect("final average") - 68_000.23).abs() < f64::EPSILON
        );
        assert_eq!(frame.final_window_count, Some(14));
        assert_eq!(frame.final_window_start_ms, Some(1_709_999_980_000));
        assert_eq!(frame.final_window_end_ms, Some(1_710_000_000_123));
        assert_eq!(frame.effective_time_ms, Some(1_710_000_000_123));
        assert_eq!(frame.raw_upstream["seq"], 42);
    }

    #[test]
    fn sequence_gap_invalidates_only_that_book_until_snapshot() {
        let mut book = ConstituentBook::new(VenueProtocol::Kraken, "BTC/USD".to_owned());
        let snapshot = ConstituentBookFrame {
            protocol: VenueProtocol::Kraken,
            source_id: "kraken".to_owned(),
            pair: "BTC/USD".to_owned(),
            connection_id: "one".to_owned(),
            receive_sequence: 1,
            received_at: now(1),
            source_sequence: Some(10),
            source_time_ns: None,
            checksum: None,
            snapshot: true,
            changes: vec![
                BookChange {
                    side: BookSide::Bid,
                    level: BookLevel {
                        price: ExactDecimal::parse("99").unwrap(),
                        quantity: ExactDecimal::parse("1").unwrap(),
                    },
                },
                BookChange {
                    side: BookSide::Ask,
                    level: BookLevel {
                        price: ExactDecimal::parse("101").unwrap(),
                        quantity: ExactDecimal::parse("1").unwrap(),
                    },
                },
            ],
        };
        book.apply(&snapshot, true).unwrap();
        let mut gap = snapshot.clone();
        gap.snapshot = false;
        gap.source_sequence = Some(12);
        gap.receive_sequence = 2;
        assert!(matches!(
            book.apply(&gap, true),
            Err(AdapterError::SequenceGap {
                expected: 11,
                actual: 12
            })
        ));
        assert!(!book.synchronized());
        let mut recovery = snapshot;
        recovery.source_sequence = Some(20);
        recovery.receive_sequence = 3;
        book.apply(&recovery, true).unwrap();
        assert!(book.synchronized());
    }

    #[test]
    fn source_failure_recovers_without_global_latch() {
        let mut tracker =
            LaneHealthTracker::new(LaneKind::ConstituentVenue, "venue-a".to_owned(), 2, now(1));
        tracker.observe_failure(now(2), "sequence gap");
        assert_eq!(tracker.snapshot(now(2)).status, HealthStatus::Excluded);
        tracker.observe_success(now(3), 2.0);
        assert_eq!(tracker.snapshot(now(3)).status, HealthStatus::Recovering);
        tracker.observe_success(now(4), 1.0);
        assert_eq!(tracker.snapshot(now(4)).status, HealthStatus::Healthy);
    }

    #[test]
    fn optional_sources_do_not_block_mesh_lane() {
        let matrix = capability_matrix(true, true, 4, 0, false);
        assert!(matrix.enabled_lanes.contains("mesh_relay_kalshi"));
        assert!(!matrix.inventory_management_only);
    }
}
