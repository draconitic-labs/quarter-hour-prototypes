use std::str::FromStr;

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use super::{IngestPayload, Level, QuantitySemantics};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedFrame {
    pub payloads: Vec<IngestPayload>,
    pub provider_time: Option<DateTime<Utc>>,
    pub exchange_time: Option<DateTime<Utc>>,
    pub sequence: Option<u64>,
    pub update_id: Option<String>,
}

pub fn parse_kalshi_market(value: Value, expected_series: &str) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiMarketFrame = strict(value)?;
    match frame.message_type.as_str() {
        "market_discovery" => {
            require(&frame.msg.series_ticker, expected_series)?;
            Ok(ParsedFrame {
                payloads: vec![IngestPayload::MarketDiscovery {
                    series_ticker: frame.msg.series_ticker,
                    event_ticker: frame.msg.event_ticker,
                    market_ticker: frame.msg.market_ticker,
                    rule_text: frame.msg.rule_text,
                    open_time: frame.msg.open_time,
                    close_time: frame.msg.close_time,
                }],
                provider_time: frame.msg.ts_ms.map(millis).transpose()?.flatten(),
                exchange_time: None,
                sequence: frame.seq,
                update_id: None,
            })
        }
        "market_lifecycle_v2" => {
            require(&frame.msg.market_ticker, expected_series)?;
            Ok(ParsedFrame {
                payloads: vec![IngestPayload::Lifecycle {
                    market_ticker: frame.msg.market_ticker,
                    state: frame.msg.state.ok_or(ParseError::Missing("state"))?,
                }],
                provider_time: frame.msg.ts_ms.map(millis).transpose()?.flatten(),
                exchange_time: None,
                sequence: frame.seq,
                update_id: None,
            })
        }
        other => Err(ParseError::UnsupportedType(other.into())),
    }
}

pub fn parse_kalshi_ticker(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiFrame<KalshiTickerMessage> = strict(value)?;
    if frame.message_type != "ticker" {
        return Err(ParseError::UnsupportedType(frame.message_type));
    }
    require(&frame.msg.market_ticker, expected)?;
    Ok(ParsedFrame {
        payloads: vec![IngestPayload::Ticker {
            instrument: expected.into(),
            bid: decimal(&frame.msg.yes_bid_dollars)?,
            ask: decimal(&frame.msg.yes_ask_dollars)?,
            last: decimal(&frame.msg.price_dollars)?,
        }],
        provider_time: millis(frame.msg.ts_ms)?,
        exchange_time: None,
        sequence: frame.seq,
        update_id: Some(frame.msg.ts_ms.to_string()),
    })
}

pub fn parse_kalshi_book(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiFrame<KalshiBookMessage> = strict(value)?;
    require(&frame.msg.market_ticker, expected)?;
    match frame.message_type.as_str() {
        "orderbook_snapshot" => {
            let yes = frame
                .msg
                .yes_dollars_fp
                .ok_or(ParseError::Missing("yes_dollars_fp"))?;
            let no = frame
                .msg
                .no_dollars_fp
                .ok_or(ParseError::Missing("no_dollars_fp"))?;
            Ok(ParsedFrame {
                payloads: vec![IngestPayload::BookSnapshot {
                    instrument: expected.into(),
                    bids: levels(yes)?,
                    asks: complement_levels(no)?,
                    checksum: Some(frame.msg.market_id),
                }],
                provider_time: None,
                exchange_time: None,
                sequence: Some(frame.seq.ok_or(ParseError::Missing("seq"))?),
                update_id: None,
            })
        }
        "orderbook_delta" => {
            let price = decimal(
                frame
                    .msg
                    .price_dollars
                    .as_deref()
                    .ok_or(ParseError::Missing("price_dollars"))?,
            )?;
            let delta = decimal(
                frame
                    .msg
                    .delta_fp
                    .as_deref()
                    .ok_or(ParseError::Missing("delta_fp"))?,
            )?;
            let side = frame.msg.side.ok_or(ParseError::Missing("side"))?;
            Ok(ParsedFrame {
                payloads: vec![IngestPayload::BookDelta {
                    instrument: expected.into(),
                    side,
                    price,
                    quantity: delta,
                    semantics: QuantitySemantics::Delta,
                    checksum: Some(frame.msg.market_id),
                }],
                provider_time: frame.msg.ts.as_deref().map(rfc3339).transpose()?,
                exchange_time: None,
                sequence: Some(frame.seq.ok_or(ParseError::Missing("seq"))?),
                update_id: frame.msg.ts_ms.map(|value| value.to_string()),
            })
        }
        other => Err(ParseError::UnsupportedType(other.into())),
    }
}

pub fn parse_kalshi_trade(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiFrame<KalshiTradeMessage> = strict(value)?;
    if frame.message_type != "trade" {
        return Err(ParseError::UnsupportedType(frame.message_type));
    }
    require(&frame.msg.market_ticker, expected)?;
    let price = decimal(&frame.msg.yes_price_dollars)?;
    Ok(ParsedFrame {
        payloads: vec![IngestPayload::Trade {
            instrument: expected.into(),
            trade_id: frame.msg.trade_id.clone(),
            price,
            quantity: decimal(&frame.msg.count_fp)?,
            aggressor: frame.msg.taker_side,
        }],
        provider_time: millis(frame.msg.ts_ms)?,
        exchange_time: None,
        sequence: frame.seq,
        update_id: Some(frame.msg.trade_id),
    })
}

pub fn parse_kalshi_own_order(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiFrame<KalshiOrderMessage> = strict(value)?;
    if frame.message_type != "user_order" {
        return Err(ParseError::UnsupportedType(frame.message_type));
    }
    require(&frame.msg.ticker, expected)?;
    validate_token(
        &frame.msg.status,
        &[
            "pending",
            "acknowledged",
            "resting",
            "partially_filled",
            "canceled",
            "replaced",
            "executed",
            "rejected",
            "expired",
            "unknown_disposition",
        ],
        "order status",
    )?;
    validate_token(&frame.msg.side, &["yes", "no"], "side")?;
    if let Some(action) = frame.msg.action.as_deref() {
        validate_token(action, &["buy", "sell"], "action")?;
    }
    let original = decimal(&frame.msg.initial_count_fp)?;
    let remaining = decimal(&frame.msg.remaining_count_fp)?;
    let yes_price = decimal(&frame.msg.yes_price_dollars)?;
    let contract_price = if frame.msg.side == "no" {
        Decimal::ONE - yes_price
    } else {
        yes_price
    };
    Ok(ParsedFrame {
        payloads: vec![IngestPayload::OwnOrder {
            market_ticker: expected.into(),
            order_id: frame.msg.order_id,
            client_order_id: frame.msg.client_order_id,
            status: frame.msg.status,
            side: frame.msg.side,
            action: frame.msg.action,
            price: contract_price,
            original_quantity: original,
            filled_quantity: original - remaining,
            remaining_quantity: remaining,
        }],
        provider_time: millis(frame.msg.created_ts_ms)?,
        exchange_time: None,
        sequence: frame.seq,
        update_id: None,
    })
}

pub fn parse_kalshi_fill(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiFrame<KalshiFillMessage> = strict(value)?;
    if frame.message_type != "fill" {
        return Err(ParseError::UnsupportedType(frame.message_type));
    }
    require(&frame.msg.market_ticker, expected)?;
    validate_token(&frame.msg.side, &["yes", "no"], "side")?;
    validate_token(&frame.msg.action, &["buy", "sell"], "action")?;
    let yes_price = decimal(&frame.msg.yes_price_dollars)?;
    let contract_price = if frame.msg.side == "no" {
        Decimal::ONE - yes_price
    } else {
        yes_price
    };
    Ok(ParsedFrame {
        payloads: vec![IngestPayload::Fill {
            market_ticker: expected.into(),
            fill_id: frame.msg.trade_id.clone(),
            order_id: frame.msg.order_id,
            side: frame.msg.side,
            action: frame.msg.action,
            price: contract_price,
            quantity: decimal(&frame.msg.count_fp)?,
            post_position: decimal(&frame.msg.post_position_fp)?,
        }],
        provider_time: millis(frame.msg.ts_ms)?,
        exchange_time: None,
        sequence: frame.seq,
        update_id: Some(frame.msg.trade_id),
    })
}

pub fn parse_kalshi_position(
    value: Value,
    expected: &str,
    reconciliation: bool,
) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiFrame<KalshiPositionMessage> = strict(value)?;
    if frame.message_type != "market_position" {
        return Err(ParseError::UnsupportedType(frame.message_type));
    }
    require(&frame.msg.market_ticker, expected)?;
    Ok(ParsedFrame {
        payloads: vec![IngestPayload::Position {
            market_ticker: expected.into(),
            position: decimal(&frame.msg.position_fp)?,
            realized_pnl_dollars: frame
                .msg
                .realized_pnl_dollars
                .as_deref()
                .map(decimal)
                .transpose()?,
            fees_paid_dollars: frame
                .msg
                .fees_paid_dollars
                .as_deref()
                .map(decimal)
                .transpose()?,
            position_cost_dollars: frame
                .msg
                .position_cost_dollars
                .as_deref()
                .map(decimal)
                .transpose()?,
            reconciliation,
        }],
        provider_time: None,
        exchange_time: None,
        sequence: frame.seq,
        update_id: None,
    })
}

pub fn parse_cf_benchmark(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let frame: KalshiFrame<CfMessage> = strict(value)?;
    if frame.message_type != "cfbenchmarks_value" {
        return Err(ParseError::UnsupportedType(frame.message_type));
    }
    require(&frame.msg.index_id, expected)?;
    let upstream: CfUpstream = serde_json::from_str(&frame.msg.data)
        .map_err(|error| ParseError::Schema(error.to_string()))?;
    require(&upstream.id, expected)?;
    let final_window = frame.msg.last_60s_windowed_average_15min;
    Ok(ParsedFrame {
        payloads: vec![IngestPayload::Benchmark {
            product_id: expected.into(),
            raw_value: decimal(&upstream.value)?,
            trailing_average: decimal(&frame.msg.avg_60s_data.value)?,
            trailing_count: frame.msg.avg_60s_data.window_size,
            final_minute_average: final_window
                .as_ref()
                .map(|window| decimal(&window.value))
                .transpose()?,
            final_minute_count: final_window.map(|window| window.window_size),
        }],
        provider_time: millis(upstream.time)?,
        exchange_time: millis(frame.msg.received_at)?,
        sequence: Some(frame.seq.ok_or(ParseError::Missing("seq"))?),
        update_id: Some(upstream.time.to_string()),
    })
}

pub fn parse_hyperliquid(value: Value, expected_coin: &str) -> Result<ParsedFrame, ParseError> {
    let channel = value
        .get("channel")
        .and_then(Value::as_str)
        .ok_or(ParseError::Missing("channel"))?;
    match channel {
        "l2Book" => {
            let frame: HlBookFrame = strict(value)?;
            require(&frame.data.coin, expected_coin)?;
            let [bids, asks] = frame.data.levels;
            Ok(ParsedFrame {
                payloads: vec![IngestPayload::BookSnapshot {
                    instrument: expected_coin.into(),
                    bids: hl_levels(bids)?,
                    asks: hl_levels(asks)?,
                    checksum: None,
                }],
                provider_time: millis(frame.data.time)?,
                exchange_time: None,
                sequence: None,
                update_id: Some(frame.data.time.to_string()),
            })
        }
        "trades" => {
            let frame: HlTradeFrame = strict(value)?;
            let mut payloads = Vec::new();
            let mut time = None;
            for trade in frame.data {
                require(&trade.coin, expected_coin)?;
                time = millis(trade.time)?;
                payloads.push(IngestPayload::Trade {
                    instrument: expected_coin.into(),
                    trade_id: format!("{}:{}:{}", trade.time, trade.coin, trade.tid),
                    price: decimal(&trade.px)?,
                    quantity: decimal(&trade.sz)?,
                    aggressor: trade.side,
                });
            }
            Ok(ParsedFrame {
                payloads,
                provider_time: time,
                exchange_time: None,
                sequence: None,
                update_id: None,
            })
        }
        "activeAssetCtx" => {
            let frame: HlContextFrame = strict(value)?;
            require(&frame.data.coin, expected_coin)?;
            Ok(ParsedFrame {
                payloads: vec![IngestPayload::NativeContext {
                    instrument: expected_coin.into(),
                    mark: decimal(&frame.data.ctx.mark_px)?,
                    oracle: frame
                        .data
                        .ctx
                        .oracle_px
                        .as_deref()
                        .map(decimal)
                        .transpose()?,
                    funding: frame.data.ctx.funding.as_deref().map(decimal).transpose()?,
                    open_interest: frame
                        .data
                        .ctx
                        .open_interest
                        .as_deref()
                        .map(decimal)
                        .transpose()?,
                    premium: frame.data.ctx.premium.as_deref().map(decimal).transpose()?,
                }],
                provider_time: None,
                exchange_time: None,
                sequence: None,
                update_id: None,
            })
        }
        other => Err(ParseError::UnsupportedType(other.into())),
    }
}

pub fn parse_hyperliquid_metadata(
    value: Value,
    expected_asset: &str,
) -> Result<ParsedFrame, ParseError> {
    if value.get("tokens").is_some() {
        let frame: HlSpotMeta = strict(value)?;
        let token = exactly_one(
            frame
                .tokens
                .iter()
                .filter(|token| token.name == expected_asset),
            "Hyperliquid spot token identity",
        )?;
        let quote = exactly_one(
            frame.tokens.iter().filter(|token| token.name == "USDC"),
            "Hyperliquid spot quote identity",
        )?;
        let market = exactly_one(
            frame
                .universe
                .iter()
                .filter(|market| market.tokens == [token.index, quote.index]),
            "Hyperliquid spot market identity",
        )?;
        Ok(ParsedFrame {
            payloads: vec![IngestPayload::InstrumentMapping {
                provider: "hyperliquid".into(),
                asset: expected_asset.into(),
                market_kind: "spot".into(),
                instrument: market.name.clone(),
                asset_index: market.index,
            }],
            provider_time: None,
            exchange_time: None,
            sequence: None,
            update_id: Some(format!(
                "spot:{}:{}:{}",
                token.index, market.index, market.name
            )),
        })
    } else {
        let frame: HlPerpMeta = strict(value)?;
        let asset = exactly_one(
            frame
                .universe
                .iter()
                .enumerate()
                .filter(|(_, asset)| asset.name == expected_asset),
            "Hyperliquid perpetual identity",
        )?;
        Ok(ParsedFrame {
            payloads: vec![IngestPayload::InstrumentMapping {
                provider: "hyperliquid".into(),
                asset: expected_asset.into(),
                market_kind: "perpetual".into(),
                instrument: asset.1.name.clone(),
                asset_index: asset.0 as u64,
            }],
            provider_time: None,
            exchange_time: None,
            sequence: None,
            update_id: Some(format!("perpetual:{}:{}", asset.0, asset.1.name)),
        })
    }
}

pub fn parse_coinbase(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let message_type = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or(ParseError::Missing("type"))?;
    match message_type {
        "snapshot" => {
            let frame: CoinbaseSnapshot = strict(value)?;
            require(&frame.product_id, expected)?;
            Ok(ParsedFrame {
                payloads: vec![IngestPayload::BookSnapshot {
                    instrument: expected.into(),
                    bids: tuple_levels(frame.bids)?,
                    asks: tuple_levels(frame.asks)?,
                    checksum: None,
                }],
                provider_time: None,
                exchange_time: None,
                sequence: None,
                update_id: None,
            })
        }
        "l2update" => {
            let frame: CoinbaseUpdate = strict(value)?;
            require(&frame.product_id, expected)?;
            let payloads = frame
                .changes
                .into_iter()
                .map(|[side, price, quantity]| {
                    Ok(IngestPayload::BookDelta {
                        instrument: expected.into(),
                        side,
                        price: decimal(&price)?,
                        quantity: decimal(&quantity)?,
                        semantics: QuantitySemantics::Replace,
                        checksum: None,
                    })
                })
                .collect::<Result<Vec<_>, ParseError>>()?;
            Ok(ParsedFrame {
                payloads,
                provider_time: Some(rfc3339(&frame.time)?),
                exchange_time: None,
                sequence: None,
                update_id: Some(frame.time),
            })
        }
        other => Err(ParseError::UnsupportedType(other.into())),
    }
}

pub fn parse_sequence_book(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let frame: SequenceBook = strict(value)?;
    require(&frame.instrument, expected)?;
    Ok(ParsedFrame {
        payloads: vec![IngestPayload::BookSnapshot {
            instrument: expected.into(),
            bids: object_levels(frame.bids)?,
            asks: object_levels(frame.asks)?,
            checksum: frame.checksum,
        }],
        provider_time: Some(rfc3339(&frame.timestamp)?),
        exchange_time: None,
        sequence: frame.sequence,
        update_id: frame.update_id,
    })
}

pub fn parse_bitstamp(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let parsed = parse_sequence_book(value, expected)?;
    if parsed.update_id.is_none() {
        return Err(ParseError::Missing("update_id"));
    }
    Ok(parsed)
}

pub fn parse_kraken(value: Value, expected: &str) -> Result<ParsedFrame, ParseError> {
    let parsed = parse_sequence_book(value, expected)?;
    let has_checksum = parsed.payloads.iter().any(|payload| {
        matches!(
            payload,
            IngestPayload::BookSnapshot {
                checksum: Some(_),
                ..
            }
        )
    });
    if parsed.sequence.is_none() && !has_checksum {
        return Err(ParseError::Missing("sequence or checksum"));
    }
    Ok(parsed)
}

fn strict<T: for<'de> Deserialize<'de>>(value: Value) -> Result<T, ParseError> {
    serde_json::from_value(value).map_err(|error| ParseError::Schema(error.to_string()))
}
fn require(observed: &str, expected: &str) -> Result<(), ParseError> {
    if observed == expected {
        Ok(())
    } else {
        Err(ParseError::Identity {
            expected: expected.into(),
            observed: observed.into(),
        })
    }
}
fn validate_token(value: &str, allowed: &[&str], field: &'static str) -> Result<(), ParseError> {
    if allowed.contains(&value) {
        Ok(())
    } else {
        Err(ParseError::InvalidToken {
            field,
            value: value.into(),
        })
    }
}
fn decimal(value: &str) -> Result<Decimal, ParseError> {
    Decimal::from_str(value).map_err(|_| ParseError::InvalidDecimal(value.into()))
}
fn rfc3339(value: &str) -> Result<DateTime<Utc>, ParseError> {
    DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| ParseError::InvalidTime(value.into()))
}
fn millis(value: i64) -> Result<Option<DateTime<Utc>>, ParseError> {
    Utc.timestamp_millis_opt(value)
        .single()
        .map(Some)
        .ok_or_else(|| ParseError::InvalidTime(value.to_string()))
}
fn levels(values: Vec<[String; 2]>) -> Result<Vec<Level>, ParseError> {
    tuple_levels(values)
}
fn tuple_levels(values: Vec<[String; 2]>) -> Result<Vec<Level>, ParseError> {
    values
        .into_iter()
        .map(|[price, quantity]| {
            Ok(Level {
                price: decimal(&price)?,
                quantity: decimal(&quantity)?,
            })
        })
        .collect()
}
fn complement_levels(values: Vec<[String; 2]>) -> Result<Vec<Level>, ParseError> {
    values
        .into_iter()
        .map(|[price, quantity]| {
            Ok(Level {
                price: Decimal::ONE - decimal(&price)?,
                quantity: decimal(&quantity)?,
            })
        })
        .collect()
}
fn hl_levels(values: Vec<HlLevel>) -> Result<Vec<Level>, ParseError> {
    values
        .into_iter()
        .map(|level| {
            Ok(Level {
                price: decimal(&level.px)?,
                quantity: decimal(&level.sz)?,
            })
        })
        .collect()
}
fn object_levels(values: Vec<ObjectLevel>) -> Result<Vec<Level>, ParseError> {
    values
        .into_iter()
        .map(|level| {
            Ok(Level {
                price: decimal(&level.price)?,
                quantity: decimal(&level.quantity)?,
            })
        })
        .collect()
}

fn exactly_one<I, T>(mut values: I, field: &'static str) -> Result<T, ParseError>
where
    I: Iterator<Item = T>,
{
    let value = values.next().ok_or(ParseError::Missing(field))?;
    if values.next().is_some() {
        return Err(ParseError::Ambiguous(field));
    }
    Ok(value)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("schema rejected: {0}")]
    Schema(String),
    #[error("missing field {0}")]
    Missing(&'static str),
    #[error("ambiguous field {0}")]
    Ambiguous(&'static str),
    #[error("unsupported message type {0}")]
    UnsupportedType(String),
    #[error("identity mismatch: expected {expected}, observed {observed}")]
    Identity { expected: String, observed: String },
    #[error("invalid decimal {0}")]
    InvalidDecimal(String),
    #[error("invalid timestamp {0}")]
    InvalidTime(String),
    #[error("invalid {field}: {value}")]
    InvalidToken { field: &'static str, value: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiFrame<T> {
    #[serde(rename = "type")]
    message_type: String,
    #[allow(dead_code)]
    sid: u64,
    #[serde(default)]
    seq: Option<u64>,
    msg: T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiMarketFrame {
    #[serde(rename = "type")]
    message_type: String,
    #[serde(default)]
    seq: Option<u64>,
    msg: KalshiMarketMessage,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiMarketMessage {
    series_ticker: String,
    event_ticker: String,
    market_ticker: String,
    rule_text: String,
    open_time: String,
    close_time: String,
    #[serde(default)]
    state: Option<String>,
    #[serde(default)]
    ts_ms: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiTickerMessage {
    market_ticker: String,
    #[allow(dead_code)]
    market_id: String,
    price_dollars: String,
    yes_bid_dollars: String,
    yes_ask_dollars: String,
    #[allow(dead_code)]
    volume_fp: String,
    #[allow(dead_code)]
    open_interest_fp: String,
    #[allow(dead_code)]
    dollar_volume: u64,
    #[allow(dead_code)]
    dollar_open_interest: u64,
    #[allow(dead_code)]
    yes_bid_size_fp: String,
    #[allow(dead_code)]
    yes_ask_size_fp: String,
    #[allow(dead_code)]
    last_trade_size_fp: String,
    #[allow(dead_code)]
    ts: i64,
    ts_ms: i64,
    #[allow(dead_code)]
    time: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiBookMessage {
    market_ticker: String,
    market_id: String,
    #[serde(default)]
    yes_dollars_fp: Option<Vec<[String; 2]>>,
    #[serde(default)]
    no_dollars_fp: Option<Vec<[String; 2]>>,
    #[serde(default)]
    price_dollars: Option<String>,
    #[serde(default)]
    delta_fp: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    ts: Option<String>,
    #[serde(default)]
    ts_ms: Option<i64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiTradeMessage {
    trade_id: String,
    market_ticker: String,
    yes_price_dollars: String,
    #[allow(dead_code)]
    no_price_dollars: String,
    count_fp: String,
    taker_side: String,
    #[allow(dead_code)]
    is_block_trade: bool,
    #[allow(dead_code)]
    ts: i64,
    ts_ms: i64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiOrderMessage {
    order_id: String,
    #[allow(dead_code)]
    user_id: String,
    ticker: String,
    status: String,
    side: String,
    #[serde(default)]
    action: Option<String>,
    #[allow(dead_code)]
    is_yes: bool,
    yes_price_dollars: String,
    #[allow(dead_code)]
    fill_count_fp: String,
    remaining_count_fp: String,
    initial_count_fp: String,
    #[allow(dead_code)]
    taker_fill_cost_dollars: String,
    #[allow(dead_code)]
    maker_fill_cost_dollars: String,
    client_order_id: String,
    #[allow(dead_code)]
    order_group_id: String,
    #[allow(dead_code)]
    self_trade_prevention_type: String,
    #[allow(dead_code)]
    created_time: String,
    created_ts_ms: i64,
    #[allow(dead_code)]
    expiration_time: String,
    #[allow(dead_code)]
    expiration_ts_ms: i64,
    #[allow(dead_code)]
    subaccount_number: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiFillMessage {
    trade_id: String,
    order_id: String,
    market_ticker: String,
    #[allow(dead_code)]
    is_taker: bool,
    side: String,
    yes_price_dollars: String,
    count_fp: String,
    action: String,
    #[allow(dead_code)]
    ts: i64,
    ts_ms: i64,
    post_position_fp: String,
    #[allow(dead_code)]
    purchased_side: String,
    #[allow(dead_code)]
    subaccount: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KalshiPositionMessage {
    #[allow(dead_code)]
    user_id: String,
    market_ticker: String,
    position_fp: String,
    #[serde(default)]
    position_cost_dollars: Option<String>,
    #[serde(default)]
    realized_pnl_dollars: Option<String>,
    #[serde(default)]
    fees_paid_dollars: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    position_fee_cost_dollars: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    volume_fp: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CfMessage {
    index_id: String,
    #[allow(dead_code)]
    received_at: i64,
    data: String,
    avg_60s_data: Window,
    #[serde(default)]
    last_60s_windowed_average_15min: Option<Window>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Window {
    value: String,
    window_size: u32,
    #[allow(dead_code)]
    window_start_ts_ms: i64,
    #[allow(dead_code)]
    window_end_ts_exclusive: i64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CfUpstream {
    #[serde(rename = "type")]
    #[allow(dead_code)]
    message_type: String,
    id: String,
    time: i64,
    value: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlBookFrame {
    #[allow(dead_code)]
    channel: String,
    data: HlBook,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlBook {
    coin: String,
    levels: [Vec<HlLevel>; 2],
    time: i64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlLevel {
    px: String,
    sz: String,
    #[allow(dead_code)]
    n: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlTradeFrame {
    #[allow(dead_code)]
    channel: String,
    data: Vec<HlTrade>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlTrade {
    coin: String,
    side: String,
    px: String,
    sz: String,
    #[allow(dead_code)]
    hash: String,
    time: i64,
    tid: u64,
    #[allow(dead_code)]
    users: [String; 2],
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlContextFrame {
    #[allow(dead_code)]
    channel: String,
    data: HlContextData,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlContextData {
    coin: String,
    ctx: HlContext,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlContext {
    #[serde(rename = "markPx")]
    mark_px: String,
    #[serde(rename = "oraclePx", default)]
    oracle_px: Option<String>,
    #[serde(default)]
    funding: Option<String>,
    #[serde(rename = "openInterest", default)]
    open_interest: Option<String>,
    #[serde(default)]
    premium: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlSpotMeta {
    tokens: Vec<HlSpotToken>,
    universe: Vec<HlSpotMarket>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlSpotToken {
    name: String,
    #[serde(rename = "szDecimals")]
    #[allow(dead_code)]
    sz_decimals: u32,
    #[serde(rename = "weiDecimals")]
    #[allow(dead_code)]
    wei_decimals: u32,
    index: u64,
    #[serde(rename = "tokenId")]
    #[allow(dead_code)]
    token_id: String,
    #[serde(rename = "isCanonical")]
    #[allow(dead_code)]
    is_canonical: bool,
    #[serde(rename = "evmContract")]
    #[allow(dead_code)]
    evm_contract: Option<String>,
    #[serde(rename = "fullName")]
    #[allow(dead_code)]
    full_name: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlSpotMarket {
    name: String,
    tokens: [u64; 2],
    index: u64,
    #[serde(rename = "isCanonical")]
    #[allow(dead_code)]
    is_canonical: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlPerpMeta {
    universe: Vec<HlPerpAsset>,
    #[serde(rename = "marginTables")]
    #[allow(dead_code)]
    margin_tables: Value,
    #[serde(rename = "collateralToken", default)]
    #[allow(dead_code)]
    collateral_token: Option<u64>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HlPerpAsset {
    name: String,
    #[serde(rename = "szDecimals")]
    #[allow(dead_code)]
    sz_decimals: u32,
    #[serde(rename = "maxLeverage")]
    #[allow(dead_code)]
    max_leverage: u32,
    #[serde(rename = "onlyIsolated", default)]
    #[allow(dead_code)]
    only_isolated: Option<bool>,
    #[serde(rename = "isDelisted", default)]
    #[allow(dead_code)]
    is_delisted: Option<bool>,
    #[serde(rename = "marginTableId", default)]
    #[allow(dead_code)]
    margin_table_id: Option<u64>,
    #[serde(rename = "marginMode", default)]
    #[allow(dead_code)]
    margin_mode: Option<String>,
    #[serde(rename = "growthMode", default)]
    #[allow(dead_code)]
    growth_mode: Option<String>,
    #[serde(rename = "lastGrowthModeChangeTime", default)]
    #[allow(dead_code)]
    last_growth_mode_change_time: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoinbaseSnapshot {
    #[serde(rename = "type")]
    #[allow(dead_code)]
    message_type: String,
    product_id: String,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoinbaseUpdate {
    #[serde(rename = "type")]
    #[allow(dead_code)]
    message_type: String,
    product_id: String,
    time: String,
    changes: Vec<[String; 3]>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SequenceBook {
    instrument: String,
    timestamp: String,
    #[serde(default)]
    sequence: Option<u64>,
    #[serde(default)]
    update_id: Option<String>,
    #[serde(default)]
    checksum: Option<String>,
    bids: Vec<ObjectLevel>,
    asks: Vec<ObjectLevel>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ObjectLevel {
    price: String,
    quantity: String,
}
