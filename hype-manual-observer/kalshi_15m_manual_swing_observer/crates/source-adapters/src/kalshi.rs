use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use futures_util::{SinkExt, StreamExt};
use observer_domain::{EventEnvelope, MarketGeneration, SequenceState, SourceId};
use rand::thread_rng;
use rsa::{
    pkcs1::DecodeRsaPrivateKey,
    pkcs8::DecodePrivateKey,
    pss::BlindedSigningKey,
    signature::{RandomizedSigner, SignatureEncoding},
    RsaPrivateKey,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Sha256;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};
use tokio::sync::mpsc;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{reconnect::wait_backoff, sequence::SequenceTracker, NormalizedPayload};

pub const PRODUCTION_WS: &str = "wss://external-api-ws.kalshi.com/trade-api/ws/v2";
pub const SIGNED_WS_PATH: &str = "/trade-api/ws/v2";

static WS_AUTH_DENIED: AtomicBool = AtomicBool::new(false);

pub fn auth_error_is_terminal(error: &str) -> bool {
    let lower = error.to_ascii_lowercase();
    error.contains("401")
        || error.contains("403")
        || lower.contains("unauthorized")
        || lower.contains("forbidden")
}

pub fn websocket_auth_denied() -> bool {
    WS_AUTH_DENIED.load(Ordering::Relaxed)
}

fn mark_websocket_auth_denied() {
    WS_AUTH_DENIED.store(true, Ordering::Relaxed);
}

#[derive(Debug, Clone)]
pub struct KalshiCredentials {
    pub key_id: String,
    pub private_key_pem: String,
}

impl KalshiCredentials {
    pub fn from_file(key_id: impl Into<String>, path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            key_id: key_id.into(),
            private_key_pem: std::fs::read_to_string(path)?,
        })
    }

    pub fn authenticated_request(&self, endpoint: &str) -> Result<http::Request<()>> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_millis()
            .to_string();
        let message = format!("{}GET{}", timestamp, SIGNED_WS_PATH);
        let key = RsaPrivateKey::from_pkcs8_pem(&self.private_key_pem)
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(&self.private_key_pem))
            .context("private key must be PKCS#8 or PKCS#1 PEM")?;
        let signing_key = BlindedSigningKey::<Sha256>::new(key);
        let signature = signing_key.sign_with_rng(&mut thread_rng(), message.as_bytes());
        let mut request = endpoint.into_client_request()?;
        let headers = request.headers_mut();
        headers.insert("KALSHI-ACCESS-KEY", self.key_id.parse()?);
        headers.insert("KALSHI-ACCESS-TIMESTAMP", timestamp.parse()?);
        headers.insert(
            "KALSHI-ACCESS-SIGNATURE",
            BASE64.encode(signature.to_bytes()).parse()?,
        );
        Ok(request)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KalshiSubscription {
    pub id: u64,
    pub cmd: String,
    pub params: Value,
}

impl KalshiSubscription {
    pub fn selected_market(id: u64, ticker: &str, benchmark_id: Option<&str>) -> Vec<Self> {
        let mut result = vec![
            Self::channel(id, "orderbook_delta", json!({"market_tickers":[ticker]})),
            Self::channel(id + 1, "ticker", json!({"market_tickers":[ticker]})),
            Self::channel(id + 2, "trade", json!({"market_tickers":[ticker]})),
            Self::channel(
                id + 3,
                "market_lifecycle_v2",
                json!({"market_tickers":[ticker]}),
            ),
        ];
        if let Some(index) = benchmark_id {
            result.push(Self::channel(
                id + 4,
                "cfbenchmarks_value",
                json!({"index_ids":[index]}),
            ));
        }
        result
    }

    fn channel(id: u64, channel: &str, mut extra: Value) -> Self {
        if let Some(object) = extra.as_object_mut() {
            object.insert("channels".into(), json!([channel]));
        }
        Self {
            id,
            cmd: "subscribe".into(),
            params: extra,
        }
    }
}

pub async fn run_selected_market_stream(
    credentials: KalshiCredentials,
    endpoint: String,
    ticker: String,
    benchmark_id: Option<String>,
    generation: MarketGeneration,
    out: mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: CancellationToken,
) -> Result<()> {
    if websocket_auth_denied() {
        info!(%ticker, "skipping authenticated Kalshi websocket; previous 401/403");
        return Ok(());
    }
    let endpoint = if endpoint.trim().is_empty() {
        PRODUCTION_WS.to_string()
    } else {
        endpoint
    };
    let mut attempt = 0u32;
    loop {
        if cancellation.is_cancelled() {
            return Ok(());
        }
        match run_selected_market_once(
            &credentials,
            &endpoint,
            &ticker,
            benchmark_id.as_deref(),
            generation,
            &out,
            &cancellation,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(error) => {
                let text = error.to_string();
                warn!(%ticker, %error, attempt, "Kalshi selected-market stream ended");
                let _ = out
                    .send(EventEnvelope {
                        source_id: SourceId::new("kalshi.selected_market"),
                        market_generation: generation,
                        source_event_time: None,
                        exchange_time: None,
                        local_receive_monotonic_ns: crate::unix_now_ns(),
                        normalized_monotonic_ns: crate::unix_now_ns(),
                        sequence: SequenceState::Unsequenced,
                        payload: NormalizedPayload::SourceState {
                            message: format!("kalshi websocket: {error}"),
                        },
                    })
                    .await;
                if auth_error_is_terminal(&text) {
                    mark_websocket_auth_denied();
                    warn!(%ticker, "authenticated Kalshi websocket unauthorized; staying on public REST");
                    return Ok(());
                }
                if !wait_backoff(attempt, &cancellation).await {
                    return Ok(());
                }
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

async fn run_selected_market_once(
    credentials: &KalshiCredentials,
    endpoint: &str,
    ticker: &str,
    benchmark_id: Option<&str>,
    generation: MarketGeneration,
    out: &mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let request = credentials.authenticated_request(endpoint)?;
    let (socket, _) = connect_async(request).await?;
    let (mut sink, mut stream) = socket.split();
    for subscription in KalshiSubscription::selected_market(100, ticker, benchmark_id) {
        sink.send(Message::Text(serde_json::to_string(&subscription)?.into()))
            .await?;
    }
    info!(%ticker, generation, "selected Kalshi stream subscribed");
    let mut trackers = BTreeMap::<u64, SequenceTracker>::new();
    let mut book_sid: Option<u64> = None;

    loop {
        tokio::select! {
            _ = cancellation.cancelled() => {
                let _ = sink.send(Message::Close(None)).await;
                return Ok(());
            }
            frame = stream.next() => {
                let Some(frame) = frame else { return Err(anyhow!("Kalshi WebSocket ended")); };
                let frame = frame?;
                if !frame.is_text() { continue; }
                let value: Value = serde_json::from_str(frame.to_text()?)?;
                if let Some((request_id, sid)) = subscribed_sid(&value) {
                    if request_id == 100 {
                        book_sid = Some(sid);
                    }
                }
                if let Some((source, raw_seq, payload, source_time, exchange_time, is_snapshot)) = normalize_frame(&value) {
                    let sid = value.get("sid").and_then(Value::as_u64).unwrap_or(u64::MAX);
                    let sequence = trackers.entry(sid).or_default().observe(raw_seq, is_snapshot);
                    if source == "kalshi.orderbook" && matches!(sequence, SequenceState::Gap { .. }) {
                        request_snapshot_refresh(&mut sink, book_sid, ticker).await?;
                    }
                    let now = crate::unix_now_ns();
                    let event = EventEnvelope {
                        source_id: SourceId::new(source),
                        market_generation: generation,
                        source_event_time: source_time,
                        exchange_time,
                        local_receive_monotonic_ns: now,
                        normalized_monotonic_ns: now,
                        sequence,
                        payload,
                    };
                    if out.send(event).await.is_err() { return Ok(()); }
                }
            }
        }
    }
}

async fn request_snapshot_refresh(
    sink: &mut futures_util::stream::SplitSink<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        Message,
    >,
    sid: Option<u64>,
    ticker: &str,
) -> Result<()> {
    if let Some(sid) = sid {
        let refresh = json!({"id": 900, "cmd": "update_subscription", "params": {"sids": [sid], "market_tickers": [ticker], "action": "get_snapshot"}});
        sink.send(Message::Text(serde_json::to_string(&refresh)?.into()))
            .await?;
    }
    Ok(())
}

fn subscribed_sid(value: &Value) -> Option<(u64, u64)> {
    if value.get("type").and_then(Value::as_str) != Some("subscribed") {
        return None;
    }
    Some((
        value.get("id").and_then(Value::as_u64)?,
        value
            .get("msg")
            .and_then(|m| m.get("sid"))
            .and_then(Value::as_u64)?,
    ))
}

type NormalizedFrame = (
    String,
    Option<u64>,
    NormalizedPayload,
    Option<OffsetDateTime>,
    Option<OffsetDateTime>,
    bool,
);

fn normalize_frame(value: &Value) -> Option<NormalizedFrame> {
    let kind = value.get("type")?.as_str()?;
    let msg = value.get("msg").unwrap_or(value);
    let sequence = value
        .get("seq")
        .or_else(|| msg.get("seq"))
        .and_then(Value::as_u64);
    match kind {
        "orderbook_snapshot" => {
            let yes_bids = parse_levels(
                msg.get("yes_dollars_fp")
                    .or_else(|| msg.get("yes_dollars"))
                    .or_else(|| msg.get("yes")),
            );
            let no_bids = parse_levels(
                msg.get("no_dollars_fp")
                    .or_else(|| msg.get("no_dollars"))
                    .or_else(|| msg.get("no")),
            );
            Some((
                "kalshi.orderbook".into(),
                sequence,
                NormalizedPayload::OrderBookSnapshot { yes_bids, no_bids },
                message_timestamp(msg),
                message_timestamp(msg),
                true,
            ))
        }
        "orderbook_delta" => {
            let side = match msg.get("side")?.as_str()? {
                "yes" => observer_domain::OutcomeSide::Yes,
                "no" => observer_domain::OutcomeSide::No,
                _ => return None,
            };
            let price = decimal_from(
                msg.get("price_dollars").or_else(|| msg.get("price")),
                NumericRole::PriceDollars,
            )?;
            let quantity = decimal_from(
                msg.get("delta_fp").or_else(|| msg.get("delta")),
                NumericRole::QuantityOrCount,
            )?;
            Some((
                "kalshi.orderbook".into(),
                sequence,
                NormalizedPayload::OrderBookDelta {
                    side,
                    price,
                    quantity,
                },
                message_timestamp(msg),
                message_timestamp(msg),
                false,
            ))
        }
        "trade" => {
            let yes_price = decimal_from(
                msg.get("yes_price_dollars")
                    .or_else(|| msg.get("yes_price")),
                NumericRole::PriceDollars,
            )?;
            let no_price = decimal_from(
                msg.get("no_price_dollars").or_else(|| msg.get("no_price")),
                NumericRole::PriceDollars,
            )?;
            let quantity = decimal_from(
                msg.get("count_fp").or_else(|| msg.get("count")),
                NumericRole::QuantityOrCount,
            )?;
            let taker_side = match msg.get("taker_side").and_then(Value::as_str) {
                Some("yes") => Some(observer_domain::OutcomeSide::Yes),
                Some("no") => Some(observer_domain::OutcomeSide::No),
                _ => None,
            };
            let id = msg
                .get("trade_id")
                .or_else(|| msg.get("id"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            Some((
                "kalshi.trade".into(),
                sequence,
                NormalizedPayload::Trade {
                    id,
                    yes_price,
                    no_price,
                    quantity,
                    taker_side,
                },
                message_timestamp(msg),
                message_timestamp(msg),
                false,
            ))
        }
        "ticker" => {
            let yes_bid = decimal_from(
                msg.get("yes_bid_dollars").or_else(|| msg.get("yes_bid")),
                NumericRole::PriceDollars,
            );
            let yes_ask = decimal_from(
                msg.get("yes_ask_dollars").or_else(|| msg.get("yes_ask")),
                NumericRole::PriceDollars,
            );
            let last_price = decimal_from(
                msg.get("price_dollars").or_else(|| msg.get("price")),
                NumericRole::PriceDollars,
            );
            let volume = decimal_from(
                msg.get("volume_fp").or_else(|| msg.get("volume")),
                NumericRole::QuantityOrCount,
            );
            let open_interest = decimal_from(
                msg.get("open_interest_fp")
                    .or_else(|| msg.get("open_interest")),
                NumericRole::QuantityOrCount,
            );
            Some((
                "kalshi.ticker".into(),
                sequence,
                NormalizedPayload::Ticker {
                    yes_bid,
                    yes_ask,
                    last_price,
                    volume,
                    open_interest,
                },
                message_timestamp(msg),
                message_timestamp(msg),
                false,
            ))
        }
        "cfbenchmarks_value" => normalize_cf(msg, sequence),
        "market_lifecycle_v2" | "market_lifecycle" => {
            let ticker = msg
                .get("market_ticker")
                .or_else(|| msg.get("ticker"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let status = lifecycle_status(
                msg.get("event_type")
                    .or_else(|| msg.get("status"))
                    .and_then(Value::as_str),
            );
            Some((
                "kalshi.lifecycle".into(),
                sequence,
                NormalizedPayload::Lifecycle {
                    ticker,
                    status,
                    detail: msg.clone(),
                },
                None,
                None,
                false,
            ))
        }
        "error" => {
            warn!(frame=?value, "Kalshi stream error frame");
            None
        }
        _ => None,
    }
}

fn parse_levels(value: Option<&Value>) -> Vec<crate::normalized::Level> {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|level| {
            let pair = level.as_array()?;
            Some(crate::normalized::Level {
                price: decimal_from(pair.first(), NumericRole::PriceDollars)?,
                quantity: decimal_from(pair.get(1), NumericRole::QuantityOrCount)?,
            })
        })
        .collect()
}

#[derive(Clone, Copy)]
enum NumericRole {
    PriceDollars,
    QuantityOrCount,
}

fn decimal_from(value: Option<&Value>, role: NumericRole) -> Option<rust_decimal::Decimal> {
    let value = value?;
    if let Some(raw) = value.as_str() {
        return raw.parse().ok();
    }
    if let Some(raw) = value.as_f64() {
        if raw.fract() != 0.0 {
            return rust_decimal::Decimal::from_f64_retain(raw);
        }
    }
    let integer = value
        .as_i64()
        .or_else(|| value.as_u64().map(|n| n as i64))?;
    match role {
        NumericRole::PriceDollars => Some(rust_decimal::Decimal::new(integer, 2)),
        NumericRole::QuantityOrCount => Some(rust_decimal::Decimal::from(integer)),
    }
}

fn parse_timestamp(value: Option<&Value>) -> Option<OffsetDateTime> {
    let value = value?;
    if let Some(s) = value.as_str() {
        OffsetDateTime::parse(s, &Rfc3339).ok()
    } else if let Some(ms) = value.as_i64() {
        OffsetDateTime::from_unix_timestamp_nanos(ms as i128 * 1_000_000).ok()
    } else {
        None
    }
}

fn message_timestamp(msg: &Value) -> Option<OffsetDateTime> {
    parse_timestamp(
        msg.get("time")
            .or_else(|| msg.get("created_time"))
            .or_else(|| msg.get("ts_ms")),
    )
}

fn normalize_cf(msg: &Value, sequence: Option<u64>) -> Option<NormalizedFrame> {
    let identifier = msg
        .get("index_id")
        .or_else(|| msg.get("index_ticker"))
        .or_else(|| msg.get("ticker"))
        .and_then(Value::as_str)?
        .to_string();
    let parsed_data = msg
        .get("data")
        .and_then(Value::as_str)
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let data = parsed_data
        .as_ref()
        .or_else(|| msg.get("data").filter(|value| value.is_object()))
        .unwrap_or(msg);
    let value = decimal_from(
        data.get("value").or_else(|| msg.get("value")),
        NumericRole::PriceDollars,
    )?;
    let source_time = parse_timestamp(
        data.get("time")
            .or_else(|| data.get("timestamp"))
            .or_else(|| data.get("source_timestamp")),
    );
    let received_at = parse_timestamp(msg.get("received_at"));
    let avg_60s = parse_window(msg.get("avg_60s_data"));
    let final_minute = parse_window(msg.get("last_60s_windowed_average_15min"));
    Some((
        "kalshi.cfbenchmarks_value".into(),
        sequence,
        NormalizedPayload::Benchmark {
            identifier,
            value,
            avg_60s,
            final_minute,
            received_at,
            raw: msg.clone(),
        },
        source_time,
        received_at,
        false,
    ))
}

fn parse_window(value: Option<&Value>) -> Option<crate::normalized::WindowAverage> {
    let value = value?;
    Some(crate::normalized::WindowAverage {
        value: decimal_from(
            value.get("value").or_else(|| value.get("average")),
            NumericRole::PriceDollars,
        )?,
        count: value
            .get("window_size")
            .or_else(|| value.get("count"))
            .or_else(|| value.get("observation_count"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32,
        window_start: parse_timestamp(
            value
                .get("window_start_ts_ms")
                .or_else(|| value.get("window_start")),
        ),
        window_end: parse_timestamp(
            value
                .get("window_end_ts_exclusive")
                .or_else(|| value.get("window_end")),
        ),
    })
}

fn lifecycle_status(raw: Option<&str>) -> observer_domain::MarketStatus {
    match raw.unwrap_or_default() {
        "created" | "unopened" => observer_domain::MarketStatus::Unopened,
        "activated" | "open" => observer_domain::MarketStatus::Open,
        "deactivated" | "paused" => observer_domain::MarketStatus::Paused,
        "closed" => observer_domain::MarketStatus::Closed,
        "determined" => observer_domain::MarketStatus::Determined,
        "settled" | "finalized" => observer_domain::MarketStatus::Settled,
        _ => observer_domain::MarketStatus::Unknown,
    }
}

// Re-export because tungstenite's request type uses the http crate.
pub use tokio_tungstenite::tungstenite::http;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn terminal_auth_errors_stop_reconnects() {
        assert!(auth_error_is_terminal("HTTP error: 401 Unauthorized"));
        assert!(auth_error_is_terminal("HTTP error: 403 Forbidden"));
        assert!(!auth_error_is_terminal("HTTP error: 502 Bad Gateway"));
    }

    #[test]
    fn subscriptions_are_selected_market_only() {
        let items = KalshiSubscription::selected_market(1, "KXHYPE15M-TEST", Some("HYPEUSD_RTI"));
        let text = serde_json::to_string(&items).unwrap();
        assert!(text.contains("KXHYPE15M-TEST"));
        assert!(text.contains("orderbook_delta"));
        assert!(text.contains("cfbenchmarks_value"));
        assert!(text.contains("index_ids"));
        assert!(!text.contains("index_tickers"));
    }

    #[test]
    fn parses_current_fixed_point_orderbook_snapshot_shape() {
        let frame = json!({
            "type": "orderbook_snapshot",
            "sid": 2,
            "seq": 2,
            "msg": {
                "market_ticker": "KXHYPE15M-TEST",
                "yes_dollars_fp": [["0.0800", "300.00"]],
                "no_dollars_fp": [["0.5600", "146.00"]]
            }
        });
        let normalized = normalize_frame(&frame).unwrap();
        match normalized.2 {
            NormalizedPayload::OrderBookSnapshot { yes_bids, no_bids } => {
                assert_eq!(yes_bids[0].price, "0.0800".parse().unwrap());
                assert_eq!(yes_bids[0].quantity, "300.00".parse().unwrap());
                assert_eq!(no_bids[0].price, "0.5600".parse().unwrap());
            }
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    #[test]
    fn parses_current_cf_value_and_window_shape() {
        let frame = json!({
            "type": "cfbenchmarks_value",
            "sid": 1,
            "seq": 42,
            "msg": {
                "index_id": "HYPEUSD_RTI",
                "received_at": 1710000000123_i64,
                "data": "{\"type\":\"value\",\"id\":\"HYPEUSD_RTI\",\"time\":1710000000123,\"value\":\"56.7318\"}",
                "avg_60s_data": {
                    "value": "56.7000",
                    "window_size": 3,
                    "window_start_ts_ms": 1709999940123_i64,
                    "window_end_ts_exclusive": 1710000000123_i64
                },
                "last_60s_windowed_average_15min": {
                    "value": "56.7100",
                    "window_size": 14,
                    "window_start_ts_ms": 1709999980000_i64,
                    "window_end_ts_exclusive": 1710000000123_i64
                }
            }
        });
        let normalized = normalize_frame(&frame).unwrap();
        match normalized.2 {
            NormalizedPayload::Benchmark {
                identifier,
                value,
                avg_60s,
                final_minute,
                ..
            } => {
                assert_eq!(identifier, "HYPEUSD_RTI");
                assert_eq!(value, "56.7318".parse().unwrap());
                assert_eq!(avg_60s.unwrap().count, 3);
                assert_eq!(final_minute.unwrap().count, 14);
            }
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    #[test]
    fn integer_prices_are_cents_and_integer_counts_are_contracts() {
        assert_eq!(
            decimal_from(Some(&serde_json::json!(57)), NumericRole::PriceDollars),
            Some(rust_decimal::Decimal::new(57, 2))
        );
        assert_eq!(
            decimal_from(Some(&serde_json::json!(10)), NumericRole::QuantityOrCount),
            Some(rust_decimal::Decimal::from(10))
        );
        assert_eq!(
            decimal_from(Some(&serde_json::json!("0.57")), NumericRole::PriceDollars),
            Some(rust_decimal::Decimal::new(57, 2))
        );
    }
}
