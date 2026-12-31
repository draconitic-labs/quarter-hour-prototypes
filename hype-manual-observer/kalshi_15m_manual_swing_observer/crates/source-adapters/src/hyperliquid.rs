use anyhow::{anyhow, Result};
use futures_util::{SinkExt, StreamExt};
use observer_domain::{Asset, EventEnvelope, MarketGeneration, SequenceState, SourceId};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::str::FromStr;
use time::OffsetDateTime;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{reconnect::wait_backoff, NativePriceKind, NormalizedPayload};

pub const MAINNET_WS: &str = "wss://api.hyperliquid.xyz/ws";
pub const MAINNET_INFO: &str = "https://api.hyperliquid.xyz/info";

#[derive(Debug, Clone)]
pub struct HypeInstruments {
    pub spot_coin: String,
    pub perpetual_coin: String,
}

/// Resolve live HYPE spot and perpetual identifiers from current metadata.
/// The numeric spot identifier is not compiled into the binary.
pub async fn resolve_hype_instruments() -> Result<HypeInstruments> {
    let client = reqwest::Client::builder()
        .user_agent("kalshi-15m-manual-swing-observer/0.1")
        .build()?;
    let spot_meta: Value = client
        .post(MAINNET_INFO)
        .json(&json!({"type": "spotMeta"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let tokens = spot_meta
        .get("tokens")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let universe = spot_meta
        .get("universe")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let hype_index = tokens.iter().find_map(|token| {
        (token.get("name").and_then(Value::as_str) == Some("HYPE"))
            .then_some(token.get("index")?.as_u64()?)
    });
    let spot_coin = hype_index
        .and_then(|index| {
            universe.iter().find_map(|pair| {
                let pair_tokens = pair.get("tokens")?.as_array()?;
                let first = pair_tokens.first()?.as_u64()?;
                if first == index {
                    pair.get("name").and_then(Value::as_str).map(str::to_string)
                } else {
                    None
                }
            })
        })
        .ok_or_else(|| anyhow!("current Hyperliquid spot metadata did not expose a HYPE pair"))?;
    Ok(HypeInstruments {
        spot_coin,
        perpetual_coin: "HYPE".into(),
    })
}

/// Build the public subscription frames for a dynamically discovered HYPE symbol.
pub fn hype_subscription_frames(spot_coin: &str, perpetual_coin: &str) -> Vec<Value> {
    vec![
        subscription("l2Book", json!({"coin": spot_coin})),
        subscription("bbo", json!({"coin": spot_coin})),
        subscription("trades", json!({"coin": spot_coin})),
        subscription("candle", json!({"coin": spot_coin, "interval": "1m"})),
        subscription("l2Book", json!({"coin": perpetual_coin})),
        subscription("bbo", json!({"coin": perpetual_coin})),
        subscription("trades", json!({"coin": perpetual_coin})),
        subscription("activeAssetCtx", json!({"coin": perpetual_coin})),
        subscription("allMids", json!({})),
    ]
}

fn subscription(kind: &str, params: Value) -> Value {
    let mut subscription = serde_json::Map::new();
    subscription.insert("type".into(), Value::String(kind.into()));
    if let Some(object) = params.as_object() {
        for (key, value) in object {
            subscription.insert(key.clone(), value.clone());
        }
    }
    json!({"method": "subscribe", "subscription": subscription})
}

pub async fn run_hype_stream(
    instruments: HypeInstruments,
    generation: MarketGeneration,
    out: mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: CancellationToken,
) -> Result<()> {
    let mut attempt = 0u32;
    loop {
        if cancellation.is_cancelled() {
            return Ok(());
        }
        match connect_and_read(&instruments, generation, &out, &cancellation).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                warn!(%error, attempt, "hyperliquid stream ended");
                let _ = out
                    .send(envelope(
                        generation,
                        "hyperliquid.hype",
                        SequenceState::Unsequenced,
                        NormalizedPayload::SourceState {
                            message: format!("hyperliquid reconnecting after {error}"),
                        },
                        None,
                    ))
                    .await;
                if !wait_backoff(attempt, &cancellation).await {
                    return Ok(());
                }
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

async fn connect_and_read(
    instruments: &HypeInstruments,
    generation: MarketGeneration,
    out: &mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let (socket, _) = connect_async(MAINNET_WS).await?;
    let (mut sink, mut stream) = socket.split();
    for frame in hype_subscription_frames(&instruments.spot_coin, &instruments.perpetual_coin) {
        sink.send(Message::Text(serde_json::to_string(&frame)?.into()))
            .await?;
    }
    info!(spot=%instruments.spot_coin, perp=%instruments.perpetual_coin, generation, "hyperliquid HYPE subscribed");
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => {
                let _ = sink.send(Message::Close(None)).await;
                return Ok(());
            }
            frame = stream.next() => {
                let Some(frame) = frame else { return Err(anyhow!("hyperliquid websocket ended")); };
                let frame = frame?;
                if !frame.is_text() { continue; }
                let value: Value = serde_json::from_str(frame.to_text()?)?;
                for payload in normalize_hyperliquid(&value, instruments) {
                    let now = crate::unix_now_ns();
                    let event = EventEnvelope {
                        source_id: SourceId::new("hyperliquid.hype"),
                        market_generation: generation,
                        source_event_time: payload.1,
                        exchange_time: payload.1,
                        local_receive_monotonic_ns: now,
                        normalized_monotonic_ns: now,
                        sequence: SequenceState::Unsequenced,
                        payload: payload.0,
                    };
                    if out.send(event).await.is_err() { return Ok(()); }
                }
            }
        }
    }
}

fn normalize_hyperliquid(
    value: &Value,
    instruments: &HypeInstruments,
) -> Vec<(NormalizedPayload, Option<OffsetDateTime>)> {
    let channel = value
        .get("channel")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let data = value.get("data").unwrap_or(value);
    match channel {
        "allMids" => {
            let mids = data
                .get("mids")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let mut out = Vec::new();
            if let Some(spot) = decimal_value(mids.get(&instruments.spot_coin)) {
                out.push((
                    native(spot, NativePriceKind::Mid, &instruments.spot_coin, "spot"),
                    None,
                ));
            }
            if let Some(perp) = decimal_value(mids.get(&instruments.perpetual_coin)) {
                out.push((
                    native(
                        perp,
                        NativePriceKind::Mid,
                        &instruments.perpetual_coin,
                        "perp",
                    ),
                    None,
                ));
            }
            out
        }
        "bbo" => {
            let coin = data.get("coin").and_then(Value::as_str).unwrap_or_default();
            let kind = if coin == instruments.spot_coin {
                NativePriceKind::Spot
            } else {
                NativePriceKind::Perpetual
            };
            let bid = data
                .get("bbo")
                .and_then(Value::as_array)
                .and_then(|x| x.first())
                .and_then(|x| decimal_value(x.get("px").or(Some(x))));
            let ask = data
                .get("bbo")
                .and_then(Value::as_array)
                .and_then(|x| x.get(1))
                .and_then(|x| decimal_value(x.get("px").or(Some(x))));
            match (bid, ask) {
                (Some(b), Some(a)) => {
                    vec![(native((b + a) / Decimal::from(2), kind, coin, "bbo"), None)]
                }
                _ => Vec::new(),
            }
        }
        "trades" => data
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|trade| {
                let coin = trade
                    .get("coin")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let price = decimal_value(trade.get("px"))?;
                let quantity = decimal_value(trade.get("sz"))?;
                let is_buy = match trade.get("side").and_then(Value::as_str) {
                    Some("B") | Some("Buy") | Some("buy") => Some(true),
                    Some("A") | Some("Sell") | Some("sell") => Some(false),
                    _ => None,
                };
                let time = trade.get("time").and_then(Value::as_i64).and_then(|ms| {
                    OffsetDateTime::from_unix_timestamp_nanos(ms as i128 * 1_000_000).ok()
                });
                Some((
                    NormalizedPayload::NativeTrade {
                        asset: Asset::Hype,
                        venue: "hyperliquid".into(),
                        instrument: coin.into(),
                        price,
                        quantity,
                        is_buy,
                    },
                    time,
                ))
            })
            .collect(),
        "activeAssetCtx" => {
            let ctx = data.get("ctx").unwrap_or(data);
            let coin = data.get("coin").and_then(Value::as_str).unwrap_or("HYPE");
            let mut out = Vec::new();
            if let Some(mark) = decimal_value(ctx.get("markPx")) {
                out.push((native(mark, NativePriceKind::Mark, coin, "mark"), None));
            }
            if let Some(oracle) = decimal_value(ctx.get("oraclePx")) {
                out.push((
                    native(oracle, NativePriceKind::Oracle, coin, "oracle"),
                    None,
                ));
            }
            out
        }
        "l2Book" => {
            let coin = data.get("coin").and_then(Value::as_str).unwrap_or_default();
            let levels = data.get("levels").and_then(Value::as_array);
            let bid = levels
                .and_then(|x| x.first())
                .and_then(Value::as_array)
                .and_then(|x| x.first())
                .and_then(|x| decimal_value(x.get("px")));
            let ask = levels
                .and_then(|x| x.get(1))
                .and_then(Value::as_array)
                .and_then(|x| x.first())
                .and_then(|x| decimal_value(x.get("px")));
            let kind = if coin == instruments.spot_coin {
                NativePriceKind::Spot
            } else {
                NativePriceKind::Perpetual
            };
            match (bid, ask) {
                (Some(b), Some(a)) => vec![(
                    native((b + a) / Decimal::from(2), kind, coin, "book_mid"),
                    None,
                )],
                _ => Vec::new(),
            }
        }
        _ => Vec::new(),
    }
}

fn native(
    value: Decimal,
    kind: NativePriceKind,
    instrument: &str,
    _role: &str,
) -> NormalizedPayload {
    NormalizedPayload::NativePrice {
        asset: Asset::Hype,
        venue: "hyperliquid".into(),
        instrument: instrument.into(),
        value,
        kind,
    }
}

fn decimal_value(value: Option<&Value>) -> Option<Decimal> {
    let value = value?;
    if let Some(raw) = value.as_str() {
        Decimal::from_str(raw).ok()
    } else if let Some(raw) = value.as_f64() {
        Decimal::from_f64_retain(raw)
    } else {
        None
    }
}

fn envelope(
    generation: MarketGeneration,
    source: &str,
    sequence: SequenceState,
    payload: NormalizedPayload,
    source_time: Option<OffsetDateTime>,
) -> EventEnvelope<NormalizedPayload> {
    EventEnvelope {
        source_id: SourceId::new(source),
        market_generation: generation,
        source_event_time: source_time,
        exchange_time: source_time,
        local_receive_monotonic_ns: crate::unix_now_ns(),
        normalized_monotonic_ns: crate::unix_now_ns(),
        sequence,
        payload,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_spot_and_perpetual_subscriptions_distinct() {
        let frames = hype_subscription_frames("@107", "HYPE");
        let text = serde_json::to_string(&frames).unwrap();
        assert!(text.contains("@107"));
        assert!(text.contains("HYPE"));
        assert!(text.contains("l2Book"));
        assert!(text.contains("activeAssetCtx"));
    }
}
