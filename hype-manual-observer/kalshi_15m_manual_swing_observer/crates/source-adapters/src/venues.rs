//! Public constituent venue adapters for benchmark reconstruction.
//! Symbols are resolved at runtime. These are not compiled product allowlists.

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

#[derive(Debug, Clone, Copy)]
pub enum ConstituentVenue {
    Coinbase,
    Kraken,
    Bitstamp,
}

impl ConstituentVenue {
    pub fn name(self) -> &'static str {
        match self {
            Self::Coinbase => "coinbase",
            Self::Kraken => "kraken",
            Self::Bitstamp => "bitstamp",
        }
    }

    pub fn source_id(self, asset: Asset) -> String {
        format!("{}.{}", self.name(), asset.symbol().to_ascii_lowercase())
    }
}

#[derive(Debug, Clone)]
pub struct VenueBinding {
    pub venue: ConstituentVenue,
    pub asset: Asset,
    pub symbol: String,
    pub endpoint: String,
}

pub async fn resolve_hype_bindings() -> Vec<VenueBinding> {
    resolve_public_bindings(Asset::Hype)
}

/// Public constituent/leader bindings for the selected asset only.
/// Symbols are a maintained hard-coded map, not live instrument discovery.
pub fn resolve_public_bindings(asset: Asset) -> Vec<VenueBinding> {
    let Some((coinbase, kraken, bitstamp)) = public_symbols(asset) else {
        return Vec::new();
    };
    let mut bindings = vec![
        VenueBinding {
            venue: ConstituentVenue::Coinbase,
            asset,
            symbol: coinbase.into(),
            endpoint: "wss://advanced-trade-ws.coinbase.com".into(),
        },
        VenueBinding {
            venue: ConstituentVenue::Kraken,
            asset,
            symbol: kraken.into(),
            endpoint: "wss://ws.kraken.com/v2".into(),
        },
    ];
    if let Some(bitstamp) = bitstamp {
        bindings.push(VenueBinding {
            venue: ConstituentVenue::Bitstamp,
            asset,
            symbol: bitstamp.into(),
            endpoint: "wss://ws.bitstamp.net".into(),
        });
    }
    bindings
}

fn public_symbols(asset: Asset) -> Option<(&'static str, &'static str, Option<&'static str>)> {
    match asset {
        Asset::Bitcoin => Some(("BTC-USD", "BTC/USD", Some("btcusd"))),
        Asset::Ether => Some(("ETH-USD", "ETH/USD", Some("ethusd"))),
        Asset::Solana => Some(("SOL-USD", "SOL/USD", Some("solusd"))),
        Asset::Xrp => Some(("XRP-USD", "XRP/USD", Some("xrpusd"))),
        Asset::Dogecoin => Some(("DOGE-USD", "DOGE/USD", Some("dogeusd"))),
        Asset::Bnb => Some(("BNB-USD", "BNB/USD", None)),
        Asset::Hype => Some(("HYPE-USD", "HYPE/USD", Some("hypeusd"))),
        Asset::Near => Some(("NEAR-USD", "NEAR/USD", None)),
        Asset::Zcash => Some(("ZEC-USD", "ZEC/USD", None)),
        Asset::Ton => Some(("TON-USD", "TON/USD", None)),
        Asset::Cardano => Some(("ADA-USD", "ADA/USD", Some("adausd"))),
        Asset::BitcoinCash => Some(("BCH-USD", "BCH/USD", Some("bchusd"))),
        Asset::Composite | Asset::Unknown => None,
    }
}

pub async fn run_venue_stream(
    binding: VenueBinding,
    generation: MarketGeneration,
    out: mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: CancellationToken,
) -> Result<()> {
    let mut attempt = 0u32;
    loop {
        if cancellation.is_cancelled() {
            return Ok(());
        }
        let result = match binding.venue {
            ConstituentVenue::Coinbase => {
                run_coinbase(&binding, generation, &out, &cancellation).await
            }
            ConstituentVenue::Kraken => run_kraken(&binding, generation, &out, &cancellation).await,
            ConstituentVenue::Bitstamp => {
                run_bitstamp(&binding, generation, &out, &cancellation).await
            }
        };
        match result {
            Ok(()) => return Ok(()),
            Err(error) => {
                warn!(venue=binding.venue.name(), %error, attempt, "constituent stream ended");
                if !wait_backoff(attempt, &cancellation).await {
                    return Ok(());
                }
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

async fn run_coinbase(
    binding: &VenueBinding,
    generation: MarketGeneration,
    out: &mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let (socket, _) = connect_async(binding.endpoint.as_str()).await?;
    let (mut sink, mut stream) = socket.split();
    let subscribe = json!({
        "type": "subscribe",
        "product_ids": [binding.symbol],
        "channel": "market_trades"
    });
    sink.send(Message::Text(serde_json::to_string(&subscribe)?.into()))
        .await?;
    let heartbeat = json!({
        "type": "subscribe",
        "product_ids": [binding.symbol],
        "channel": "heartbeats"
    });
    sink.send(Message::Text(serde_json::to_string(&heartbeat)?.into()))
        .await?;
    let ticker = json!({
        "type": "subscribe",
        "product_ids": [binding.symbol],
        "channel": "ticker"
    });
    sink.send(Message::Text(serde_json::to_string(&ticker)?.into()))
        .await?;
    info!(symbol=%binding.symbol, generation, "coinbase constituent subscribed");
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => { let _ = sink.send(Message::Close(None)).await; return Ok(()); }
            frame = stream.next() => {
                let Some(frame) = frame else { return Err(anyhow!("coinbase websocket ended")); };
                let frame = frame?;
                if !frame.is_text() { continue; }
                let value: Value = serde_json::from_str(frame.to_text()?)?;
                for (payload, time) in parse_coinbase(&value, binding) {
                    if send(out, binding, generation, (), payload, time).await { return Ok(()); }
                }
            }
        }
    }
}

fn parse_coinbase(
    value: &Value,
    binding: &VenueBinding,
) -> Vec<(NormalizedPayload, Option<OffsetDateTime>)> {
    let mut out = Vec::new();
    let events = value
        .get("events")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for event in events {
        if let Some(trades) = event.get("trades").and_then(Value::as_array) {
            for trade in trades {
                if let Some(price) = decimal(trade.get("price")) {
                    out.push((
                        NormalizedPayload::NativeTrade {
                            asset: binding.asset,
                            venue: binding.venue.name().into(),
                            instrument: binding.symbol.clone(),
                            price,
                            quantity: decimal(trade.get("size")).unwrap_or(Decimal::ZERO),
                            is_buy: match trade.get("side").and_then(Value::as_str) {
                                Some("BUY") | Some("buy") => Some(true),
                                Some("SELL") | Some("sell") => Some(false),
                                _ => None,
                            },
                        },
                        parse_rfc3339(trade.get("time")),
                    ));
                    out.push((
                        native(binding, price, NativePriceKind::Spot),
                        parse_rfc3339(trade.get("time")),
                    ));
                }
            }
        }
        if let Some(tickers) = event.get("tickers").and_then(Value::as_array) {
            for ticker in tickers {
                if let Some(price) = decimal(ticker.get("price"))
                    .or_else(|| decimal(ticker.get("best_bid")))
                    .or_else(|| decimal(ticker.get("best_ask")))
                {
                    out.push((
                        native(binding, price, NativePriceKind::Spot),
                        parse_rfc3339(ticker.get("time")),
                    ));
                }
            }
        }
        if let Some(updates) = event.get("updates").and_then(Value::as_array) {
            let mut bid = None;
            let mut ask = None;
            for update in updates {
                let side = update
                    .get("side")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if let Some(price) = decimal(update.get("price_level")) {
                    if side.eq_ignore_ascii_case("bid") {
                        bid = Some(price);
                    }
                    if side.eq_ignore_ascii_case("offer") || side.eq_ignore_ascii_case("ask") {
                        ask = Some(price);
                    }
                }
            }
            if let (Some(b), Some(a)) = (bid, ask) {
                out.push((
                    native(binding, (b + a) / Decimal::from(2), NativePriceKind::Spot),
                    None,
                ));
            }
        }
    }
    if let Some(price) = decimal(value.get("price")) {
        out.push((
            native(binding, price, NativePriceKind::Spot),
            parse_rfc3339(value.get("time")),
        ));
    }
    out
}

async fn run_kraken(
    binding: &VenueBinding,
    generation: MarketGeneration,
    out: &mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let (socket, _) = connect_async(binding.endpoint.as_str()).await?;
    let (mut sink, mut stream) = socket.split();
    let subscribe = json!({
        "method": "subscribe",
        "params": {
            "channel": "ticker",
            "symbol": [binding.symbol]
        }
    });
    sink.send(Message::Text(serde_json::to_string(&subscribe)?.into()))
        .await?;
    let trades = json!({
        "method": "subscribe",
        "params": {
            "channel": "trade",
            "symbol": [binding.symbol]
        }
    });
    sink.send(Message::Text(serde_json::to_string(&trades)?.into()))
        .await?;
    info!(symbol=%binding.symbol, generation, "kraken constituent subscribed");
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => { let _ = sink.send(Message::Close(None)).await; return Ok(()); }
            frame = stream.next() => {
                let Some(frame) = frame else { return Err(anyhow!("kraken websocket ended")); };
                let frame = frame?;
                if !frame.is_text() { continue; }
                let value: Value = serde_json::from_str(frame.to_text()?)?;
                for (payload, time) in parse_kraken(&value, binding) {
                    if send(out, binding, generation, (), payload, time).await { return Ok(()); }
                }
            }
        }
    }
}

fn parse_kraken(
    value: &Value,
    binding: &VenueBinding,
) -> Vec<(NormalizedPayload, Option<OffsetDateTime>)> {
    let mut out = Vec::new();
    let channel = value
        .get("channel")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let rows = value
        .get("data")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    for row in rows {
        if channel == "ticker" {
            if let Some(last) = decimal(row.get("last"))
                .or_else(|| decimal(row.get("last").and_then(|x| x.get("price"))))
                .or_else(|| decimal(row.get("bid")))
                .or_else(|| decimal(row.get("ask")))
            {
                out.push((native(binding, last, NativePriceKind::Spot), None));
            }
        }
        if channel == "trade" {
            if let Some(price) = decimal(row.get("price")) {
                out.push((
                    NormalizedPayload::NativeTrade {
                        asset: binding.asset,
                        venue: binding.venue.name().into(),
                        instrument: binding.symbol.clone(),
                        price,
                        quantity: decimal(row.get("qty")).unwrap_or(Decimal::ZERO),
                        is_buy: match row.get("side").and_then(Value::as_str) {
                            Some("buy") => Some(true),
                            Some("sell") => Some(false),
                            _ => None,
                        },
                    },
                    None,
                ));
                out.push((native(binding, price, NativePriceKind::Spot), None));
            }
        }
    }
    out
}

async fn run_bitstamp(
    binding: &VenueBinding,
    generation: MarketGeneration,
    out: &mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let (socket, _) = connect_async(binding.endpoint.as_str()).await?;
    let (mut sink, mut stream) = socket.split();
    let live = json!({"event":"bts:subscribe","data":{"channel": format!("live_trades_{}", binding.symbol)}});
    let book = json!({"event":"bts:subscribe","data":{"channel": format!("order_book_{}", binding.symbol)}});
    sink.send(Message::Text(serde_json::to_string(&live)?.into()))
        .await?;
    sink.send(Message::Text(serde_json::to_string(&book)?.into()))
        .await?;
    info!(symbol=%binding.symbol, generation, "bitstamp constituent subscribed");
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => { let _ = sink.send(Message::Close(None)).await; return Ok(()); }
            frame = stream.next() => {
                let Some(frame) = frame else { return Err(anyhow!("bitstamp websocket ended")); };
                let frame = frame?;
                if !frame.is_text() { continue; }
                let value: Value = serde_json::from_str(frame.to_text()?)?;
                for (payload, time) in parse_bitstamp(&value, binding) {
                    if send(out, binding, generation, (), payload, time).await { return Ok(()); }
                }
            }
        }
    }
}

fn parse_bitstamp(
    value: &Value,
    binding: &VenueBinding,
) -> Vec<(NormalizedPayload, Option<OffsetDateTime>)> {
    let mut out = Vec::new();
    let data = value.get("data").unwrap_or(value);
    if let Some(price) = decimal(data.get("price")) {
        out.push((
            NormalizedPayload::NativeTrade {
                asset: binding.asset,
                venue: binding.venue.name().into(),
                instrument: binding.symbol.clone(),
                price,
                quantity: decimal(data.get("amount")).unwrap_or(Decimal::ZERO),
                is_buy: None,
            },
            data.get("timestamp")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<i64>().ok())
                .and_then(|s| OffsetDateTime::from_unix_timestamp(s).ok()),
        ));
        out.push((native(binding, price, NativePriceKind::Spot), None));
    }
    let bid = data
        .get("bids")
        .and_then(Value::as_array)
        .and_then(|x| x.first())
        .and_then(|level| decimal(level.get(0)));
    let ask = data
        .get("asks")
        .and_then(Value::as_array)
        .and_then(|x| x.first())
        .and_then(|level| decimal(level.get(0)));
    if let (Some(b), Some(a)) = (bid, ask) {
        out.push((
            native(binding, (b + a) / Decimal::from(2), NativePriceKind::Spot),
            None,
        ));
    }
    out
}

fn native(binding: &VenueBinding, value: Decimal, kind: NativePriceKind) -> NormalizedPayload {
    NormalizedPayload::NativePrice {
        asset: binding.asset,
        venue: binding.venue.name().into(),
        instrument: binding.symbol.clone(),
        value,
        kind,
    }
}

async fn send(
    out: &mpsc::Sender<EventEnvelope<NormalizedPayload>>,
    binding: &VenueBinding,
    generation: MarketGeneration,
    _start: (),
    payload: NormalizedPayload,
    source_time: Option<OffsetDateTime>,
) -> bool {
    let now = crate::unix_now_ns();
    out.send(EventEnvelope {
        source_id: SourceId::new(binding.venue.source_id(binding.asset)),
        market_generation: generation,
        source_event_time: source_time,
        exchange_time: source_time,
        local_receive_monotonic_ns: now,
        normalized_monotonic_ns: now,
        sequence: SequenceState::Unsequenced,
        payload,
    })
    .await
    .is_err()
}

fn decimal(value: Option<&Value>) -> Option<Decimal> {
    let value = value?;
    if let Some(raw) = value.as_str() {
        Decimal::from_str(raw).ok()
    } else if let Some(raw) = value.as_f64() {
        Decimal::from_f64_retain(raw)
    } else {
        None
    }
}

fn parse_rfc3339(value: Option<&Value>) -> Option<OffsetDateTime> {
    value
        .and_then(Value::as_str)
        .and_then(|s| OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_ids_are_venue_and_asset_specific() {
        assert_eq!(
            ConstituentVenue::Coinbase.source_id(Asset::Hype),
            "coinbase.hype"
        );
        assert_eq!(
            ConstituentVenue::Kraken.source_id(Asset::Hype),
            "kraken.hype"
        );
    }
}
