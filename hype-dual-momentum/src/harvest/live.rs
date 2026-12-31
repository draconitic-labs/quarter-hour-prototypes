//! Public discovery and selected-market books. Private orders use Kalshi V2.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::Context;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::str::FromStr;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::Message;

use super::terminal::HypeRtiSample;
use super::{
    books::{book_from_yes_no_bids, book_from_yes_top},
    discovery::{publish_discovery, MarketsDocument, PublishedDiscovery, RawMarket, RawSeries},
};
use crate::domain::PriceLevel;
use crate::execution_engine::kalshi::RsaPssSigner;
use crate::order_book::ExecutableMarketState;
use crate::source_catalog;

pub const HYPE_REFERENCE_ID: &str = "HYPEUSD_RTI";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct LifecycleUpdate {
    pub market_ticker: String,
    pub event_type: String,
    pub floor_strike: Option<Decimal>,
    pub result: Option<String>,
    pub source_unix_ms: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub enum PublicEvent {
    Book(ExecutableMarketState, u64),
    Reference(HypeRtiSample),
    Lifecycle(LifecycleUpdate),
}

/// Exact snapshot + contiguous-delta reducer. No state is published after a
/// gap; reconnecting the stream obtains a fresh snapshot.
#[derive(Debug, Clone)]
pub struct SequenceOrderBook {
    ticker: String,
    yes_bids: BTreeMap<Decimal, Decimal>,
    no_bids: BTreeMap<Decimal, Decimal>,
    last_sequence: Option<u64>,
}

impl SequenceOrderBook {
    pub fn new(ticker: impl Into<String>) -> Self {
        Self {
            ticker: ticker.into(),
            yes_bids: BTreeMap::new(),
            no_bids: BTreeMap::new(),
            last_sequence: None,
        }
    }

    pub fn last_sequence(&self) -> Option<u64> {
        self.last_sequence
    }

    pub fn apply(
        &mut self,
        value: &Value,
        observed_ns: u64,
    ) -> anyhow::Result<Option<ExecutableMarketState>> {
        let message_type = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !matches!(message_type, "orderbook_snapshot" | "orderbook_delta") {
            return Ok(None);
        }
        let sequence = value
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| anyhow::anyhow!("orderbook event missing sequence"))?;
        let msg = value
            .get("msg")
            .and_then(Value::as_object)
            .ok_or_else(|| anyhow::anyhow!("orderbook event missing msg"))?;
        let ticker = msg
            .get("market_ticker")
            .and_then(Value::as_str)
            .unwrap_or(&self.ticker);
        if ticker != self.ticker {
            anyhow::bail!("book ticker {ticker} is not selected {}", self.ticker);
        }
        if message_type == "orderbook_snapshot" {
            self.yes_bids = level_map(msg.get("yes_dollars_fp"))?;
            self.no_bids = level_map(msg.get("no_dollars_fp"))?;
            self.last_sequence = Some(sequence);
        } else {
            let Some(last) = self.last_sequence else {
                anyhow::bail!("orderbook delta before snapshot");
            };
            if sequence == last {
                return Ok(None);
            }
            if sequence != last.saturating_add(1) {
                anyhow::bail!(
                    "orderbook sequence gap: expected {}, got {sequence}",
                    last + 1
                );
            }
            let side = msg
                .get("side")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("delta missing side"))?;
            let price = decimal_opt(msg.get("price_dollars"))
                .ok_or_else(|| anyhow::anyhow!("delta missing price_dollars"))?;
            let delta = decimal_opt(msg.get("delta_fp"))
                .ok_or_else(|| anyhow::anyhow!("delta missing delta_fp"))?;
            let levels = match side {
                "yes" => &mut self.yes_bids,
                "no" => &mut self.no_bids,
                _ => anyhow::bail!("delta side is not yes/no"),
            };
            let next = levels.get(&price).copied().unwrap_or(Decimal::ZERO) + delta;
            if next <= Decimal::ZERO {
                levels.remove(&price);
            } else {
                levels.insert(price, next);
            }
            self.last_sequence = Some(sequence);
        }
        let market = book_from_yes_no_bids(
            self.ticker.clone(),
            map_levels(&self.yes_bids),
            map_levels(&self.no_bids),
            Decimal::new(1, 2),
            format!("ws-seq:{sequence}"),
            observed_ns,
        )
        .map_err(|error| anyhow::anyhow!(error))?;
        Ok(Some(market))
    }
}

pub const PRODUCTION_REST: &str = "https://external-api.kalshi.com/trade-api/v2";
pub const PRODUCTION_WS: &str = "wss://external-api-ws.kalshi.com/trade-api/ws/v2";

#[derive(Clone)]
pub struct PublicKalshi {
    rest: String,
    ws: String,
    http: reqwest::Client,
    signer: Option<RsaPssSigner>,
}

impl PublicKalshi {
    pub fn production() -> anyhow::Result<Self> {
        Self::new(PRODUCTION_REST, PRODUCTION_WS)
    }

    pub fn production_with_signer(signer: Option<RsaPssSigner>) -> anyhow::Result<Self> {
        let mut client = Self::new(PRODUCTION_REST, PRODUCTION_WS)?;
        client.signer = signer;
        Ok(client)
    }

    pub fn new(rest: impl Into<String>, ws: impl Into<String>) -> anyhow::Result<Self> {
        Ok(Self {
            rest: rest.into().trim_end_matches('/').to_owned(),
            ws: ws.into(),
            http: reqwest::Client::builder()
                .user_agent("hype-harvest/0.1")
                .timeout(Duration::from_secs(20))
                .build()
                .context("public kalshi client")?,
            signer: None,
        })
    }

    pub async fn discover_hype(&self) -> anyhow::Result<PublishedDiscovery> {
        let series: Value = self
            .http
            .get(format!(
                "{}/series/{}",
                self.rest,
                source_catalog::expected_series_ticker()
            ))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let series_obj = series.get("series").cloned().unwrap_or(series);
        let raw_series: RawSeries = serde_json::from_value(series_obj).unwrap_or_default();
        let mut markets: Vec<RawMarket> = Vec::new();
        let mut cursor: Option<String> = None;
        let mut successful_pages = 0u8;
        let mut attempts = 0u8;
        while successful_pages < 8 && attempts < 16 {
            attempts = attempts.saturating_add(1);
            let mut request = self.http.get(format!("{}/markets", self.rest)).query(&[
                ("series_ticker", source_catalog::expected_series_ticker()),
                ("status", "open"),
                ("limit", "20"),
            ]);
            if let Some(cursor) = cursor.as_deref() {
                request = request.query(&[("cursor", cursor)]);
            }
            let response = request.send().await?;
            if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                let exponent = attempts.min(5) as u32;
                tokio::time::sleep(Duration::from_millis(
                    100u64.saturating_mul(1u64 << exponent),
                ))
                .await;
                continue;
            }
            successful_pages = successful_pages.saturating_add(1);
            let body: Value = response.error_for_status()?.json().await?;
            if let Some(page) = body.get("markets").and_then(Value::as_array) {
                for market in page {
                    if let Ok(raw) = serde_json::from_value::<RawMarket>(market.clone()) {
                        markets.push(raw);
                    }
                }
            }
            cursor = body
                .get("cursor")
                .and_then(Value::as_str)
                .filter(|cursor| !cursor.is_empty())
                .map(ToOwned::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        let document = MarketsDocument {
            markets,
            series: Some(raw_series),
        };
        publish_discovery(
            &document,
            source_catalog::expected_series_ticker(),
            Utc::now(),
        )
        .map_err(anyhow::Error::msg)
    }

    pub async fn rest_orderbook(&self, ticker: &str) -> anyhow::Result<ExecutableMarketState> {
        let body: Value = self
            .http
            .get(format!("{}/markets/{ticker}/orderbook", self.rest))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        parse_orderbook_value(ticker, &body, 0)
    }

    pub fn subscribe_payload(ticker: &str) -> Value {
        json!({
            "id": 1,
            "cmd": "subscribe",
            "params": {
                "channels": ["orderbook_delta"],
                "market_tickers": [ticker],
                "use_yes_price": false
            }
        })
    }

    pub fn reference_subscribe_payload() -> Value {
        json!({
            "id": 2,
            "cmd": "subscribe",
            "params": {
                "channels": ["cfbenchmarks_value"],
                "index_ids": [HYPE_REFERENCE_ID]
            }
        })
    }

    pub fn lifecycle_subscribe_payload() -> Value {
        json!({
            "id": 3,
            "cmd": "subscribe",
            "params": { "channels": ["market_lifecycle_v2"] }
        })
    }

    pub async fn run_selected_book<F>(&self, ticker: String, mut on_book: F) -> anyhow::Result<()>
    where
        F: FnMut(ExecutableMarketState, u64) + Send,
    {
        self.stream_selected_book(ticker, |market, observed_ns| {
            on_book(market, observed_ns);
            true
        })
        .await
    }

    /// Stream public orderbook updates. `on_book` returning false stops the loop.
    pub async fn stream_selected_book<F>(
        &self,
        ticker: String,
        mut on_book: F,
    ) -> anyhow::Result<()>
    where
        F: FnMut(ExecutableMarketState, u64) -> bool + Send,
    {
        self.stream_selected_events(ticker, move |event| {
            if let PublicEvent::Book(market, observed_ns) = event {
                return on_book(market, observed_ns);
            }
            true
        })
        .await
    }

    pub async fn stream_selected_events<F>(
        &self,
        ticker: String,
        mut on_event: F,
    ) -> anyhow::Result<()>
    where
        F: FnMut(PublicEvent) -> bool + Send,
    {
        let mut request = self.ws.as_str().into_client_request()?;
        if let Some(signer) = &self.signer {
            let timestamp = Utc::now().timestamp_millis().to_string();
            let auth = signer.sign(&timestamp, &reqwest::Method::GET, "/trade-api/ws/v2")?;
            let (key_id, timestamp, signature) = auth.websocket_values();
            for (name, value) in [
                ("kalshi-access-key", key_id),
                ("kalshi-access-timestamp", timestamp),
                ("kalshi-access-signature", signature),
            ] {
                request.headers_mut().insert(
                    HeaderName::from_static(name),
                    HeaderValue::from_str(value).context("valid Kalshi websocket auth header")?,
                );
            }
        }
        let (stream, _) = connect_async(request).await?;
        let (mut sink, mut stream) = stream.split();
        for payload in [
            PublicKalshi::subscribe_payload(&ticker),
            PublicKalshi::reference_subscribe_payload(),
            PublicKalshi::lifecycle_subscribe_payload(),
        ] {
            sink.send(Message::Text(payload.to_string().into())).await?;
        }
        let mut book = SequenceOrderBook::new(&ticker);
        while let Some(message) = stream.next().await {
            let message = message?;
            let Message::Text(text) = message else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let observed_ns = now_ns();
            match value
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or_default()
            {
                "orderbook_snapshot" | "orderbook_delta" => {
                    if let Some(market) = book.apply(&value, observed_ns)? {
                        if !on_event(PublicEvent::Book(market, observed_ns)) {
                            break;
                        }
                    }
                }
                "cfbenchmarks_value" => {
                    if let Some(sample) = parse_hype_rti(&value, (observed_ns / 1_000_000) as i64)?
                    {
                        if !on_event(PublicEvent::Reference(sample)) {
                            break;
                        }
                    }
                }
                "market_lifecycle_v2" => {
                    if let Some(update) = parse_lifecycle(&value, &ticker)? {
                        if !on_event(PublicEvent::Lifecycle(update)) {
                            break;
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub async fn stream_selected_book_to(
        &self,
        ticker: String,
        tx: tokio::sync::mpsc::Sender<(ExecutableMarketState, u64)>,
    ) -> anyhow::Result<()> {
        self.stream_selected_book(ticker, move |market, observed_ns| {
            match tx.try_send((market, observed_ns)) {
                Ok(()) => true,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => true,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => false,
            }
        })
        .await
    }
}

pub fn parse_hype_rti(
    value: &Value,
    received_unix_ms: i64,
) -> anyhow::Result<Option<HypeRtiSample>> {
    if value.get("type").and_then(Value::as_str) != Some("cfbenchmarks_value") {
        return Ok(None);
    }
    let msg = value
        .get("msg")
        .ok_or_else(|| anyhow::anyhow!("reference missing msg"))?;
    if msg.get("index_id").and_then(Value::as_str) != Some(HYPE_REFERENCE_ID) {
        return Ok(None);
    }
    let wire: Value = serde_json::from_str(
        msg.get("data")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow::anyhow!("reference missing data"))?,
    )?;
    let sample = HypeRtiSample {
        value: decimal_opt(wire.get("value"))
            .ok_or_else(|| anyhow::anyhow!("reference value is not decimal"))?,
        upstream_unix_ms: wire
            .get("time")
            .and_then(Value::as_i64)
            .ok_or_else(|| anyhow::anyhow!("reference missing upstream time"))?,
        received_unix_ms,
        sequence: value.get("seq").and_then(Value::as_u64).unwrap_or(0),
        trailing_60s: msg
            .get("avg_60s_data")
            .and_then(|row| decimal_opt(row.get("value"))),
        final_window_average: msg
            .get("last_60s_windowed_average_15min")
            .and_then(|row| decimal_opt(row.get("value"))),
        final_window_count: msg
            .get("last_60s_windowed_average_15min")
            .and_then(|row| row.get("window_size"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32,
    };
    Ok(Some(sample))
}

pub fn parse_lifecycle(
    value: &Value,
    selected_ticker: &str,
) -> anyhow::Result<Option<LifecycleUpdate>> {
    if value.get("type").and_then(Value::as_str) != Some("market_lifecycle_v2") {
        return Ok(None);
    }
    let msg = value
        .get("msg")
        .ok_or_else(|| anyhow::anyhow!("lifecycle missing msg"))?;
    let ticker = msg
        .get("market_ticker")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("lifecycle missing ticker"))?;
    if ticker != selected_ticker {
        return Ok(None);
    }
    Ok(Some(LifecycleUpdate {
        market_ticker: ticker.into(),
        event_type: msg
            .get("event_type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .into(),
        floor_strike: msg
            .get("floor_strike")
            .and_then(|value| decimal_opt(Some(value)))
            .or_else(|| {
                msg.get("additional_metadata")
                    .and_then(|metadata| metadata.get("floor_strike"))
                    .and_then(|value| decimal_opt(Some(value)))
            }),
        result: msg.get("result").and_then(Value::as_str).map(str::to_owned),
        source_unix_ms: msg
            .get("determination_ts")
            .and_then(Value::as_i64)
            .map(|seconds| seconds.saturating_mul(1_000))
            .or_else(|| {
                msg.get("settled_ts")
                    .and_then(Value::as_i64)
                    .map(|seconds| seconds.saturating_mul(1_000))
            }),
    }))
}

fn level_map(value: Option<&Value>) -> anyhow::Result<BTreeMap<Decimal, Decimal>> {
    let Some(Value::Array(rows)) = value else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();
    for row in rows {
        let Value::Array(pair) = row else {
            anyhow::bail!("book level is not an array");
        };
        if pair.len() < 2 {
            anyhow::bail!("book level is incomplete");
        }
        let price =
            decimal_opt(Some(&pair[0])).ok_or_else(|| anyhow::anyhow!("invalid level price"))?;
        let quantity =
            decimal_opt(Some(&pair[1])).ok_or_else(|| anyhow::anyhow!("invalid level quantity"))?;
        if quantity > Decimal::ZERO {
            out.insert(price, quantity);
        }
    }
    Ok(out)
}

fn map_levels(levels: &BTreeMap<Decimal, Decimal>) -> Vec<PriceLevel> {
    levels
        .iter()
        .map(|(price, quantity)| PriceLevel {
            price: *price,
            quantity: *quantity,
        })
        .collect()
}

pub fn parse_orderbook_value(
    expected_ticker: &str,
    value: &Value,
    observed_ns: u64,
) -> anyhow::Result<ExecutableMarketState> {
    let msg = value.get("msg").unwrap_or(value);
    let ticker = msg
        .get("market_ticker")
        .or_else(|| msg.get("ticker"))
        .and_then(Value::as_str)
        .unwrap_or(expected_ticker);
    if ticker != expected_ticker && !expected_ticker.is_empty() {
        anyhow::bail!("book ticker {ticker} is not selected {expected_ticker}");
    }
    if let Some(orderbook) = msg
        .get("orderbook_fp")
        .or_else(|| value.get("orderbook_fp"))
    {
        let yes = levels_from(
            orderbook
                .get("yes_dollars")
                .or_else(|| orderbook.get("yes_dollars_fp")),
        );
        let no = levels_from(
            orderbook
                .get("no_dollars")
                .or_else(|| orderbook.get("no_dollars_fp")),
        );
        return book_from_yes_no_bids(
            ticker,
            yes,
            no,
            Decimal::new(1, 2),
            "rest-orderbook",
            observed_ns,
        )
        .map_err(|error| anyhow::anyhow!(error));
    }
    if let Some(yes) = msg.get("yes_dollars_fp") {
        let no = msg.get("no_dollars_fp");
        return book_from_yes_no_bids(
            ticker,
            levels_from(Some(yes)),
            levels_from(no),
            Decimal::new(1, 2),
            "ws-orderbook",
            observed_ns,
        )
        .map_err(|error| anyhow::anyhow!(error));
    }
    let yb = decimal_opt(msg.get("yes_bid_dollars")).or_else(|| decimal_opt(msg.get("yb")));
    let ya = decimal_opt(msg.get("yes_ask_dollars")).or_else(|| decimal_opt(msg.get("ya")));
    if let (Some(yb), Some(ya)) = (yb, ya) {
        return book_from_yes_top(
            ticker,
            yb,
            decimal_opt(msg.get("ybq")).unwrap_or(Decimal::ONE),
            ya,
            decimal_opt(msg.get("yaq")).unwrap_or(Decimal::ONE),
            Decimal::new(1, 2),
            "top-orderbook",
            observed_ns,
        )
        .map_err(|error| anyhow::anyhow!(error));
    }
    anyhow::bail!("orderbook payload missing executable levels")
}

fn levels_from(value: Option<&Value>) -> Vec<PriceLevel> {
    let Some(Value::Array(rows)) = value else {
        return Vec::new();
    };
    rows.iter()
        .filter_map(|row| {
            let (price, qty) = match row {
                Value::Array(pair) if pair.len() >= 2 => {
                    (decimal_opt(Some(&pair[0]))?, decimal_opt(Some(&pair[1]))?)
                }
                _ => return None,
            };
            Some(PriceLevel {
                price,
                quantity: qty,
            })
        })
        .collect()
}

fn decimal_opt(value: Option<&Value>) -> Option<Decimal> {
    match value? {
        Value::String(text) => Decimal::from_str(text).ok(),
        Value::Number(number) => number
            .as_f64()
            .and_then(|float| Decimal::from_str(&float.to_string()).ok()),
        _ => None,
    }
}

fn now_ns() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequence_book_applies_snapshot_delta_duplicate_and_rejects_gap() {
        let mut book = SequenceOrderBook::new("KXHYPE15M-X");
        let snapshot = json!({
            "type":"orderbook_snapshot","seq":10,
            "msg":{"market_ticker":"KXHYPE15M-X","yes_dollars_fp":[["0.4900","2.00"]],"no_dollars_fp":[["0.4900","3.00"]]}
        });
        let market = book.apply(&snapshot, 1).unwrap().unwrap();
        assert_eq!(book.last_sequence(), Some(10));
        assert_eq!(
            market
                .curve(crate::order_book::ExecutablePath::YesSell)
                .levels[0]
                .available_quantity,
            Decimal::from(2)
        );

        let delta = json!({"type":"orderbook_delta","seq":11,"msg":{"market_ticker":"KXHYPE15M-X","side":"yes","price_dollars":"0.4900","delta_fp":"1.00"}});
        let market = book.apply(&delta, 2).unwrap().unwrap();
        assert_eq!(
            market
                .curve(crate::order_book::ExecutablePath::YesSell)
                .levels[0]
                .available_quantity,
            Decimal::from(3)
        );
        assert!(
            book.apply(&delta, 3).unwrap().is_none(),
            "duplicate is idempotent"
        );

        let gap = json!({"type":"orderbook_delta","seq":13,"msg":{"market_ticker":"KXHYPE15M-X","side":"no","price_dollars":"0.4900","delta_fp":"1.00"}});
        assert!(book
            .apply(&gap, 4)
            .unwrap_err()
            .to_string()
            .contains("sequence gap"));
    }

    #[test]
    fn official_rti_and_lifecycle_are_typed_and_ticker_scoped() {
        let reference = json!({
            "type":"cfbenchmarks_value","seq":22,
            "msg":{
                "index_id":"HYPEUSD_RTI",
                "data":"{\"type\":\"value\",\"time\":1000,\"id\":\"HYPEUSD_RTI\",\"value\":\"55.1234\"}",
                "avg_60s_data":{"value":"55.1000"},
                "last_60s_windowed_average_15min":{"value":"55.1100","window_size":37}
            }
        });
        let sample = parse_hype_rti(&reference, 1010).unwrap().unwrap();
        assert_eq!(sample.value, Decimal::new(551234, 4));
        assert_eq!(sample.upstream_unix_ms, 1000);
        assert_eq!(sample.final_window_count, 37);

        let lifecycle = json!({"type":"market_lifecycle_v2","msg":{"event_type":"determined","market_ticker":"KXHYPE15M-X","floor_strike":55.0,"result":"yes","determination_ts":2}});
        let update = parse_lifecycle(&lifecycle, "KXHYPE15M-X").unwrap().unwrap();
        assert_eq!(update.floor_strike, Some(Decimal::from(55)));
        assert_eq!(update.result.as_deref(), Some("yes"));
        assert!(parse_lifecycle(&lifecycle, "KXHYPE15M-Y")
            .unwrap()
            .is_none());
    }
}
