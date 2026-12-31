//! Public discovery and selected-market books. Private orders use Kalshi V2.

use std::time::Duration;

use anyhow::Context;
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::str::FromStr;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use super::{
    books::{book_from_yes_no_bids, book_from_yes_top},
    discovery::{publish_discovery, MarketsDocument, PublishedDiscovery, RawMarket, RawSeries},
};
use crate::domain::PriceLevel;
use crate::order_book::ExecutableMarketState;
use crate::source_catalog;

pub const PRODUCTION_REST: &str = "https://external-api.kalshi.com/trade-api/v2";
pub const PRODUCTION_WS: &str = "wss://external-api-ws.kalshi.com/trade-api/ws/v2";

#[derive(Clone)]
pub struct PublicKalshi {
    rest: String,
    ws: String,
    http: reqwest::Client,
}

impl PublicKalshi {
    pub fn production() -> anyhow::Result<Self> {
        Self::new(PRODUCTION_REST, PRODUCTION_WS)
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
        })
    }

    pub async fn discover_hype(&self) -> anyhow::Result<PublishedDiscovery> {
        let series: Value = self
            .http
            .get(format!("{}/series/{}", self.rest, source_catalog::expected_series_ticker()))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let series_obj = series.get("series").cloned().unwrap_or(series);
        let raw_series: RawSeries = serde_json::from_value(series_obj).unwrap_or_default();
        let mut markets: Vec<RawMarket> = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..8 {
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
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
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
        publish_discovery(&document, source_catalog::expected_series_ticker(), Utc::now())
            .map_err(anyhow::Error::msg)
    }

    pub async fn rest_orderbook(
        &self,
        ticker: &str,
    ) -> anyhow::Result<ExecutableMarketState> {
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
                "market_tickers": [ticker]
            }
        })
    }

    pub async fn run_selected_book<F>(
        &self,
        ticker: String,
        mut on_book: F,
    ) -> anyhow::Result<()>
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
        let (stream, _) = connect_async(self.ws.as_str()).await?;
        let (mut sink, mut stream) = stream.split();
        sink.send(Message::Text(
            PublicKalshi::subscribe_payload(&ticker).to_string().into(),
        ))
        .await?;
        while let Some(message) = stream.next().await {
            let message = message?;
            let Message::Text(text) = message else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            if let Ok(market) = parse_orderbook_value(&ticker, &value, now_ns()) {
                if !on_book(market, now_ns()) {
                    break;
                }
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
    if let Some(orderbook) = msg.get("orderbook_fp").or_else(|| value.get("orderbook_fp")) {
        let yes = levels_from(orderbook.get("yes_dollars").or_else(|| orderbook.get("yes_dollars_fp")));
        let no = levels_from(orderbook.get("no_dollars").or_else(|| orderbook.get("no_dollars_fp")));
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
