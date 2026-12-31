use anyhow::{Context, Result};
use observer_domain::{ExactMarketIdentity, MarketStatus, PriceRange};
use reqwest::Client;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::{collections::BTreeSet, str::FromStr, time::Duration};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

use crate::{asset_for_series, seed_for_series, BENCHMARK_SEEDS};

#[derive(Clone)]
pub struct KalshiRestClient {
    client: Client,
    base_url: String,
}

impl KalshiRestClient {
    pub fn production() -> Self {
        Self::new("https://external-api.kalshi.com/trade-api/v2")
    }

    pub fn new(base_url: impl Into<String>) -> Self {
        let client = Client::builder()
            .user_agent("kalshi-15m-manual-swing-observer/0.1")
            .timeout(Duration::from_secs(20))
            .build()
            .expect("reqwest client");
        Self {
            client,
            base_url: base_url.into(),
        }
    }

    /// Dynamically discover every current recurring Crypto fifteen-minute series.
    /// The packaged seed list is only a fallback locator, never a permanent allowlist.
    pub async fn discover_fifteen_minute_crypto_series(&self) -> Result<Vec<SeriesRecord>> {
        let mut found = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut request = self
                .client
                .get(format!("{}/series", self.base_url))
                .query(&[("category", "Crypto"), ("limit", "200")]);
            if let Some(value) = cursor.as_deref() {
                request = request.query(&[("cursor", value)]);
            }
            let response: SeriesListResponse =
                request.send().await?.error_for_status()?.json().await?;
            found.extend(
                response
                    .series
                    .into_iter()
                    .filter(|s| is_fifteen_minute(&s.frequency) || s.ticker.ends_with("15M")),
            );
            cursor = response.cursor.filter(|x| !x.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        if found.is_empty() {
            found = BENCHMARK_SEEDS
                .iter()
                .map(|seed| SeriesRecord {
                    ticker: seed.series_ticker.to_string(),
                    title: Some(format!("{} fifteen-minute seed", seed.asset.symbol())),
                    category: Some("Crypto".into()),
                    frequency: Some("fifteen_min".into()),
                    fee_type: None,
                    fee_multiplier: None,
                })
                .collect();
        }
        found.sort_by(|a, b| a.ticker.cmp(&b.ticker));
        found.dedup_by(|a, b| a.ticker == b.ticker);
        Ok(found)
    }

    pub async fn discover_current_fifteen_minute_crypto(&self) -> Result<Vec<ExactMarketIdentity>> {
        let mut series_tickers: Vec<String> = BENCHMARK_SEEDS
            .iter()
            .map(|seed| seed.series_ticker.to_string())
            .collect();
        if let Ok(discovered) = self.discover_fifteen_minute_crypto_series().await {
            for record in discovered {
                if matches!(
                    record.ticker.as_str(),
                    "KXCRYPTOCOMP15M" | "KXCRYPTOLEAD15M"
                ) {
                    continue;
                }
                if (record.ticker.ends_with("15M") || is_fifteen_minute(&record.frequency))
                    && !series_tickers.iter().any(|ticker| ticker == &record.ticker)
                {
                    series_tickers.push(record.ticker);
                }
            }
        }
        let mut all = Vec::new();
        for ticker in series_tickers {
            match self.open_markets_for_series(&ticker).await {
                Ok(markets) => all.extend(markets),
                Err(error) => tracing::warn!(ticker, %error, "series market discovery failed"),
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        all.sort_by_key(|m| m.close_time);
        let mut seen = BTreeSet::new();
        all.retain(|m| seen.insert(m.ticker.clone()));
        Ok(all)
    }

    async fn open_markets_for_series(
        &self,
        series_ticker: &str,
    ) -> Result<Vec<ExactMarketIdentity>> {
        for _ in 0..4 {
            let response = self
                .client
                .get(format!("{}/markets", self.base_url))
                .query(&[
                    ("series_ticker", series_ticker),
                    ("status", "open"),
                    ("limit", "20"),
                ])
                .send()
                .await?;
            if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
            let response: MarketsResponse = response.error_for_status()?.json().await?;
            return Ok(response
                .markets
                .into_iter()
                .filter_map(|m| normalize_market(m).ok())
                .collect());
        }
        Ok(Vec::new())
    }

    pub async fn markets_for_series(
        &self,
        series_ticker: &str,
    ) -> Result<Vec<ExactMarketIdentity>> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let mut request = self
                .client
                .get(format!("{}/markets", self.base_url))
                .query(&[("series_ticker", series_ticker), ("limit", "1000")]);
            if let Some(value) = cursor.as_deref() {
                request = request.query(&[("cursor", value)]);
            }
            let response: MarketsResponse =
                request.send().await?.error_for_status()?.json().await?;
            all.extend(
                response
                    .markets
                    .into_iter()
                    .filter_map(|m| normalize_market(m).ok()),
            );
            cursor = response.cursor.filter(|x| !x.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        Ok(all)
    }

    pub async fn get_series(&self, ticker: &str) -> Result<SeriesDetail> {
        let response: SeriesResponse = self
            .client
            .get(format!("{}/series/{}", self.base_url, ticker))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(response.series)
    }

    pub async fn get_market(&self, ticker: &str) -> Result<ExactMarketIdentity> {
        let response: MarketResponse = self
            .client
            .get(format!("{}/markets/{}", self.base_url, ticker))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let mut identity = normalize_market(response.market)?;
        if let Ok(series) = self.get_series(&identity.series_ticker).await {
            if identity.settlement_source_id.is_none() {
                identity.settlement_source_id =
                    series.settlement_sources.first().map(|s| s.name.clone());
            }
            identity.category = series.category.or(identity.category);
            identity.frequency = series.frequency.or(identity.frequency);
            identity.fee_type = series.fee_type.or(identity.fee_type);
            identity.fee_multiplier = series
                .fee_multiplier
                .and_then(Decimal::from_f64_retain)
                .or(identity.fee_multiplier);
        }
        Ok(identity)
    }

    /// Public market quote. No authentication required.
    pub async fn get_market_quote(&self, ticker: &str) -> Result<MarketQuote> {
        let response: MarketResponse = self
            .client
            .get(format!("{}/markets/{}", self.base_url, ticker))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(MarketQuote {
            ticker: response.market.ticker.clone(),
            status: parse_status(response.market.status.as_deref()),
            yes_bid: parse_decimal_opt(response.market.yes_bid_dollars.as_deref()),
            yes_ask: parse_decimal_opt(response.market.yes_ask_dollars.as_deref()),
            last: parse_decimal_opt(response.market.last_price_dollars.as_deref()),
            opening_reference: response.market.floor_strike,
            close_time: OffsetDateTime::parse(&response.market.close_time, &Rfc3339).ok(),
        })
    }

    pub async fn get_orderbook_snapshot(&self, ticker: &str) -> Result<OrderbookSnapshot> {
        let response: OrderbookResponse = self
            .client
            .get(format!("{}/markets/{}/orderbook", self.base_url, ticker))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(response.orderbook_fp)
    }

    pub async fn get_trades(&self, ticker: &str, limit: u32) -> Result<Vec<PublicTrade>> {
        let response: TradesResponse = self
            .client
            .get(format!("{}/markets/{}/trades", self.base_url, ticker))
            .query(&[("limit", limit.to_string())])
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(response.trades)
    }

    pub async fn historical_cutoff(&self) -> Result<serde_json::Value> {
        Ok(self
            .client
            .get(format!("{}/historical/cutoff", self.base_url))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct SeriesRecord {
    pub ticker: String,
    pub title: Option<String>,
    pub category: Option<String>,
    pub frequency: Option<String>,
    pub fee_type: Option<String>,
    pub fee_multiplier: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SeriesDetail {
    pub ticker: String,
    pub title: Option<String>,
    pub category: Option<String>,
    pub frequency: Option<String>,
    pub fee_type: Option<String>,
    pub fee_multiplier: Option<f64>,
    #[serde(default)]
    pub settlement_sources: Vec<SettlementSource>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SettlementSource {
    pub name: String,
    pub url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SeriesListResponse {
    #[serde(default)]
    series: Vec<SeriesRecord>,
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SeriesResponse {
    series: SeriesDetail,
}

#[derive(Debug, Deserialize)]
struct MarketsResponse {
    #[serde(default)]
    markets: Vec<KalshiMarket>,
    cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MarketResponse {
    market: KalshiMarket,
}

#[derive(Debug, Deserialize)]
struct KalshiMarket {
    ticker: String,
    event_ticker: Option<String>,
    series_ticker: Option<String>,
    title: Option<String>,
    subtitle: Option<String>,
    status: Option<String>,
    open_time: Option<String>,
    close_time: String,
    expected_expiration_time: Option<String>,
    settlement_source: Option<String>,
    result: Option<String>,
    rules_primary: Option<String>,
    rules_secondary: Option<String>,
    yes_sub_title: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_decimal")]
    floor_strike: Option<Decimal>,
    #[allow(dead_code)]
    strike_type: Option<String>,
    fee_type: Option<String>,
    fee_multiplier: Option<f64>,
    price_ranges: Option<Vec<KalshiPriceRange>>,
    price_level_structure: Option<String>,
    yes_bid_dollars: Option<String>,
    yes_ask_dollars: Option<String>,
    last_price_dollars: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MarketQuote {
    pub ticker: String,
    pub status: MarketStatus,
    pub yes_bid: Option<Decimal>,
    pub yes_ask: Option<Decimal>,
    pub last: Option<Decimal>,
    pub opening_reference: Option<Decimal>,
    pub close_time: Option<OffsetDateTime>,
}

#[derive(Debug, Deserialize)]
struct KalshiPriceRange {
    start: String,
    end: String,
    step: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrderbookSnapshot {
    #[serde(default)]
    pub yes_dollars: Vec<[String; 2]>,
    #[serde(default)]
    pub no_dollars: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
struct OrderbookResponse {
    orderbook_fp: OrderbookSnapshot,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PublicTrade {
    pub trade_id: Option<String>,
    pub ticker: Option<String>,
    pub yes_price_dollars: Option<String>,
    pub no_price_dollars: Option<String>,
    pub count_fp: Option<String>,
    pub taker_side: Option<String>,
    pub created_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TradesResponse {
    #[serde(default)]
    trades: Vec<PublicTrade>,
}

fn parse_decimal_opt(raw: Option<&str>) -> Option<Decimal> {
    raw.and_then(|value| Decimal::from_str(value).ok())
}

fn deserialize_optional_decimal<'de, D>(deserializer: D) -> Result<Option<Decimal>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    value
        .map(|value| match value {
            serde_json::Value::String(raw) => Decimal::from_str(&raw).map_err(D::Error::custom),
            serde_json::Value::Number(raw) => {
                Decimal::from_str(&raw.to_string()).map_err(D::Error::custom)
            }
            other => Err(D::Error::custom(format!(
                "expected decimal string or number, got {other}"
            ))),
        })
        .transpose()
}

fn is_fifteen_minute(frequency: &Option<String>) -> bool {
    matches!(
        frequency.as_deref(),
        Some("fifteen_min") | Some("fifteen_minute") | Some("15m") | Some("15min")
    )
}

fn parse_time(raw: Option<String>) -> Option<OffsetDateTime> {
    raw.and_then(|x| OffsetDateTime::parse(&x, &Rfc3339).ok())
}

fn normalize_market(raw: KalshiMarket) -> Result<ExactMarketIdentity> {
    let series = raw
        .series_ticker
        .clone()
        .unwrap_or_else(|| infer_series(&raw.ticker));
    let opening_reference = raw.floor_strike;
    let close_time = OffsetDateTime::parse(&raw.close_time, &Rfc3339)
        .with_context(|| format!("invalid close_time for {}", raw.ticker))?;
    let seed_benchmark = seed_for_series(&series).map(|x| x.benchmark_id.to_string());
    let rule_hash = raw.rules_primary.as_ref().map(|rule| {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        rule.hash(&mut hasher);
        format!("{:016x}", hasher.finish())
    });
    Ok(ExactMarketIdentity {
        ticker: raw.ticker,
        event_ticker: raw.event_ticker,
        series_ticker: series.clone(),
        asset: asset_for_series(&series),
        title: raw
            .title
            .unwrap_or_else(|| format!("{} fifteen-minute market", series)),
        subtitle: raw.subtitle,
        status: parse_status(raw.status.as_deref()),
        open_time: parse_time(raw.open_time),
        close_time,
        expected_expiration_time: parse_time(raw.expected_expiration_time),
        settlement_source_id: raw.settlement_source,
        benchmark_id: seed_benchmark,
        opening_reference,
        yes_predicate: raw.yes_sub_title.or(raw.result),
        rules_primary: raw.rules_primary,
        rules_secondary: raw.rules_secondary,
        fee_type: raw.fee_type,
        fee_multiplier: raw.fee_multiplier.and_then(Decimal::from_f64_retain),
        price_ranges: raw
            .price_ranges
            .unwrap_or_default()
            .into_iter()
            .filter_map(|r| {
                Some(PriceRange {
                    start: Decimal::from_str(&r.start).ok()?,
                    end: Decimal::from_str(&r.end).ok()?,
                    step: Decimal::from_str(&r.step).ok()?,
                })
            })
            .collect(),
        raw_rule_hash: rule_hash,
        category: Some("Crypto".into()),
        frequency: Some("fifteen_min".into()),
        price_level_structure: raw.price_level_structure,
    })
}

fn infer_series(ticker: &str) -> String {
    ticker.split('-').next().unwrap_or(ticker).to_string()
}

fn parse_status(raw: Option<&str>) -> MarketStatus {
    match raw.unwrap_or_default() {
        "unopened" => MarketStatus::Unopened,
        "open" | "active" => MarketStatus::Open,
        "paused" | "inactive" => MarketStatus::Paused,
        "closed" => MarketStatus::Closed,
        "determined" => MarketStatus::Determined,
        "settled" | "finalized" => MarketStatus::Settled,
        _ => MarketStatus::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infers_series_from_ticker() {
        assert_eq!(infer_series("KXHYPE15M-26AUG121845-45"), "KXHYPE15M");
    }

    #[test]
    fn treats_active_as_open() {
        assert_eq!(parse_status(Some("active")), MarketStatus::Open);
    }

    #[test]
    fn recognizes_fifteen_minute_frequency() {
        assert!(is_fifteen_minute(&Some("fifteen_min".into())));
        assert!(!is_fifteen_minute(&Some("daily".into())));
    }

    #[test]
    fn floor_strike_deserializes_without_binary_float_artifacts() {
        let raw: KalshiMarket = serde_json::from_str(
            r#"{"ticker":"KXHYPE15M-TEST","close_time":"2026-08-13T04:30:00Z","floor_strike":56.7318}"#,
        )
        .unwrap();
        let identity = normalize_market(raw).unwrap();
        assert_eq!(identity.opening_reference, Some(Decimal::new(567_318, 4)));
    }

    #[tokio::test]
    async fn live_discovers_current_crypto_fifteen_minute_series() {
        let client = KalshiRestClient::production();
        let series = client
            .discover_fifteen_minute_crypto_series()
            .await
            .expect("public series discovery");
        assert!(series.iter().any(|s| s.ticker == "KXHYPE15M"));
        assert!(series.iter().any(|s| s.ticker == "KXBTC15M"));
        assert!(
            series.iter().any(|s| s.ticker == "KXADA15M"
                || s.ticker == "KXTON15M"
                || s.ticker == "KXBCH15M"),
            "dynamic discovery must surface series beyond the original dated seed"
        );
    }
}
