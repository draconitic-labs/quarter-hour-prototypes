//! Causal discovery publishes market definition plus fee/grid.

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::str::FromStr;

use crate::account::QuadraticFeeModel;
use crate::source_catalog;

use super::books::{dollar_cent_grid, BoundPriceConvention};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishedDiscovery {
    pub series_ticker: String,
    pub event_ticker: String,
    pub market_ticker: String,
    pub next_market_ticker: Option<String>,
    pub rule_text: String,
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
    pub fee_type: String,
    pub fee_multiplier: Decimal,
    pub price_convention: BoundPriceConvention,
    pub fee_model: QuadraticFeeModel,
    pub generation: String,
    #[serde(default)]
    pub floor_strike: Option<Decimal>,
    #[serde(default)]
    pub yes_bid: Option<Decimal>,
    #[serde(default)]
    pub yes_ask: Option<Decimal>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct RawMarket {
    pub ticker: Option<String>,
    pub event_ticker: Option<String>,
    pub series_ticker: Option<String>,
    pub status: Option<String>,
    pub open_time: Option<String>,
    pub close_time: Option<String>,
    pub rules_primary: Option<String>,
    pub fee_type: Option<String>,
    pub fee_multiplier: Option<serde_json::Value>,
    pub yes_bid_dollars: Option<String>,
    pub yes_ask_dollars: Option<String>,
    pub floor_strike: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct RawSeries {
    pub ticker: Option<String>,
    pub fee_type: Option<String>,
    pub fee_multiplier: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MarketsDocument {
    #[serde(default)]
    pub markets: Vec<RawMarket>,
    pub series: Option<RawSeries>,
}

pub fn publish_discovery(
    document: &MarketsDocument,
    expected_series: &str,
    now: DateTime<Utc>,
) -> Result<PublishedDiscovery, String> {
    if expected_series != source_catalog::expected_series_ticker() {
        return Err(format!("unexpected series {expected_series}"));
    }
    let mut open: Vec<&RawMarket> = document
        .markets
        .iter()
        .filter(|market| {
            market.series_ticker.as_deref().unwrap_or(expected_series) == expected_series
                && market
                    .ticker
                    .as_deref()
                    .unwrap_or("")
                    .starts_with(expected_series)
        })
        .collect();
    open.sort_by_key(|market| market.close_time.clone().unwrap_or_default());
    let current = open
        .iter()
        .find(|market| {
            market.status.as_deref() == Some("open")
                || close_time(market).is_some_and(|close| close > now)
        })
        .copied()
        .or_else(|| open.first().copied())
        .ok_or_else(|| "no KXHYPE15M market in discovery document".to_owned())?;
    let ticker = current
        .ticker
        .clone()
        .ok_or_else(|| "market ticker missing".to_owned())?;
    let current_close = close_time(current);
    let next = open
        .iter()
        .filter(|market| market.ticker.as_deref() != Some(ticker.as_str()))
        .filter(|market| match (current_close, close_time(market)) {
            (Some(current_close), Some(candidate_close)) => candidate_close > current_close,
            _ => true,
        })
        .min_by_key(|market| market.close_time.clone().unwrap_or_default())
        .and_then(|market| market.ticker.clone());
    let fee_type = normalize_fee_type(
        current
            .fee_type
            .clone()
            .or_else(|| document.series.as_ref().and_then(|s| s.fee_type.clone()))
            .unwrap_or_else(|| "quadratic_contract_fee".into()),
    );
    let multiplier = parse_multiplier(
        current
            .fee_multiplier
            .as_ref()
            .or_else(|| {
                document
                    .series
                    .as_ref()
                    .and_then(|series| series.fee_multiplier.as_ref())
            })
            .cloned(),
    );
    let quantity_increment = Decimal::new(1, 2);
    let fee_model = QuadraticFeeModel {
        fee_type: fee_type.clone(),
        maker_coefficient: Decimal::new(175, 4),
        taker_coefficient: Decimal::new(7, 2),
        multiplier,
        centicent_increment: Decimal::new(1, 4),
        // R1.2: 4-dp balance alignment (see runtime::default_fee_model).
        balance_increment: Decimal::new(1, 4),
        rebate_increment: Decimal::new(1, 4),
        source_hash: format!("discovery:{ticker}"),
    };
    fee_model.validate().map_err(|error| error.to_string())?;
    let _grid = dollar_cent_grid();
    Ok(PublishedDiscovery {
        series_ticker: expected_series.to_owned(),
        event_ticker: current
            .event_ticker
            .clone()
            .unwrap_or_else(|| ticker.clone()),
        market_ticker: ticker.clone(),
        next_market_ticker: next,
        rule_text: current.rules_primary.clone().unwrap_or_default(),
        open_time: open_time(current).unwrap_or(now),
        close_time: close_time(current).unwrap_or(now),
        fee_type,
        fee_multiplier: multiplier,
        price_convention: BoundPriceConvention::dollars(quantity_increment),
        fee_model,
        generation: ticker,
        floor_strike: current.floor_strike.as_ref().and_then(decimal_value),
        yes_bid: current
            .yes_bid_dollars
            .as_deref()
            .and_then(|text| Decimal::from_str(text).ok()),
        yes_ask: current
            .yes_ask_dollars
            .as_deref()
            .and_then(|text| Decimal::from_str(text).ok()),
    })
}

fn decimal_value(value: &serde_json::Value) -> Option<Decimal> {
    match value {
        serde_json::Value::String(text) => Decimal::from_str(text).ok(),
        serde_json::Value::Number(number) => Decimal::from_str(&number.to_string()).ok(),
        _ => None,
    }
}

fn normalize_fee_type(raw: String) -> String {
    match raw.to_ascii_lowercase().as_str() {
        "quadratic" | "quadratic_contract_fee" => "quadratic_contract_fee".into(),
        _ => raw,
    }
}

fn parse_multiplier(value: Option<serde_json::Value>) -> Decimal {
    match value {
        Some(serde_json::Value::String(text)) => Decimal::from_str(&text).unwrap_or(Decimal::ONE),
        Some(serde_json::Value::Number(number)) => number
            .as_f64()
            .and_then(|float| Decimal::from_str(&float.to_string()).ok())
            .unwrap_or(Decimal::ONE),
        _ => Decimal::ONE,
    }
}

fn open_time(market: &RawMarket) -> Option<DateTime<Utc>> {
    parse_time(market.open_time.as_deref())
}

fn close_time(market: &RawMarket) -> Option<DateTime<Utc>> {
    parse_time(market.close_time.as_deref())
}

fn parse_time(text: Option<&str>) -> Option<DateTime<Utc>> {
    let text = text?;
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|ts| ts.with_timezone(&Utc))
        .or_else(|| {
            text.parse::<i64>()
                .ok()
                .and_then(|ms| Utc.timestamp_millis_opt(ms).single())
        })
}
