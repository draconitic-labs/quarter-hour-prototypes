use bot_domain::{Asset, PriceMicros, PriceRange, PriceRangeSet};
use chrono::DateTime;
use serde_json::Value;
use thiserror::Error;

use crate::fees::LiquidityFeeSchedule;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FractionalCapability {
    pub enabled: bool,
    pub quantity_step_raw: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MarketDefinition {
    pub series_ticker: String,
    pub ticker: String,
    pub event_ticker: Option<String>,
    pub open_time_ms: i64,
    pub close_time_ms: i64,
    pub strike: Option<f64>,
    pub settlement_decimals: u32,
    pub equality_resolves_yes: bool,
    pub price_ranges: PriceRangeSet,
    pub fractional: FractionalCapability,
    /// Exact exchange fee metadata hydrated by the desktop discovery plane.
    /// Parsing a bare market payload leaves this absent because series/event
    /// metadata is authoritative for fees.
    pub liquidity_fees: Option<LiquidityFeeSchedule>,
    pub rules: Value,
}

#[derive(Debug, Error)]
pub enum DiscoveryError {
    #[error("markets response has no markets array")]
    MissingMarkets,
    #[error("market field is malformed: {0}")]
    Field(String),
    #[error("no open market for series {0} contains exchange time")]
    NoActiveMarket(String),
    #[error("market series mismatch: expected {expected}, got {actual}")]
    SeriesMismatch { expected: String, actual: String },
    #[error("market timestamps are invalid")]
    Timestamp,
    #[error("price ranges are invalid: {0}")]
    PriceRange(String),
}

pub fn discover_active_market(
    response: &Value,
    series: &str,
    exchange_now_ms: i64,
) -> Result<MarketDefinition, DiscoveryError> {
    let markets = response
        .get("markets")
        .and_then(Value::as_array)
        .ok_or(DiscoveryError::MissingMarkets)?;
    let mut candidates = Vec::new();
    for market in markets {
        let Some(object) = market.as_object() else {
            continue;
        };
        let actual_series = object
            .get("series_ticker")
            .and_then(Value::as_str)
            .unwrap_or(series);
        if actual_series != series {
            continue;
        }
        let open = timestamp(object.get("open_time").or_else(|| object.get("open_ts")))?;
        let close = timestamp(object.get("close_time").or_else(|| object.get("close_ts")))?;
        if open <= exchange_now_ms && exchange_now_ms < close {
            candidates.push(parse_market_definition(market, series)?);
        }
    }
    candidates.sort_by_key(|market| market.close_time_ms);
    candidates
        .into_iter()
        .next()
        .ok_or_else(|| DiscoveryError::NoActiveMarket(series.to_owned()))
}

pub fn discover_successor_market(
    response: &Value,
    series: &str,
    exchange_now_ms: i64,
) -> Result<Option<MarketDefinition>, DiscoveryError> {
    let markets = response
        .get("markets")
        .and_then(Value::as_array)
        .ok_or(DiscoveryError::MissingMarkets)?;
    let mut candidates = Vec::new();
    for market in markets {
        let Some(object) = market.as_object() else {
            continue;
        };
        let actual_series = object
            .get("series_ticker")
            .and_then(Value::as_str)
            .unwrap_or(series);
        if actual_series != series {
            continue;
        }
        let open = timestamp(object.get("open_time").or_else(|| object.get("open_ts")))?;
        if open > exchange_now_ms {
            candidates.push(parse_market_definition(market, series)?);
        }
    }
    candidates.sort_by_key(|market| market.open_time_ms);
    Ok(candidates.into_iter().next())
}

pub fn parse_market_definition(
    value: &Value,
    expected_series: &str,
) -> Result<MarketDefinition, DiscoveryError> {
    let object = value
        .as_object()
        .ok_or_else(|| DiscoveryError::Field("market".to_owned()))?;
    let series = object
        .get("series_ticker")
        .and_then(Value::as_str)
        .unwrap_or(expected_series)
        .to_owned();
    if series != expected_series {
        return Err(DiscoveryError::SeriesMismatch {
            expected: expected_series.to_owned(),
            actual: series,
        });
    }
    let ticker = string(object.get("ticker"), "ticker")?;
    let open_time_ms = timestamp(object.get("open_time").or_else(|| object.get("open_ts")))?;
    let close_time_ms = timestamp(object.get("close_time").or_else(|| object.get("close_ts")))?;
    if close_time_ms <= open_time_ms {
        return Err(DiscoveryError::Timestamp);
    }
    let price_ranges = parse_ranges(object)?;
    let reported_quantity_step = object
        .get("quantity_increment")
        .or_else(|| object.get("quantity_increment_fp"))
        .and_then(decimal_to_quantity_raw);
    let reported_fractional = object
        .get("fractional_trading_enabled")
        .and_then(Value::as_bool);
    let (fractional_enabled, quantity_step_raw) =
        match (reported_fractional, reported_quantity_step) {
            (Some(false), Some(step)) if step < 100 => {
                return Err(DiscoveryError::Field(
                    "fractional flag is false but quantity increment is below one contract"
                        .to_owned(),
                ));
            }
            (Some(enabled), Some(step)) => (enabled, step),
            (Some(true), None) => (true, 1),
            (Some(false), None) => (false, 100),
            (None, Some(step)) => (step < 100, step),
            // Current active-market schema makes fractional quantity universal and
            // may omit both legacy capability fields. Quantity strings support two
            // decimals, so absence means the documented 0.01-contract increment.
            (None, None) => (true, 1),
        };
    let settlement_decimals = settlement_decimals(object, &series);
    Ok(MarketDefinition {
        series_ticker: series,
        ticker,
        event_ticker: object
            .get("event_ticker")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        open_time_ms,
        close_time_ms,
        strike: strike_coordinate(object),
        settlement_decimals,
        equality_resolves_yes: equality_resolves_yes(object),
        price_ranges,
        fractional: FractionalCapability {
            enabled: fractional_enabled,
            quantity_step_raw: quantity_step_raw.max(1),
        },
        liquidity_fees: None,
        rules: object
            .get("rules_primary")
            .cloned()
            .or_else(|| object.get("rules").cloned())
            .unwrap_or_else(|| Value::Object(object.clone())),
    })
}

/// Installs the reference coordinate for a relative interval contract when
/// the active market intentionally publishes `Target price: TBD`. The active
/// rule compares its closing reference window with the window ending at its
/// open time; that prior window is the immediately preceding finalized
/// market's authoritative `expiration_value`.
pub fn install_predecessor_expiration_strike(
    definition: &mut MarketDefinition,
    settled_response: &Value,
) -> Result<bool, DiscoveryError> {
    if definition.strike.is_some() {
        return Ok(false);
    }
    let markets = settled_response
        .get("markets")
        .and_then(Value::as_array)
        .ok_or(DiscoveryError::MissingMarkets)?;
    let mut values = markets
        .iter()
        .filter_map(Value::as_object)
        .filter(|market| {
            market
                .get("series_ticker")
                .and_then(Value::as_str)
                .is_none_or(|series| series == definition.series_ticker)
        })
        .filter(|market| {
            timestamp(market.get("close_time").or_else(|| market.get("close_ts"))).ok()
                == Some(definition.open_time_ms)
        })
        .filter_map(|market| market.get("expiration_value").and_then(number))
        .filter(|value| value.is_finite() && *value > 0.0);
    let Some(strike) = values.next() else {
        return Ok(false);
    };
    if values.any(|value| value != strike) {
        return Err(DiscoveryError::Field(
            "predecessor markets disagree on expiration value".to_owned(),
        ));
    }
    definition.strike = Some(strike);
    Ok(true)
}

fn strike_coordinate(object: &serde_json::Map<String, Value>) -> Option<f64> {
    [
        object
            .get("custom_strike")
            .and_then(|custom| custom.get("floor_strike")),
        object.get("strike_value"),
        object.get("floor_strike"),
    ]
    .into_iter()
    .flatten()
    .filter_map(number)
    .find(|strike| strike.is_finite() && *strike > 0.0)
}

fn settlement_decimals(object: &serde_json::Map<String, Value>, series: &str) -> u32 {
    object
        .get("custom_strike")
        .and_then(|custom| custom.get("round_digits"))
        .and_then(|digits| {
            digits
                .as_u64()
                .or_else(|| digits.as_str().and_then(|text| text.parse().ok()))
        })
        .and_then(|digits| u32::try_from(digits).ok())
        .or_else(|| {
            object
                .get("rules_secondary")
                .and_then(Value::as_str)
                .and_then(|rules| rules.split_once("nearest ").map(|(_, suffix)| suffix))
                .and_then(|suffix| suffix.split_whitespace().next())
                .and_then(|digits| digits.parse().ok())
        })
        .unwrap_or(match series {
            "KXBTC15M" => 2,
            "KXDOGE15M" => 7,
            "KXSOL15M" => 4,
            _ => 4,
        })
}

fn equality_resolves_yes(object: &serde_json::Map<String, Value>) -> bool {
    object
        .get("strike_type")
        .and_then(Value::as_str)
        .map_or_else(
            || {
                object
                    .get("rules_primary")
                    .and_then(Value::as_str)
                    .is_some_and(|rules| rules.contains("at least"))
            },
            |strike_type| matches!(strike_type, "greater_or_equal" | "less_or_equal"),
        )
}

fn parse_ranges(object: &serde_json::Map<String, Value>) -> Result<PriceRangeSet, DiscoveryError> {
    let ranges = object
        .get("price_ranges")
        .or_else(|| {
            object
                .get("price_level_structure")
                .and_then(|value| value.get("price_ranges"))
        })
        .and_then(Value::as_array);
    let parsed = if let Some(ranges) = ranges {
        ranges
            .iter()
            .map(|value| {
                let object = value.as_object().ok_or_else(|| {
                    DiscoveryError::PriceRange("range is not an object".to_owned())
                })?;
                let start = price(object.get("start"), "start")?;
                let end = price(object.get("end"), "end")?;
                let tick = price(
                    object.get("step").or_else(|| object.get("tick_size")),
                    "step",
                )?;
                PriceRange::new(start, end, tick)
                    .map_err(|error| DiscoveryError::PriceRange(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![
            PriceRange::new(
                PriceMicros::from_decimal("0")
                    .map_err(|error| DiscoveryError::PriceRange(error.to_string()))?,
                PriceMicros::from_decimal("1")
                    .map_err(|error| DiscoveryError::PriceRange(error.to_string()))?,
                PriceMicros::from_decimal("0.01")
                    .map_err(|error| DiscoveryError::PriceRange(error.to_string()))?,
            )
            .map_err(|error| DiscoveryError::PriceRange(error.to_string()))?,
        ]
    };
    PriceRangeSet::new(parsed).map_err(|error| DiscoveryError::PriceRange(error.to_string()))
}

fn string(value: Option<&Value>, field: &str) -> Result<String, DiscoveryError> {
    value
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| DiscoveryError::Field(field.to_owned()))
}

fn timestamp(value: Option<&Value>) -> Result<i64, DiscoveryError> {
    if let Some(number) = value.and_then(Value::as_i64) {
        return Ok(number);
    }
    if let Some(text) = value.and_then(Value::as_str) {
        if let Ok(number) = text.parse::<i64>() {
            return Ok(number);
        }
        let parsed = DateTime::parse_from_rfc3339(text).map_err(|_| DiscoveryError::Timestamp)?;
        return Ok(parsed.timestamp_millis());
    }
    Err(DiscoveryError::Timestamp)
}

fn price(value: Option<&Value>, field: &str) -> Result<PriceMicros, DiscoveryError> {
    let text = match value {
        Some(Value::String(text)) => text.clone(),
        Some(value) => value.to_string(),
        None => return Err(DiscoveryError::Field(field.to_owned())),
    };
    PriceMicros::from_decimal(&text)
        .map_err(|error| DiscoveryError::Field(format!("{field}: {error}")))
}

fn number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn decimal_to_quantity_raw(value: &Value) -> Option<i64> {
    let text = match value {
        Value::String(value) => value.clone(),
        value => value.to_string(),
    };
    bot_domain::QuantityCenticontracts::from_decimal(&text)
        .ok()
        .map(bot_domain::QuantityCenticontracts::raw)
}

#[allow(dead_code)]
fn _asset_series(asset: Asset) -> &'static str {
    asset.series()
}

#[cfg(test)]
mod tests {
    use super::{
        discover_active_market, install_predecessor_expiration_strike, parse_market_definition,
    };
    use serde_json::json;

    #[test]
    fn active_selection_uses_exchange_times_and_series() {
        let response = json!({"markets": [
            {"ticker":"wrong","series_ticker":"KXETH15M","open_time":0,"close_time":999999999},
            {"ticker":"KXBTC15M-1","series_ticker":"KXBTC15M","open_time":1000,"close_time":2000,"price_ranges":[{"start":"0","end":"1","step":"0.01"}]}
        ]});
        assert_eq!(
            discover_active_market(&response, "KXBTC15M", 1500)
                .unwrap()
                .ticker,
            "KXBTC15M-1"
        );
    }

    #[test]
    fn custom_strike_preserves_the_seven_decimal_doge_settlement_coordinate() {
        let definition = parse_market_definition(
            &json!({
                "ticker": "KXDOGE15M-X",
                "series_ticker": "KXDOGE15M",
                "open_time": 1_000,
                "close_time": 2_000,
                "floor_strike": 0.069952,
                "strike_type": "greater_or_equal",
                "custom_strike": {
                    "floor_strike": "0.0699524",
                    "round_digits": "7",
                    "strike_type": "greater_or_equal"
                }
            }),
            "KXDOGE15M",
        )
        .unwrap();
        assert!((definition.strike.unwrap() - 0.069_952_4).abs() < 1e-12);
        assert_eq!(definition.settlement_decimals, 7);
        assert!(definition.equality_resolves_yes);
    }

    #[test]
    fn zero_preopen_custom_strike_does_not_mask_the_live_floor_strike() {
        let definition = parse_market_definition(
            &json!({
                "ticker": "KXBTC15M-X",
                "series_ticker": "KXBTC15M",
                "open_time": 1_000,
                "close_time": 2_000,
                "floor_strike": 64890.54,
                "custom_strike": {
                    "floor_strike": "0",
                    "round_digits": "2"
                }
            }),
            "KXBTC15M",
        )
        .unwrap();
        assert_eq!(definition.strike, Some(64890.54));
        assert_eq!(definition.settlement_decimals, 2);

        let unavailable = parse_market_definition(
            &json!({
                "ticker": "KXBTC15M-Y",
                "series_ticker": "KXBTC15M",
                "open_time": 2_000,
                "close_time": 3_000,
                "floor_strike": 0,
                "custom_strike": {"floor_strike": "0", "round_digits": "2"}
            }),
            "KXBTC15M",
        )
        .unwrap();
        assert_eq!(unavailable.strike, None);
    }

    #[test]
    fn known_crypto_series_keep_their_settlement_precision_when_metadata_is_late() {
        for (series, expected) in [("KXBTC15M", 2), ("KXDOGE15M", 7), ("KXSOL15M", 4)] {
            let definition = parse_market_definition(
                &json!({
                    "ticker": format!("{series}-X"),
                    "series_ticker": series,
                    "open_time": 1_000,
                    "close_time": 2_000,
                    "floor_strike": 1
                }),
                series,
            )
            .unwrap();
            assert_eq!(definition.settlement_decimals, expected);
        }
    }

    #[test]
    fn relative_interval_uses_only_the_exact_predecessor_expiration_value() {
        let mut definition = parse_market_definition(
            &json!({
                "series_ticker": "KXBTC15M",
                "ticker": "KXBTC15M-CURRENT",
                "open_time": "2026-08-10T15:30:00Z",
                "close_time": "2026-08-10T15:45:00Z",
                "rules_primary": "closing average is at least the average before 11:30 AM"
            }),
            "KXBTC15M",
        )
        .unwrap();
        assert_eq!(definition.strike, None);

        let installed = install_predecessor_expiration_strike(
            &mut definition,
            &json!({"markets": [
                {
                    "series_ticker": "KXBTC15M",
                    "close_time": "2026-08-10T15:15:00Z",
                    "expiration_value": "99999.99"
                },
                {
                    "series_ticker": "KXBTC15M",
                    "close_time": "2026-08-10T15:30:00Z",
                    "expiration_value": "64333.53"
                },
                {
                    "series_ticker": "KXSOL15M",
                    "close_time": "2026-08-10T15:30:00Z",
                    "expiration_value": "123.45"
                }
            ]}),
        )
        .unwrap();

        assert!(installed);
        assert_eq!(definition.strike, Some(64_333.53));
    }

    #[test]
    fn selected_three_active_market_fractional_defaults_and_contradictions_are_exact() {
        let base = json!({
            "ticker": "KXBTC15M-FRACTIONAL",
            "series_ticker": "KXBTC15M",
            "open_time": 1_000,
            "close_time": 2_000
        });
        let current = parse_market_definition(&base, "KXBTC15M").unwrap();
        assert!(current.fractional.enabled);
        assert_eq!(current.fractional.quantity_step_raw, 1);

        let mut reported = base.clone();
        reported["quantity_increment_fp"] = json!("0.05");
        let reported = parse_market_definition(&reported, "KXBTC15M").unwrap();
        assert!(reported.fractional.enabled);
        assert_eq!(reported.fractional.quantity_step_raw, 5);

        let mut contradiction = base;
        contradiction["fractional_trading_enabled"] = json!(false);
        contradiction["quantity_increment_fp"] = json!("0.01");
        assert!(parse_market_definition(&contradiction, "KXBTC15M").is_err());
    }
}
