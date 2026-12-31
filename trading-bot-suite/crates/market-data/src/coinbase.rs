use bot_domain::{Asset, SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
use chrono::DateTime;
use serde_json::Value;
pub fn decode(
    payload: &str,
    asset: Asset,
    received_at_ns: u64,
    version: u64,
) -> Option<SourceSnapshot> {
    let value: Value = serde_json::from_str(payload).ok()?;
    let object = value
        .get("ticker")
        .or_else(|| {
            value
                .get("events")
                .and_then(Value::as_array)
                .and_then(|events| events.first())
                .and_then(|event| event.get("tickers"))
                .and_then(Value::as_array)
                .and_then(|tickers| tickers.first())
        })
        .unwrap_or(&value);
    let price = number(object.get("price").or_else(|| value.get("price")))?;
    if !price.is_finite() || price <= 0.0 {
        return None;
    }
    Some(SourceSnapshot {
        source_id: "coinbase-spot".to_owned(),
        asset,
        family: SourceFamily::Spot,
        source_time_ms: timestamp_ms(
            object
                .get("time")
                .or_else(|| value.get("time"))
                .or_else(|| value.get("timestamp")),
        ),
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::Spot {
            price,
            bid: number(
                object
                    .get("best_bid")
                    .or_else(|| object.get("bid"))
                    .or_else(|| value.get("best_bid"))
                    .or_else(|| value.get("bid")),
            ),
            ask: number(
                object
                    .get("best_ask")
                    .or_else(|| object.get("ask"))
                    .or_else(|| value.get("best_ask"))
                    .or_else(|| value.get("ask")),
            ),
            // Coinbase's Exchange feed reports the resting maker side. A sell
            // maker means the aggressor bought, so that mark is positive.
            signed_flow: signed_size(
                object.get("side").or_else(|| value.get("side")),
                object
                    .get("last_size")
                    .or_else(|| object.get("size"))
                    .or_else(|| value.get("size")),
            ),
        },
    })
}
fn number(value: Option<&Value>) -> Option<f64> {
    value.and_then(|value| value.as_f64().or_else(|| value.as_str()?.parse().ok()))
}

fn signed_size(side_value: Option<&Value>, quantity_value: Option<&Value>) -> f64 {
    let quantity = number(quantity_value).unwrap_or(0.0).max(0.0);
    match side_value.and_then(Value::as_str) {
        Some("sell") => quantity,
        Some("buy") => -quantity,
        _ => 0.0,
    }
}

fn timestamp_ms(value: Option<&Value>) -> Option<i64> {
    let value = value?;
    value.as_i64().or_else(|| {
        DateTime::parse_from_rfc3339(value.as_str()?)
            .ok()
            .map(|timestamp| timestamp.timestamp_millis())
    })
}

#[cfg(test)]
mod tests {
    use super::decode;
    use bot_domain::{Asset, SourceValue};

    #[test]
    fn ticker_preserves_rfc3339_time_and_aggressor_flow() {
        let payload = r#"{"type":"ticker","price":"1285.22","best_bid":"1285.04","best_ask":"1285.27","side":"sell","time":"2022-10-19T23:28:22.061769Z","last_size":"11.4396987"}"#;
        let snapshot = decode(payload, Asset::Btc, 7, 9).unwrap();
        assert_eq!(snapshot.source_time_ms, Some(1_666_222_102_061));
        let SourceValue::Spot { signed_flow, .. } = snapshot.value else {
            panic!("expected spot")
        };
        assert!((signed_flow - 11.4396987).abs() < 1e-9);
    }

    #[test]
    fn rest_ticker_preserves_executable_bid_and_ask_without_inventing_flow() {
        let payload = r#"{"price":"0.07028","bid":"0.07027","ask":"0.07030","time":"2026-08-08T10:40:48.924858179Z"}"#;
        let snapshot = decode(payload, Asset::Doge, 11, 12).unwrap();
        let SourceValue::Spot {
            price,
            bid,
            ask,
            signed_flow,
        } = snapshot.value
        else {
            panic!("expected spot")
        };
        assert_eq!(price, 0.07028);
        assert_eq!(bid, Some(0.07027));
        assert_eq!(ask, Some(0.07030));
        assert_eq!(signed_flow, 0.0);
    }
}
