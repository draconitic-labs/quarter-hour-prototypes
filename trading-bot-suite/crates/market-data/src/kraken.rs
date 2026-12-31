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
        .get("data")
        .and_then(Value::as_array)
        .and_then(|items| items.first())
        .or_else(|| {
            value
                .get("result")
                .and_then(Value::as_object)
                .and_then(|items| items.values().next())
        })
        .unwrap_or(&value);
    let price = object
        .get("last")
        .or_else(|| object.get("price"))
        .or_else(|| {
            object
                .get("c")
                .and_then(|values| values.as_array())
                .and_then(|values| values.first())
        })
        .and_then(number)?;
    if !price.is_finite() || price <= 0.0 {
        return None;
    }
    Some(SourceSnapshot {
        source_id: "kraken-spot".to_owned(),
        asset,
        family: SourceFamily::Spot,
        source_time_ms: timestamp_ms(object.get("timestamp").or_else(|| value.get("timestamp"))),
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::Spot {
            price,
            bid: object.get("bid").and_then(number).or_else(|| {
                object
                    .get("b")
                    .and_then(|values| values.as_array())
                    .and_then(|values| values.first())
                    .and_then(number)
            }),
            ask: object.get("ask").and_then(number).or_else(|| {
                object
                    .get("a")
                    .and_then(|values| values.as_array())
                    .and_then(|values| values.first())
                    .and_then(number)
            }),
            signed_flow: signed_size(object.get("side"), object.get("qty")),
        },
    })
}
fn number(value: &Value) -> Option<f64> {
    value.as_f64().or_else(|| value.as_str()?.parse().ok())
}

fn signed_size(side_value: Option<&Value>, quantity_value: Option<&Value>) -> f64 {
    let quantity = quantity_value.and_then(number).unwrap_or(0.0).max(0.0);
    match side_value.and_then(Value::as_str) {
        Some("buy") => quantity,
        Some("sell") => -quantity,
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
    fn trade_update_preserves_exchange_time_and_taker_flow() {
        let payload = r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"sell","qty":0.25,"price":102002.1,"timestamp":"2022-12-25T09:30:59.123456Z"}]}"#;
        let snapshot = decode(payload, Asset::Btc, 7, 9).unwrap();
        assert_eq!(snapshot.source_time_ms, Some(1_671_960_659_123));
        let SourceValue::Spot { signed_flow, .. } = snapshot.value else {
            panic!("expected spot")
        };
        assert_eq!(signed_flow, -0.25);
    }
}
