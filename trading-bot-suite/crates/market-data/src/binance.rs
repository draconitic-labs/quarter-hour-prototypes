use bot_domain::{Asset, SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
use serde_json::Value;
pub fn decode(
    payload: &str,
    asset: Asset,
    received_at_ns: u64,
    version: u64,
) -> Option<SourceSnapshot> {
    let value: Value = serde_json::from_str(payload).ok()?;
    let price = value
        .get("p")
        .or_else(|| value.get("price"))
        .and_then(|value| value.as_f64().or_else(|| value.as_str()?.parse().ok()))?;
    if !price.is_finite() || price <= 0.0 {
        return None;
    }
    Some(SourceSnapshot {
        source_id: "binance-derivative".to_owned(),
        asset,
        family: SourceFamily::Derivative,
        source_time_ms: value.get("E").and_then(Value::as_i64),
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::Spot {
            price,
            bid: None,
            ask: None,
            signed_flow: value.get("q").and_then(Value::as_f64).unwrap_or(0.0),
        },
    })
}
