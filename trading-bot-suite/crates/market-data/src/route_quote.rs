use bot_domain::{Asset, SourceFamily, SourceSnapshot, SourceStatus, SourceValue};
use serde_json::Value;
pub fn decode(payload: &str, received_at_ns: u64, version: u64) -> Option<SourceSnapshot> {
    let value: Value = serde_json::from_str(payload).ok()?;
    let best_margin = value.get("best_margin").and_then(Value::as_f64)?;
    if !best_margin.is_finite() {
        return None;
    }
    Some(SourceSnapshot {
        source_id: "route-quotes".to_owned(),
        asset: Asset::Sol,
        family: SourceFamily::Route,
        source_time_ms: None,
        received_at_ns,
        version,
        status: SourceStatus::Ready,
        value: SourceValue::Route {
            best_margin,
            capacity: value.get("capacity").and_then(Value::as_f64).unwrap_or(0.0),
            defect: value.get("defect").and_then(Value::as_f64).unwrap_or(0.0),
        },
    })
}
