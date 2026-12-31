//! Existing Archivist / sidecar / observer HYPE recordings enter the same
//! reducers. Source time is the event time. No new collectors.

use std::{
    fs::File,
    io::{BufRead, BufReader, Read},
    path::Path,
};

use chrono::{TimeZone, Utc};
use flate2::read::MultiGzDecoder;
use rust_decimal::Decimal;
use serde::Deserialize;
use std::str::FromStr;

use super::{
    books::{book_from_yes_top, BoundPriceConvention},
    discovery::{publish_discovery, MarketsDocument, PublishedDiscovery, RawMarket},
};
use crate::order_book::ExecutableMarketState;

#[derive(Debug, Clone)]
pub enum ImportedEvent {
    Window {
        ticker: String,
        source_ns: u64,
        open_ms: i64,
        close_ms: i64,
        discovery: PublishedDiscovery,
    },
    Book {
        ticker: String,
        source_ns: u64,
        market: ExecutableMarketState,
    },
}

#[derive(Debug, Deserialize)]
struct ArchivistRow {
    t: String,
    #[serde(default)]
    a: Option<String>,
    #[serde(default)]
    k: Option<String>,
    #[serde(default)]
    ts: Option<i64>,
    #[serde(default)]
    o: Option<i64>,
    #[serde(default)]
    c: Option<i64>,
    #[serde(default)]
    yb: Option<serde_json::Value>,
    #[serde(default)]
    ya: Option<serde_json::Value>,
    #[serde(default)]
    ybq: Option<serde_json::Value>,
    #[serde(default)]
    yaq: Option<serde_json::Value>,
}

pub fn import_path(path: &Path) -> Result<Vec<ImportedEvent>, String> {
    let file = File::open(path).map_err(|error| error.to_string())?;
    if path
        .extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("gz"))
    {
        import_read(MultiGzDecoder::new(file))
    } else {
        import_read(file)
    }
}

pub fn import_read<R: Read>(reader: R) -> Result<Vec<ImportedEvent>, String> {
    let reader = BufReader::new(reader);
    let mut events = Vec::new();
    let mut last_ticker: Option<String> = None;
    for line in reader.lines() {
        let line = line.map_err(|error| error.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        let row: ArchivistRow =
            serde_json::from_str(&line).map_err(|error| error.to_string())?;
        if row.a.as_deref().is_some_and(|asset| asset != "HYPE") && row.a.is_some() {
            continue;
        }
        let source_ms = row.ts.unwrap_or(0);
        let source_ns = millis_to_ns(source_ms);
        match row.t.as_str() {
            "w" => {
                let ticker = row
                    .k
                    .clone()
                    .ok_or_else(|| "window row missing ticker".to_owned())?;
                last_ticker = Some(ticker.clone());
                let document = MarketsDocument {
                    markets: vec![RawMarket {
                        ticker: Some(ticker.clone()),
                        event_ticker: Some(ticker.clone()),
                        series_ticker: Some("KXHYPE15M".into()),
                        status: Some("open".into()),
                        open_time: row.o.map(|ms| ms_to_rfc3339(ms)),
                        close_time: row.c.map(|ms| ms_to_rfc3339(ms)),
                        rules_primary: Some("archivist window".into()),
                        fee_type: Some("quadratic_contract_fee".into()),
                        fee_multiplier: Some(serde_json::json!("1")),
                        ..RawMarket::default()
                    }],
                    series: None,
                };
                let now = Utc
                    .timestamp_millis_opt(source_ms)
                    .single()
                    .unwrap_or_else(Utc::now);
                let discovery = publish_discovery(&document, "KXHYPE15M", now)?;
                events.push(ImportedEvent::Window {
                    ticker,
                    source_ns,
                    open_ms: row.o.unwrap_or(source_ms),
                    close_ms: row.c.unwrap_or(source_ms),
                    discovery,
                });
            }
            "b" | "b2" | "c" | "c2" => {
                let ticker = row
                    .k
                    .clone()
                    .or_else(|| last_ticker.clone())
                    .unwrap_or_default();
                if ticker.is_empty() {
                    continue;
                }
                last_ticker = Some(ticker.clone());
                let Some(yb) = decimal_value(row.yb.as_ref()) else {
                    continue;
                };
                let Some(ya) = decimal_value(row.ya.as_ref()) else {
                    continue;
                };
                let ybq = decimal_value(row.ybq.as_ref()).unwrap_or(Decimal::ONE);
                let yaq = decimal_value(row.yaq.as_ref()).unwrap_or(Decimal::ONE);
                if ybq <= Decimal::ZERO && yaq <= Decimal::ZERO {
                    continue;
                }
                let market = book_from_yes_top(
                    &ticker,
                    yb,
                    ybq.max(Decimal::ONE),
                    ya,
                    yaq.max(Decimal::ONE),
                    Decimal::new(1, 2),
                    format!("archivist:{source_ms}"),
                    source_ns,
                )
                .map_err(|error| error.to_string())?;
                events.push(ImportedEvent::Book {
                    ticker,
                    source_ns,
                    market,
                });
            }
            _ => {}
        }
    }
    Ok(events)
}

fn decimal_value(value: Option<&serde_json::Value>) -> Option<Decimal> {
    match value? {
        serde_json::Value::String(text) => Decimal::from_str(text).ok(),
        serde_json::Value::Number(number) => {
            if let Some(int) = number.as_i64() {
                // Archivist v1 book tops are integer cents.
                Some(Decimal::from(int) / Decimal::from(100u32))
            } else {
                number
                    .as_f64()
                    .and_then(|float| Decimal::from_str(&float.to_string()).ok())
            }
        }
        serde_json::Value::Null => None,
        _ => None,
    }
}

fn millis_to_ns(ms: i64) -> u64 {
    u64::try_from(ms.saturating_mul(1_000_000)).unwrap_or(0)
}

fn ms_to_rfc3339(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|ts| ts.to_rfc3339())
        .unwrap_or_default()
}

pub fn price_convention_from_discovery(discovery: &PublishedDiscovery) -> BoundPriceConvention {
    discovery.price_convention.clone()
}
