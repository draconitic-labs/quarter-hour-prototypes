//! Existing Archivist / sidecar / observer HYPE recordings enter the same
//! reducers. Source time is the event time. No new collectors.

use std::{
    collections::{BTreeMap, BTreeSet},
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
    live::LifecycleUpdate,
    terminal::HypeRtiSample,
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
    Reference(HypeRtiSample),
    Lifecycle(LifecycleUpdate),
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
    let mut recorder_tickers = BTreeSet::new();
    let mut lifecycle_strikes = BTreeMap::new();
    for line in reader.lines() {
        let line = line.map_err(|error| error.to_string())?;
        if line.trim().is_empty() {
            continue;
        }
        let value: serde_json::Value =
            serde_json::from_str(&line).map_err(|error| error.to_string())?;
        if value.get("kind").is_some() {
            import_recorder_event(
                &value,
                &mut events,
                &mut recorder_tickers,
                &mut lifecycle_strikes,
            )?;
            continue;
        }
        let row: ArchivistRow = serde_json::from_value(value).map_err(|error| error.to_string())?;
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

fn import_recorder_event(
    event: &serde_json::Value,
    events: &mut Vec<ImportedEvent>,
    seen_tickers: &mut BTreeSet<String>,
    lifecycle_strikes: &mut BTreeMap<String, Decimal>,
) -> Result<(), String> {
    let ticker = event
        .get("market_ticker")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if !ticker.starts_with("KXHYPE15M-") {
        return Ok(());
    }
    let source_ms = event
        .get("received_unix_ms")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    let source_ns = millis_to_ns(source_ms);
    let payload = event
        .get("payload")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| "recorder event missing payload".to_owned())?;

    if event.get("kind").and_then(serde_json::Value::as_str) == Some("stream_event")
        && payload.get("type").and_then(serde_json::Value::as_str) == Some("market_lifecycle_v2")
    {
        let msg = payload
            .get("msg")
            .and_then(serde_json::Value::as_object)
            .ok_or_else(|| "lifecycle event missing msg".to_owned())?;
        let floor = decimal_value(msg.get("floor_strike"));
        if let Some(floor) = floor.filter(|floor| *floor > Decimal::ZERO) {
            lifecycle_strikes.insert(ticker.to_owned(), floor);
        }
        events.push(ImportedEvent::Lifecycle(LifecycleUpdate {
            market_ticker: ticker.to_owned(),
            event_type: msg
                .get("event_type")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            floor_strike: floor,
            result: msg
                .get("result")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            source_unix_ms: Some(source_ms),
        }));
        return Ok(());
    }

    if event.get("kind").and_then(serde_json::Value::as_str) != Some("evaluation_sample")
        || payload
            .get("series_ticker")
            .and_then(serde_json::Value::as_str)
            != Some("KXHYPE15M")
    {
        return Ok(());
    }
    let open_ms = payload
        .get("open_unix_ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| "evaluation sample missing open_unix_ms".to_owned())?;
    let close_ms = payload
        .get("close_unix_ms")
        .and_then(serde_json::Value::as_i64)
        .ok_or_else(|| "evaluation sample missing close_unix_ms".to_owned())?;
    let floor = payload
        .get("strike")
        .and_then(|strike| decimal_value(strike.get("floor_strike")))
        .or_else(|| lifecycle_strikes.get(ticker).copied());
    let book = payload.get("book").and_then(serde_json::Value::as_object);
    let book_valid = book
        .and_then(|book| book.get("valid"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let ticker_row = payload
        .get("kalshi_ticker")
        .and_then(|row| row.get("value"))
        .and_then(serde_json::Value::as_object);
    let yes_bid = book
        .and_then(|book| decimal_value(book.get("yes_bid_dollars")))
        .or_else(|| ticker_row.and_then(|row| decimal_value(row.get("yes_bid_dollars"))));
    let yes_ask = book
        .and_then(|book| decimal_value(book.get("yes_ask_dollars")))
        .or_else(|| ticker_row.and_then(|row| decimal_value(row.get("yes_ask_dollars"))));

    if seen_tickers.insert(ticker.to_owned()) {
        let document = MarketsDocument {
            markets: vec![RawMarket {
                ticker: Some(ticker.to_owned()),
                event_ticker: payload
                    .get("event_ticker")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
                series_ticker: Some("KXHYPE15M".into()),
                status: Some("open".into()),
                open_time: Some(ms_to_rfc3339(open_ms)),
                close_time: Some(ms_to_rfc3339(close_ms)),
                rules_primary: Some("recorder HYPEUSD_RTI terminal replay".into()),
                fee_type: Some("quadratic_contract_fee".into()),
                fee_multiplier: Some(serde_json::json!("1")),
                floor_strike: floor.map(|value| serde_json::json!(value.to_string())),
                yes_bid_dollars: yes_bid.map(|value| value.to_string()),
                yes_ask_dollars: yes_ask.map(|value| value.to_string()),
            }],
            series: None,
        };
        let now = Utc
            .timestamp_millis_opt(source_ms)
            .single()
            .unwrap_or_else(Utc::now);
        events.push(ImportedEvent::Window {
            ticker: ticker.to_owned(),
            source_ns,
            open_ms,
            close_ms,
            discovery: publish_discovery(&document, "KXHYPE15M", now)?,
        });
    }

    let reference = payload
        .get("source_values")
        .and_then(|sources| sources.get("settlement-reference-state"))
        .and_then(|source| source.get("value"))
        .and_then(|value| value.get("HYPEUSD_RTI"))
        .and_then(|row| row.get("value"));
    if let Some(reference) = reference {
        let wire = reference
            .get("data")
            .and_then(serde_json::Value::as_str)
            .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok());
        if let Some(wire) = wire.filter(|wire| {
            wire.get("id").and_then(serde_json::Value::as_str) == Some("HYPEUSD_RTI")
        }) {
            if let Some(value) = decimal_value(wire.get("value")) {
                events.push(ImportedEvent::Reference(HypeRtiSample {
                    value,
                    upstream_unix_ms: wire
                        .get("time")
                        .and_then(serde_json::Value::as_i64)
                        .unwrap_or(source_ms),
                    received_unix_ms: source_ms,
                    sequence: book
                        .and_then(|book| book.get("sequence"))
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0),
                    trailing_60s: reference
                        .get("avg_60s_data")
                        .and_then(|row| decimal_value(row.get("value"))),
                    final_window_average: reference
                        .get("last_60s_windowed_average_15min")
                        .and_then(|row| decimal_value(row.get("value"))),
                    final_window_count: reference
                        .get("last_60s_windowed_average_15min")
                        .and_then(|row| row.get("window_size"))
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0) as u32,
                }));
            }
        }
    }
    if book_valid {
        if let (Some(yes_bid), Some(yes_ask)) = (yes_bid, yes_ask) {
            let market = book_from_yes_top(
                ticker,
                yes_bid,
                Decimal::ONE,
                yes_ask,
                Decimal::ONE,
                Decimal::new(1, 2),
                format!(
                    "recorder-seq:{}",
                    book.and_then(|row| row.get("sequence"))
                        .and_then(serde_json::Value::as_u64)
                        .unwrap_or(0)
                ),
                source_ns,
            )
            .map_err(|error| error.to_string())?;
            events.push(ImportedEvent::Book {
                ticker: ticker.to_owned(),
                source_ns,
                market,
            });
        }
    }
    Ok(())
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
