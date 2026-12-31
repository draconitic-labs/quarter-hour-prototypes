use observer_domain::{Asset, MarketStatus, OutcomeSide};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NormalizedPayload {
    OrderBookSnapshot {
        yes_bids: Vec<Level>,
        no_bids: Vec<Level>,
    },
    OrderBookDelta {
        side: OutcomeSide,
        price: Decimal,
        quantity: Decimal,
    },
    Trade {
        id: String,
        yes_price: Decimal,
        no_price: Decimal,
        quantity: Decimal,
        taker_side: Option<OutcomeSide>,
    },
    Ticker {
        yes_bid: Option<Decimal>,
        yes_ask: Option<Decimal>,
        last_price: Option<Decimal>,
        volume: Option<Decimal>,
        open_interest: Option<Decimal>,
    },
    Benchmark {
        identifier: String,
        value: Decimal,
        avg_60s: Option<WindowAverage>,
        final_minute: Option<WindowAverage>,
        received_at: Option<OffsetDateTime>,
        raw: serde_json::Value,
    },
    NativePrice {
        asset: Asset,
        venue: String,
        instrument: String,
        value: Decimal,
        kind: NativePriceKind,
    },
    NativeTrade {
        asset: Asset,
        venue: String,
        instrument: String,
        price: Decimal,
        quantity: Decimal,
        is_buy: Option<bool>,
    },
    Lifecycle {
        ticker: String,
        status: MarketStatus,
        detail: serde_json::Value,
    },
    SourceState {
        message: String,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativePriceKind {
    Spot,
    Perpetual,
    Mark,
    Oracle,
    Mid,
    Replica,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Level {
    pub price: Decimal,
    pub quantity: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowAverage {
    pub value: Decimal,
    pub count: u32,
    pub window_start: Option<OffsetDateTime>,
    pub window_end: Option<OffsetDateTime>,
}
