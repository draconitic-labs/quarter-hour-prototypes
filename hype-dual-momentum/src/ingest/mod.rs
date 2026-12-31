pub mod health;
pub mod journal;
pub mod lanes;
pub mod providers;
pub mod replay;
pub mod runtime;
pub mod scheduler;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IngestPayload {
    MarketDiscovery {
        series_ticker: String,
        event_ticker: String,
        market_ticker: String,
        rule_text: String,
        open_time: String,
        close_time: String,
    },
    Lifecycle {
        market_ticker: String,
        state: String,
    },
    BookSnapshot {
        instrument: String,
        bids: Vec<Level>,
        asks: Vec<Level>,
        checksum: Option<String>,
    },
    BookDelta {
        instrument: String,
        side: String,
        price: Decimal,
        quantity: Decimal,
        semantics: QuantitySemantics,
        checksum: Option<String>,
    },
    Ticker {
        instrument: String,
        bid: Decimal,
        ask: Decimal,
        last: Decimal,
    },
    Trade {
        instrument: String,
        trade_id: String,
        price: Decimal,
        quantity: Decimal,
        aggressor: String,
    },
    Benchmark {
        product_id: String,
        raw_value: Decimal,
        trailing_average: Decimal,
        trailing_count: u32,
        final_minute_average: Option<Decimal>,
        final_minute_count: Option<u32>,
    },
    OwnOrder {
        market_ticker: String,
        order_id: String,
        client_order_id: String,
        status: String,
        side: String,
        action: Option<String>,
        price: Decimal,
        original_quantity: Decimal,
        filled_quantity: Decimal,
        remaining_quantity: Decimal,
    },
    Fill {
        market_ticker: String,
        fill_id: String,
        order_id: String,
        side: String,
        action: String,
        price: Decimal,
        quantity: Decimal,
        post_position: Decimal,
    },
    Position {
        market_ticker: String,
        position: Decimal,
        realized_pnl_dollars: Option<Decimal>,
        fees_paid_dollars: Option<Decimal>,
        position_cost_dollars: Option<Decimal>,
        reconciliation: bool,
    },
    NativeContext {
        instrument: String,
        mark: Decimal,
        oracle: Option<Decimal>,
        funding: Option<Decimal>,
        open_interest: Option<Decimal>,
        premium: Option<Decimal>,
    },
    InstrumentMapping {
        provider: String,
        asset: String,
        market_kind: String,
        instrument: String,
        asset_index: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuantitySemantics {
    Delta,
    Replace,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub price: Decimal,
    pub quantity: Decimal,
}
