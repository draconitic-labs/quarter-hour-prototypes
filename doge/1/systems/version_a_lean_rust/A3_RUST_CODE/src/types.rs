use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SourceId {
    Coinbase,
    Gemini,
    Kraken,
    BinanceFutures,
    Bybit,
    Pyth,
    Kalshi,
    CfOfficial,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Side {
    Flat,
    Yes,
    No,
}

impl Default for Side { fn default() -> Self { Self::Flat } }

impl Side {
    pub fn complement(self) -> Self {
        match self {
            Self::Yes => Self::No,
            Self::No => Self::Yes,
            Self::Flat => Self::Flat,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeInForce {
    ImmediateOrCancel,
    FillOrKill,
    GoodTillCanceled,
}

impl TimeInForce {
    pub fn as_api(self) -> &'static str {
        match self {
            Self::ImmediateOrCancel => "immediate_or_cancel",
            Self::FillOrKill => "fill_or_kill",
            Self::GoodTillCanceled => "good_till_canceled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    ResetBook,
    BookLevel,
    BestBidOffer,
    Trade,
    Reference,
    OfficialSample,
    KalshiLevel,
    Heartbeat,
}

#[derive(Debug, Clone)]
pub struct MarketEvent {
    pub source: SourceId,
    pub kind: EventKind,
    pub arrival_ns: u64,
    pub source_ns: u64,
    pub sequence: u64,
    pub side: Side,
    pub price: f64,
    pub quantity: f64,
    pub auxiliary_price: f64,
    pub auxiliary_quantity: f64,
    pub negative_delta: bool,
}

impl MarketEvent {
    pub fn bbo(source: SourceId, arrival_ns: u64, sequence: u64,
               bid: f64, bid_quantity: f64, ask: f64, ask_quantity: f64) -> Self {
        Self { source, kind: EventKind::BestBidOffer, arrival_ns, source_ns: 0,
            sequence, side: Side::Flat, price: bid, quantity: bid_quantity,
            auxiliary_price: ask, auxiliary_quantity: ask_quantity, negative_delta: false }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContractMetadata {
    pub series_ticker: String,
    pub market_ticker: String,
    pub rule_version: String,
    pub open_unix_ms: i64,
    pub close_unix_ms: i64,
    pub opening_target: f64,
    pub quantity_increment: f64,
    pub settlement_decimals: u32,
    pub equality_resolves_yes: bool,
    pub valid_price_grid: Vec<f64>,
}

impl Default for ContractMetadata {
    fn default() -> Self {
        Self { series_ticker: "KXDOGE15M".into(), market_ticker: String::new(),
            rule_version: "CRYPTO15M-current".into(), open_unix_ms: 0, close_unix_ms: 0,
            opening_target: 0.0, quantity_increment: 0.01, settlement_decimals: 7,
            equality_resolves_yes: true, valid_price_grid: Vec::new() }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ReferenceState {
    pub level: f64,
    pub drift_per_second: f64,
    pub volatility_per_sqrt_second: f64,
    pub dispersion: f64,
    pub agreement: f64,
    pub derivative_lead: f64,
    pub signed_flow: f64,
    pub book_pressure: f64,
    pub official_residual: f64,
    pub arrival_ns: u64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct FairState {
    pub yes_probability: f64,
    pub yes_log_odds: f64,
    pub forecast_standard_deviation: f64,
    pub boundary_sensitivity: f64,
    pub defined: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ResponseForecast {
    pub horizon_seconds: f64,
    pub yes_bid_mean: f64,
    pub yes_bid_standard_deviation: f64,
    pub no_bid_mean: f64,
    pub no_bid_standard_deviation: f64,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Position {
    pub side: Side,
    pub quantity: f64,
    pub average_entry_price: f64,
    pub realized_net_dollars: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Target {
    pub side: Side,
    pub quantity: f64,
    pub time_in_force: TimeInForce,
    pub expected_net_dollars: f64,
    pub limit_price: f64,
    pub reduce_limit_price: f64,
    pub reason: String,
}

impl Default for Target {
    fn default() -> Self {
        Self { side: Side::Flat, quantity: 0.0,
            time_in_force: TimeInForce::ImmediateOrCancel, expected_net_dollars: 0.0,
            limit_price: 0.0, reduce_limit_price: 0.9999, reason: String::new() }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub market_ticker: String,
    pub order_side: Side,
    pub quantity: f64,
    pub price: f64,
    pub time_in_force: TimeInForce,
    pub reduce_only: bool,
    pub client_order_id: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrderResult {
    pub accepted: bool,
    pub definitive: bool,
    pub filled_quantity: f64,
    pub remaining_quantity: f64,
    pub average_price: f64,
    pub fee_dollars: f64,
    pub exchange_order_id: String,
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionRecord {
    pub decision_ns: u64,
    pub ticker: String,
    pub rule_version: String,
    pub reference: f64,
    pub fair_yes: f64,
    pub yes_bid: f64,
    pub yes_ask: f64,
    pub no_bid: f64,
    pub no_ask: f64,
    pub predicted_yes_bid: f64,
    pub predicted_no_bid: f64,
    pub target: Target,
    pub position: Position,
    pub order_result: OrderResult,
}
